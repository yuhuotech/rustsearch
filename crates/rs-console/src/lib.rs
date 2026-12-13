use axum::Router;
use axum::extract::{Path, State};
use axum::http::{HeaderValue, StatusCode, header};
use axum::middleware;
use axum::response::{IntoResponse, Redirect, Response};
use axum::routing::get;
use rs_protocol::{AppState, security_auth_middleware};
use rust_embed::RustEmbed;
use serde_json::{Value, json};
use std::collections::BTreeMap;

#[derive(RustEmbed)]
#[folder = "../../console-ui/dist/"]
struct ConsoleAssets;

pub fn console_router(state: AppState) -> Router<AppState> {
    Router::new()
        .route("/_ui", get(|| async { Redirect::temporary("/_ui/") }))
        .route("/_ui/", get(serve_index))
        .route("/_ui/api/overview", get(api_overview))
        .route("/_ui/api/indices", get(api_indices))
        .route("/_ui/api/cluster", get(api_cluster))
        .route("/_ui/api/governance", get(api_governance))
        .route("/_ui/api/security", get(api_security))
        .route("/_ui/api/slow_queries", get(api_slow_queries))
        .route("/_ui/{*path}", get(serve_asset))
        .layer(middleware::from_fn_with_state(state, security_auth_middleware))
}

async fn api_overview(State(state): State<AppState>) -> Response {
    let stats = state.engine.all_index_stats();
    let shard_count: usize = stats.iter().map(|s| s.shards.len()).sum();
    let segment_count: usize = stats.iter().map(|s| s.segment_count).sum();
    let total_docs: u64 = stats.iter().map(|s| s.live_docs).sum();
    let deleted_docs: u64 = stats.iter().map(|s| s.deleted_docs).sum();
    let disk_size_bytes: u64 = stats.iter().map(|s| s.disk_size_bytes).sum();
    let cfg = &state.engine.config;
    let nodes = state.coord.cluster_nodes();
    let sm = state.coord.store.state_snapshot();
    let dead = state.coord.unreachable_nodes.read().clone();
    let mut unassigned_primaries = 0usize;
    let mut unassigned_replicas = 0usize;
    for h in state.engine.resolve_indices("_all").unwrap_or_default() {
        let desired_replicas = h.settings.read().number_of_replicas as usize;
        if let Some(rmap) = sm.shard_routing.get(&h.name) {
            for a in rmap.values() {
                if dead.contains(&a.primary_node) {
                    unassigned_primaries += 1;
                }
                let live_replicas = a
                    .replica_nodes
                    .iter()
                    .filter(|nid| !dead.contains(nid))
                    .count();
                unassigned_replicas += desired_replicas.saturating_sub(live_replicas);
            }
        }
    }
    let cluster_status = if unassigned_primaries > 0 {
        "red"
    } else if unassigned_replicas > 0 {
        "yellow"
    } else {
        "green"
    };

    json_resp(json!({
        "cluster_name": cfg.cluster_name,
        "cluster_uuid": state.engine.cluster_uuid,
        "node_name": cfg.node_name,
        "node_id": cfg.node_id,
        "node_count": nodes.len(),
        "leader_node_id": state.coord.current_leader_id(),
        "es_compat_version": "8.15.0",
        "engine_version": env!("CARGO_PKG_VERSION"),
        "status": cluster_status,
        "simd": state.simd,
        "security_enabled": state.security.enabled,
        "cold_store_configured": state.coord.cold_store.is_some(),
        "breaker": state.coord.breaker.stats(),
        "cold_cache": state.coord.cold_cache.stats(),
        "index_count": stats.len(),
        "shard_count": shard_count,
        "segment_count": segment_count,
        "total_docs": total_docs,
        "deleted_docs": deleted_docs,
        "disk_size_bytes": disk_size_bytes,
        "telemetry": state.telemetry.snapshot()
    }))
}

async fn api_cluster(State(state): State<AppState>) -> Response {
    let sm = state.coord.store.state_snapshot();
    json_resp(json!({
        "cluster_name": state.engine.config.cluster_name,
        "cluster_uuid": state.engine.cluster_uuid,
        "leader_node_id": state.coord.current_leader_id(),
        "self_node_id": state.coord.node_id,
        "nodes": state.coord.cluster_nodes(),
        "shard_routing": sm.shard_routing,
        "breaker": state.coord.breaker.stats(),
        "cold_cache": state.coord.cold_cache.stats()
    }))
}

async fn api_governance(State(state): State<AppState>) -> Response {
    json_resp(json!({
        "templates": state.engine.list_index_templates(),
        "pipelines": state.engine.list_pipelines(),
        "ilm_policies": state.coord.ilm.list_policies(),
        "ilm_states": state.coord.ilm.index_states(),
        "snapshot_repos": state.coord.snapshots.list_repositories(),
        "snapshots": state.coord.snapshots.list_snapshots(None)
    }))
}

async fn api_security(State(state): State<AppState>) -> Response {
    let users: Vec<Value> = state
        .security
        .list_users()
        .into_iter()
        .map(|u| {
            json!({
                "username": u.username,
                "roles": u.roles,
                "enabled": u.enabled,
                "full_name": u.full_name
            })
        })
        .collect();
    let api_keys: Vec<Value> = state
        .security
        .list_api_keys()
        .into_iter()
        .map(|k| {
            json!({
                "id": k.id,
                "name": k.name,
                "username": k.username,
                "roles": k.roles,
                "created_at_ms": k.created_at_ms,
                "expiration_ms": k.expiration_ms,
                "invalidated": k.invalidated
            })
        })
        .collect();
    json_resp(json!({
        "enabled": state.security.enabled,
        "users": users,
        "roles": state.security.list_roles(),
        "api_keys": api_keys
    }))
}

async fn api_indices(State(state): State<AppState>) -> Response {
    let handles = state
        .engine
        .resolve_indices_including_closed("_all")
        .unwrap_or_default();
    let list: Vec<Value> = handles
        .into_iter()
        .map(|h| {
            let st = h.stats();
            let fields: BTreeMap<String, String> = h
                .mapping
                .read()
                .flattened_field_types()
                .into_iter()
                .map(|(k, v)| (k, format!("{v:?}").to_lowercase()))
                .collect();
            json!({
                "name": st.name,
                "uuid": st.uuid,
                "created_at_ms": st.created_at_ms,
                "number_of_shards": st.number_of_shards,
                "number_of_replicas": st.number_of_replicas,
                "live_docs": st.live_docs,
                "deleted_docs": st.deleted_docs,
                "segment_count": st.segment_count,
                "disk_size_bytes": st.disk_size_bytes,
                "aliases": st.aliases,
                "shards": st.shards,
                "fields": fields
            })
        })
        .collect();
    json_resp(Value::Array(list))
}

async fn api_slow_queries(State(state): State<AppState>) -> Response {
    json_resp(json!(state.telemetry.slow_queries()))
}

async fn serve_index() -> Response {
    serve_file("index.html")
}

async fn serve_asset(Path(path): Path<String>) -> Response {
    let clean = path.trim_start_matches('/');
    if ConsoleAssets::get(clean).is_some() {
        serve_file(clean)
    } else {
        serve_file("index.html")
    }
}

fn serve_file(path: &str) -> Response {
    match ConsoleAssets::get(path) {
        Some(content) => {
            let mime = mime_guess::from_path(path).first_or_octet_stream();
            let mut resp = (StatusCode::OK, content.data.into_owned()).into_response();
            resp.headers_mut().insert(
                header::CONTENT_TYPE,
                HeaderValue::from_str(mime.as_ref())
                    .unwrap_or_else(|_| HeaderValue::from_static("application/octet-stream")),
            );
            if path.starts_with("assets/") {
                resp.headers_mut().insert(
                    header::CACHE_CONTROL,
                    HeaderValue::from_static("public, max-age=31536000, immutable"),
                );
            }
            resp
        }
        None => (
            StatusCode::NOT_FOUND,
            "Console UI assets not found. Run `npm run build` inside console-ui/.",
        )
            .into_response(),
    }
}

fn json_resp(val: Value) -> Response {
    let bytes = serde_json::to_vec(&val).unwrap_or_default();
    let mut resp = (StatusCode::OK, bytes).into_response();
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json; charset=utf-8"),
    );
    resp
}

#[cfg(test)]
mod lib_tests;
