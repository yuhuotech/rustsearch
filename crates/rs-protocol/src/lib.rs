pub mod advanced;
pub mod bulk;
pub mod cat;
pub mod handlers;
pub mod state;

use axum::Router;
use axum::extract::{Request, State};
use axum::http::{HeaderName, HeaderValue, Method, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::Response;
use axum::routing::{delete, get, head, post, put};
use rs_security::ActionPrivilege;
pub use state::AppState;

static X_ELASTIC_PRODUCT: HeaderName = HeaderName::from_static("x-elastic-product");
static X_ENGINE_HEADER: HeaderName = HeaderName::from_static("x-rustsearch-engine");

/// Injects mandatory ES 8.x client handshake headers (`X-Elastic-Product: Elasticsearch`)
/// and negotiates `application/vnd.elasticsearch+json; compatible-with=8` when requested by official SDKs.
pub async fn es_headers_middleware(req: Request, next: Next) -> Response {
    let wants_vnd = req
        .headers()
        .get(header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.contains("application/vnd.elasticsearch+json"))
        .unwrap_or(false);

    let is_ui = req.uri().path().starts_with("/_ui");
    let mut resp = next.run(req).await;

    if !is_ui {
        resp.headers_mut()
            .insert(X_ELASTIC_PRODUCT.clone(), HeaderValue::from_static("Elasticsearch"));
        resp.headers_mut()
            .insert(X_ENGINE_HEADER.clone(), HeaderValue::from_static("RustSearch/0.2.0"));

        if wants_vnd {
            let is_json = resp
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .map(|s| s.starts_with("application/json"))
                .unwrap_or(false);
            if is_json {
                resp.headers_mut().insert(
                    header::CONTENT_TYPE,
                    HeaderValue::from_static("application/vnd.elasticsearch+json; compatible-with=8"),
                );
            }
        }
    }
    resp
}

/// Optional RBAC authentication & authorization middleware (active when `--security-enabled`).
pub async fn security_auth_middleware(
    State(state): State<AppState>,
    req: Request,
    next: Next,
) -> Response {
    if !state.security.enabled {
        return next.run(req).await;
    }
    let path = req.uri().path();
    // Allow built-in Console static assets & ping unauthenticated; API calls still enforce auth.
    if path == "/_ping" || (path.starts_with("/_ui") && !path.starts_with("/_ui/api")) {
        return next.run(req).await;
    }

    let auth_hdr = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok());
    let principal = match state.security.authenticate_header(auth_hdr) {
        Ok(p) => p,
        Err(reason) => return state::es_security_error(StatusCode::UNAUTHORIZED, reason),
    };

    let (index_target, privilege) = classify_request_privilege(req.method(), path);
    if !state
        .security
        .authorize(&principal, index_target.as_deref(), privilege)
    {
        return state::es_security_error(
            StatusCode::FORBIDDEN,
            &format!(
                "action [{:?}] is unauthorized for user [{}] with roles {:?}",
                privilege, principal.username, principal.roles
            ),
        );
    }

    next.run(req).await
}

fn classify_request_privilege(method: &Method, path: &str) -> (Option<String>, ActionPrivilege) {
    if path.starts_with("/_security") && path != "/_security/_authenticate" {
        return (None, ActionPrivilege::ClusterAdmin);
    }
    if path.starts_with("/_snapshot") || path.starts_with("/_ilm") {
        let p = if matches!(*method, Method::GET | Method::HEAD) {
            ActionPrivilege::Read
        } else {
            ActionPrivilege::ClusterAdmin
        };
        return (None, p);
    }
    let trimmed = path.trim_start_matches('/');
    let first_seg = trimmed.split('/').next().unwrap_or("");
    let index_target = if first_seg.is_empty() || first_seg.starts_with('_') {
        None
    } else {
        Some(first_seg.to_string())
    };

    let is_read_endpoint = matches!(*method, Method::GET | Method::HEAD)
        || path.ends_with("/_search")
        || path.ends_with("/_msearch")
        || path.ends_with("/_count")
        || path.ends_with("/_mget")
        || path.ends_with("/_pit")
        || path.starts_with("/_search/scroll");

    let priv_level = if is_read_endpoint {
        ActionPrivilege::Read
    } else if *method == Method::DELETE && index_target.is_some() && !path.contains("/_doc/") {
        ActionPrivilege::Manage
    } else {
        ActionPrivilege::Write
    };
    (index_target, priv_level)
}

/// Builds the complete Elasticsearch 8.x compatible REST router (Phase 1 ~ Phase 4 full API surface).
pub fn es_router(state: AppState) -> Router<AppState> {
    Router::new()
        // Root handshake & Prometheus metrics
        .route("/", get(handlers::root_info).head(handlers::root_head))
        .route("/_ping", head(handlers::root_head).get(handlers::root_head))
        .route("/_metrics", get(handlers::prometheus_metrics))
        // Cluster & Nodes
        .route("/_cluster/health", get(handlers::cluster_health))
        .route("/_cluster/health/{index}", get(handlers::cluster_health_index))
        .route("/_cluster/stats", get(handlers::cluster_stats))
        .route("/_cluster/state", get(handlers::cluster_state))
        .route("/_nodes", get(handlers::nodes_info))
        .route("/_nodes/stats", get(handlers::nodes_info))
        // _cat APIs
        .route("/_cat/indices", get(cat::cat_indices))
        .route("/_cat/indices/{index}", get(cat::cat_indices_pattern))
        .route("/_cat/health", get(cat::cat_health))
        .route("/_cat/shards", get(cat::cat_shards))
        .route("/_cat/shards/{index}", get(cat::cat_shards_pattern))
        .route("/_cat/count", get(cat::cat_count))
        .route("/_cat/count/{index}", get(cat::cat_count_pattern))
        .route("/_cat/aliases", get(cat::cat_aliases))
        .route("/_cat/nodes", get(cat::cat_nodes))
        // Global Bulk / Search / Scroll / PIT / MSearch / MGet / Count / Reindex / Refresh / Aliases
        .route("/_bulk", post(bulk::bulk_root).put(bulk::bulk_root))
        .route("/_search", get(handlers::search_root).post(handlers::search_root))
        .route(
            "/_search/scroll",
            post(advanced::scroll_next)
                .get(advanced::scroll_next)
                .delete(advanced::scroll_clear_body),
        )
        .route("/_search/scroll/{id}", delete(advanced::scroll_clear_path))
        .route("/_pit", delete(advanced::delete_pit))
        .route("/_msearch", get(handlers::msearch_root).post(handlers::msearch_root))
        .route("/_mget", get(handlers::mget_root).post(handlers::mget_root))
        .route("/_count", get(handlers::count_root).post(handlers::count_root))
        .route("/_reindex", post(advanced::reindex))
        .route("/_refresh", post(handlers::refresh_all).get(handlers::refresh_all))
        .route("/_flush", post(handlers::refresh_all).get(handlers::refresh_all))
        .route("/_forcemerge", post(handlers::forcemerge_all))
        .route("/_aliases", post(handlers::post_aliases).get(handlers::get_aliases_all))
        .route("/_alias", get(handlers::get_aliases_all))
        .route("/_mapping", get(handlers::get_mapping_all))
        .route("/_settings", get(handlers::get_settings_all))
        // Index Templates
        .route("/_index_template", get(advanced::get_index_templates_all))
        .route(
            "/_index_template/{name}",
            put(advanced::put_index_template)
                .post(advanced::put_index_template)
                .get(advanced::get_index_template)
                .delete(advanced::delete_index_template),
        )
        // Ingest Pipelines
        .route("/_ingest/pipeline", get(advanced::get_pipelines_all))
        .route(
            "/_ingest/pipeline/{id}",
            put(advanced::put_pipeline)
                .get(advanced::get_pipeline)
                .delete(advanced::delete_pipeline),
        )
        .route(
            "/_ingest/pipeline/{id}/_simulate",
            post(advanced::simulate_pipeline),
        )
        // ILM Lifecycle Policies
        .route("/_ilm/status", get(advanced::ilm_status))
        .route("/_ilm/policy", get(advanced::get_ilm_policies_all))
        .route(
            "/_ilm/policy/{name}",
            put(advanced::put_ilm_policy)
                .get(advanced::get_ilm_policy)
                .delete(advanced::delete_ilm_policy),
        )
        // Snapshots & Restore
        .route("/_snapshot", get(advanced::get_snapshot_repos))
        .route(
            "/_snapshot/{repo}",
            put(advanced::put_snapshot_repo)
                .post(advanced::put_snapshot_repo)
                .get(advanced::get_snapshot_repos)
                .delete(advanced::delete_snapshot_repo),
        )
        .route(
            "/_snapshot/{repo}/{snapshot}",
            put(advanced::create_snapshot)
                .post(advanced::create_snapshot)
                .get(advanced::get_snapshots)
                .delete(advanced::delete_snapshot),
        )
        .route(
            "/_snapshot/{repo}/{snapshot}/_restore",
            post(advanced::restore_snapshot),
        )
        // Security RBAC & API Keys
        .route("/_security/_authenticate", get(advanced::security_authenticate))
        .route("/_security/user", get(advanced::get_security_users))
        .route(
            "/_security/user/{name}",
            put(advanced::put_security_user)
                .post(advanced::put_security_user)
                .get(advanced::get_security_users)
                .delete(advanced::delete_security_user),
        )
        .route("/_security/role", get(advanced::get_security_roles))
        .route(
            "/_security/role/{name}",
            put(advanced::put_security_role)
                .post(advanced::put_security_role)
                .get(advanced::get_security_roles)
                .delete(advanced::delete_security_role),
        )
        .route(
            "/_security/api_key",
            post(advanced::create_api_key)
                .put(advanced::create_api_key)
                .get(advanced::get_api_keys)
                .delete(advanced::delete_api_key),
        )
        // Index-scoped APIs
        .route(
            "/{index}",
            put(handlers::create_index)
                .get(handlers::get_index)
                .head(handlers::head_index)
                .delete(handlers::delete_index),
        )
        .route(
            "/{index}/_mapping",
            put(handlers::put_mapping)
                .post(handlers::put_mapping)
                .get(handlers::get_mapping_index),
        )
        .route(
            "/{index}/_settings",
            put(handlers::put_settings_index).get(handlers::get_settings_index),
        )
        .route("/{index}/_alias", get(handlers::get_aliases_index))
        .route("/{index}/_aliases", get(handlers::get_aliases_index))
        .route("/{index}/_rollover", post(advanced::rollover_alias))
        .route(
            "/{index}/_rollover/{new_index}",
            post(advanced::rollover_alias_explicit),
        )
        .route("/{index}/_pit", post(advanced::create_pit))
        .route("/{index}/_bulk", post(bulk::bulk_index).put(bulk::bulk_index))
        .route("/{index}/_search", get(handlers::search_index).post(handlers::search_index))
        .route("/{index}/_msearch", get(handlers::msearch_index).post(handlers::msearch_index))
        .route("/{index}/_mget", get(handlers::mget_index).post(handlers::mget_index))
        .route("/{index}/_count", get(handlers::count_index).post(handlers::count_index))
        .route("/{index}/_refresh", post(handlers::refresh_index).get(handlers::refresh_index))
        .route("/{index}/_flush", post(handlers::refresh_index).get(handlers::refresh_index))
        .route("/{index}/_forcemerge", post(handlers::forcemerge_index))
        .route("/{index}/_delete_by_query", post(handlers::delete_by_query))
        .route("/{index}/_update_by_query", post(advanced::update_by_query))
        // Document CRUD
        .route("/{index}/_doc", post(handlers::post_doc_auto_id))
        .route(
            "/{index}/_doc/{id}",
            put(handlers::put_doc)
                .post(handlers::put_doc)
                .get(handlers::get_doc)
                .head(handlers::head_doc)
                .delete(handlers::delete_doc),
        )
        .route(
            "/{index}/_create/{id}",
            put(handlers::create_doc).post(handlers::create_doc),
        )
        .route("/{index}/_update/{id}", post(handlers::update_doc))
        .route(
            "/{index}/_source/{id}",
            get(handlers::get_doc_source).head(handlers::head_doc),
        )
        .layer(middleware::from_fn_with_state(state, security_auth_middleware))
        .layer(middleware::from_fn(es_headers_middleware))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use rs_cluster::ClusterCoordinator;
    use rs_common::NodeConfig;
    use rs_security::SecurityManager;
    use rs_storage::StorageEngine;
    use rs_telemetry::Telemetry;
    use serde_json::{Value, json};
    use std::sync::Arc;
    use tempfile::tempdir;
    use tower::ServiceExt;

    #[tokio::test]
    async fn test_es8_protocol_handshake_bulk_pit_scroll_and_pipeline() {
        let dir = tempdir().unwrap();
        let mut cfg = NodeConfig::default();
        cfg.data_dir = dir.path().to_path_buf();
        cfg.transport_port = 29401;
        let engine = Arc::new(StorageEngine::open(cfg).unwrap());
        let coord = ClusterCoordinator::start(engine).await.unwrap();
        let security = Arc::new(SecurityManager::open(dir.path(), false, None).unwrap());
        let telemetry = Arc::new(Telemetry::new(100));
        let state = AppState::new(coord, security, telemetry);
        let app = es_router(state.clone()).with_state(state);

        // 1. Handshake with ES 8.x Accept header
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/")
                    .header("accept", "application/vnd.elasticsearch+json; compatible-with=8")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        assert_eq!(resp.headers().get("x-elastic-product").unwrap(), "Elasticsearch");
        assert_eq!(
            resp.headers().get("content-type").unwrap(),
            "application/vnd.elasticsearch+json; compatible-with=8"
        );

        // 2. Register Ingest Pipeline + Bulk ingest with ?pipeline=norm&refresh=true
        let pipe_body = serde_json::to_vec(&json!({
            "processors": [
                { "lowercase": { "field": "category" } },
                { "set": { "field": "ingested_by", "value": "rustsearch" } }
            ]
        }))
        .unwrap();
        let p_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::PUT)
                    .uri("/_ingest/pipeline/norm")
                    .body(Body::from(pipe_body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(p_resp.status(), 200);

        let ndjson = concat!(
            "{\"index\":{\"_index\":\"products\",\"_id\":\"p1\"}}\n",
            "{\"name\":\"MacBook Pro 16\",\"category\":\"LAPTOP\",\"price\":18999}\n",
            "{\"index\":{\"_index\":\"products\",\"_id\":\"p2\"}}\n",
            "{\"name\":\"机械键盘青轴\",\"category\":\"ACCESSORY\",\"price\":499}\n"
        );
        let bulk_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/_bulk?refresh=true&pipeline=norm")
                    .header("content-type", "application/x-ndjson")
                    .body(Body::from(ndjson))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(bulk_resp.status(), 200);
        let bulk_bytes = axum::body::to_bytes(bulk_resp.into_body(), usize::MAX).await.unwrap();
        let bulk_json: Value = serde_json::from_slice(&bulk_bytes).unwrap();
        assert_eq!(bulk_json["errors"], false);

        // 3. Scroll pagination (page size 1 -> 2 pages)
        let sc1 = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/products/_search?scroll=1m")
                    .body(Body::from(serde_json::to_vec(&json!({"size": 1, "sort": [{"price": "desc"}]})).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(sc1.status(), 200);
        let sc1_j: Value = serde_json::from_slice(&axum::body::to_bytes(sc1.into_body(), usize::MAX).await.unwrap()).unwrap();
        assert_eq!(sc1_j["hits"]["hits"].as_array().unwrap().len(), 1);
        assert_eq!(sc1_j["hits"]["hits"][0]["_source"]["category"], "laptop");
        assert_eq!(sc1_j["hits"]["hits"][0]["_source"]["ingested_by"], "rustsearch");
        let scroll_id = sc1_j["_scroll_id"].as_str().unwrap().to_string();

        let sc2 = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/_search/scroll")
                    .body(Body::from(serde_json::to_vec(&json!({"scroll": "1m", "scroll_id": scroll_id})).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let sc2_j: Value = serde_json::from_slice(&axum::body::to_bytes(sc2.into_body(), usize::MAX).await.unwrap()).unwrap();
        assert_eq!(sc2_j["hits"]["hits"].as_array().unwrap().len(), 1);
        assert_eq!(sc2_j["hits"]["hits"][0]["_id"], "p2");

        // 4. PIT creation & PIT search
        let pit_r = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/products/_pit?keep_alive=1m")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let pit_j: Value = serde_json::from_slice(&axum::body::to_bytes(pit_r.into_body(), usize::MAX).await.unwrap()).unwrap();
        let pit_id = pit_j["id"].as_str().unwrap().to_string();

        let pit_s = app
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/_search")
                    .body(Body::from(serde_json::to_vec(&json!({"pit": {"id": pit_id}, "query": {"match_all": {}}})).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let pit_sj: Value = serde_json::from_slice(&axum::body::to_bytes(pit_s.into_body(), usize::MAX).await.unwrap()).unwrap();
        assert_eq!(pit_sj["hits"]["total"]["value"], 2);
    }
}
