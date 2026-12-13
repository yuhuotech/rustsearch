use crate::state::{ApiError, AppState, es_json, es_ok, parse_refresh_param};
use axum::body::Bytes;
use axum::extract::{Extension, Path, Query, State};
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use rs_common::RsError;
use rs_query::{
    MatchOperator, QueryNode, SearchRequest, SortOrder, SortSpec, SourceFilter,
    collect_matching_doc_ids, execute_search_on_pit, explain_document,
};
use rs_schema::{AnalysisSettings, AnalyzerRegistry, IndexMapping, ScriptSpec, parse_duration_ms};
use rs_security::{ActionPrivilege, AuthenticatedPrincipal};
use rs_storage::{BulkAction, IndexSettings, ShardWriteRequest, WriteOpType};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use std::collections::BTreeSet;
use std::time::Instant;
use uuid::Uuid;

// ---------- Root & Cluster Handshake ----------

pub async fn root_info(State(state): State<AppState>) -> Response {
    let cfg = &state.engine.config;
    es_ok(json!({
        "name": cfg.node_name,
        "cluster_name": cfg.cluster_name,
        "cluster_uuid": state.engine.cluster_uuid,
        "version": {
            "number": "8.15.0",
            "build_flavor": "default",
            "build_type": "tar",
            "build_hash": "rustsearch-0.1.0",
            "build_date": "2026-12-12T00:00:00.000Z",
            "build_snapshot": false,
            "lucene_version": "9.11.1",
            "minimum_wire_compatibility_version": "7.17.0",
            "minimum_index_compatibility_version": "7.0.0"
        },
        "tagline": "You Know, for Search"
    }))
}

pub async fn root_head() -> StatusCode {
    StatusCode::OK
}

pub async fn prometheus_metrics(State(state): State<AppState>) -> Response {
    let stats = state.engine.all_index_stats();
    let total_docs: u64 = stats.iter().map(|s| s.live_docs).sum();
    let disk_bytes: u64 = stats.iter().map(|s| s.disk_size_bytes).sum();
    let text = state
        .telemetry
        .render_prometheus(total_docs, stats.len(), disk_bytes);
    let mut resp = (StatusCode::OK, text).into_response();
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; version=0.0.4; charset=utf-8"),
    );
    resp
}

pub async fn cluster_health(State(state): State<AppState>) -> Result<Response, ApiError> {
    cluster_health_impl(state, None).await
}

pub async fn cluster_health_index(
    State(state): State<AppState>,
    Path(index): Path<String>,
) -> Result<Response, ApiError> {
    cluster_health_impl(state, Some(index)).await
}

pub(crate) struct ClusterHealthSummary {
    pub status: &'static str,
    pub node_count: usize,
    pub live_data_nodes: usize,
    pub active_primary_shards: usize,
    pub active_shards: usize,
    pub unassigned_shards: usize,
    pub active_pct: f64,
}

pub(crate) fn compute_cluster_health_summary(
    state: &AppState,
    pattern: Option<&str>,
) -> Result<ClusterHealthSummary, RsError> {
    let handles = state.engine.resolve_indices(pattern.unwrap_or("_all"))?;
    let sm = state.coord.store.state_snapshot();
    let dead = state.coord.unreachable_nodes.read().clone();
    let mut active_primary_shards = 0usize;
    let mut active_shards = 0usize;
    let mut unassigned_primary_shards = 0usize;
    let mut unassigned_replica_shards = 0usize;

    for h in &handles {
        let desired_replicas = h.settings.read().number_of_replicas as usize;
        if let Some(rmap) = sm.shard_routing.get(&h.name) {
            for a in rmap.values() {
                if dead.contains(&a.primary_node) {
                    unassigned_primary_shards += 1;
                } else {
                    active_primary_shards += 1;
                    active_shards += 1;
                }
                let live_replicas = a
                    .replica_nodes
                    .iter()
                    .filter(|nid| !dead.contains(nid))
                    .count();
                active_shards += live_replicas;
                unassigned_replica_shards += desired_replicas.saturating_sub(live_replicas);
            }
        } else {
            active_primary_shards += h.shards.len();
            active_shards += h.shards.len();
        }
    }
    let unassigned_shards = unassigned_primary_shards + unassigned_replica_shards;
    let total_expected = active_shards + unassigned_shards;
    let status = if unassigned_primary_shards > 0 {
        "red"
    } else if unassigned_replica_shards > 0 {
        "yellow"
    } else {
        "green"
    };
    let active_pct = if total_expected == 0 {
        100.0
    } else {
        (active_shards as f64 / total_expected as f64) * 100.0
    };
    let nodes = state.coord.cluster_nodes();
    let node_count = nodes.len();
    let live_data_nodes = nodes
        .into_iter()
        .filter(|n| !dead.contains(&n.node_id))
        .count();
    Ok(ClusterHealthSummary {
        status,
        node_count,
        live_data_nodes,
        active_primary_shards,
        active_shards,
        unassigned_shards,
        active_pct,
    })
}

async fn cluster_health_impl(
    state: AppState,
    pattern: Option<String>,
) -> Result<Response, ApiError> {
    let s = compute_cluster_health_summary(&state, pattern.as_deref())?;
    Ok(es_ok(json!({
        "cluster_name": state.engine.config.cluster_name,
        "status": s.status,
        "timed_out": false,
        "number_of_nodes": s.node_count,
        "number_of_data_nodes": s.live_data_nodes,
        "active_primary_shards": s.active_primary_shards,
        "active_shards": s.active_shards,
        "relocating_shards": 0,
        "initializing_shards": 0,
        "unassigned_shards": s.unassigned_shards,
        "delayed_unassigned_shards": 0,
        "number_of_pending_tasks": 0,
        "number_of_in_flight_fetch": 0,
        "task_max_waiting_in_queue_millis": 0,
        "active_shards_percent_as_number": s.active_pct
    })))
}

pub async fn cluster_stats(State(state): State<AppState>) -> Response {
    let stats = state.engine.all_index_stats();
    let total_docs: u64 = stats.iter().map(|s| s.live_docs).sum();
    let deleted_docs: u64 = stats.iter().map(|s| s.deleted_docs).sum();
    let disk_bytes: u64 = stats.iter().map(|s| s.disk_size_bytes).sum();
    let total_shards: usize = stats.iter().map(|s| s.shards.len()).sum();
    let node_count = state.coord.cluster_nodes().len();
    es_ok(json!({
        "cluster_name": state.engine.config.cluster_name,
        "cluster_uuid": state.engine.cluster_uuid,
        "status": "green",
        "indices": {
            "count": stats.len(),
            "shards": {
                "total": total_shards,
                "primaries": total_shards
            },
            "docs": {
                "count": total_docs,
                "deleted": deleted_docs
            },
            "store": {
                "size_in_bytes": disk_bytes
            }
        },
        "nodes": {
            "count": { "total": node_count, "data": node_count, "master": node_count }
        }
    }))
}

pub async fn cluster_state(State(state): State<AppState>) -> Response {
    let mut indices_map = Map::new();
    for handle in state.engine.resolve_indices("_all").unwrap_or_default() {
        indices_map.insert(handle.name.clone(), state.engine.index_metadata_json(&handle));
    }
    let sm = state.coord.store.state_snapshot();
    es_ok(json!({
        "cluster_name": state.engine.config.cluster_name,
        "cluster_uuid": state.engine.cluster_uuid,
        "master_node": state.coord.current_leader_id().map(|id| format!("node-{id}")).unwrap_or_else(|| state.engine.config.node_name.clone()),
        "nodes": sm.nodes,
        "routing_table": sm.shard_routing,
        "metadata": {
            "cluster_uuid": state.engine.cluster_uuid,
            "indices": indices_map
        }
    }))
}

pub async fn nodes_info(State(state): State<AppState>) -> Response {
    let cfg = &state.engine.config;
    let nodes = state.coord.cluster_nodes();
    let mut nodes_map = Map::new();
    for n in &nodes {
        nodes_map.insert(
            format!("node-{}", n.node_id),
            json!({
                "node_id": n.node_id,
                "name": n.node_name,
                "transport_address": n.transport_addr,
                "http_address": n.http_addr,
                "version": "8.15.0",
                "build_flavor": "default",
                "roles": n.roles,
                "is_leader": state.coord.current_leader_id() == Some(n.node_id),
                "simd": state.simd,
                "breaker": state.coord.breaker.stats(),
                "cold_cache": state.coord.cold_cache.stats()
            }),
        );
    }
    es_ok(json!({
        "_nodes": { "total": nodes.len(), "successful": nodes.len(), "failed": 0 },
        "cluster_name": cfg.cluster_name,
        "nodes": nodes_map
    }))
}

// ---------- Index Management ----------

pub async fn create_index(
    State(state): State<AppState>,
    Path(index): Path<String>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let mut settings: Option<IndexSettings> = None;
    let mut mapping: Option<IndexMapping> = None;
    let mut aliases: Option<BTreeSet<String>> = None;

    if !body.is_empty() {
        let val: Value = serde_json::from_slice(&body)
            .map_err(|e| RsError::ParsingException(format!("invalid create index JSON: {e}")))?;
        if let Some(s) = val.get("settings") {
            settings = Some(parse_index_settings_json(s, &state));
        }
        if let Some(m) = val.get("mappings") {
            mapping = Some(IndexMapping::from_es_json(m.clone())?);
        }
        if let Some(a) = val.get("aliases").and_then(|v| v.as_object()) {
            aliases = Some(a.keys().cloned().collect());
        }
    }

    if state.coord.is_single_node() {
        state
            .engine
            .create_index(&index, settings, mapping, aliases)?;
    } else {
        state
            .coord
            .create_index(&index, settings, mapping, aliases)
            .await?;
    }
    Ok(es_ok(json!({
        "acknowledged": true,
        "shards_acknowledged": true,
        "index": index
    })))
}

pub async fn get_index(
    State(state): State<AppState>,
    Path(pattern): Path<String>,
) -> Result<Response, ApiError> {
    let handles = state.engine.resolve_indices_including_closed(&pattern)?;
    if handles.is_empty() {
        return Err(RsError::IndexNotFound(pattern).into());
    }
    let mut out = Map::new();
    for h in handles {
        out.insert(h.name.clone(), state.engine.index_metadata_json(&h));
    }
    Ok(es_ok(Value::Object(out)))
}

pub async fn head_index(State(state): State<AppState>, Path(pattern): Path<String>) -> StatusCode {
    if state.engine.index_exists(&pattern) {
        StatusCode::OK
    } else {
        StatusCode::NOT_FOUND
    }
}

pub async fn delete_index(
    State(state): State<AppState>,
    Path(pattern): Path<String>,
) -> Result<Response, ApiError> {
    if state.coord.is_single_node() {
        state.engine.delete_index(&pattern)?;
    } else {
        state.coord.delete_index(&pattern).await?;
    }
    Ok(es_ok(json!({ "acknowledged": true })))
}

pub async fn put_mapping(
    State(state): State<AppState>,
    Path(index): Path<String>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let val: Value = serde_json::from_slice(&body)
        .map_err(|e| RsError::ParsingException(format!("invalid mapping body: {e}")))?;
    let patch = IndexMapping::from_es_json(val)?;
    if state.coord.is_single_node() {
        state.engine.update_mapping(&index, patch)?;
    } else {
        state.coord.update_mapping(&index, patch).await?;
    }
    Ok(es_ok(json!({ "acknowledged": true })))
}

pub async fn get_mapping_all(State(state): State<AppState>) -> Result<Response, ApiError> {
    get_mapping_impl(state, "_all").await
}

pub async fn get_mapping_index(
    State(state): State<AppState>,
    Path(pattern): Path<String>,
) -> Result<Response, ApiError> {
    get_mapping_impl(state, &pattern).await
}

async fn get_mapping_impl(state: AppState, pattern: &str) -> Result<Response, ApiError> {
    let handles = state.engine.resolve_indices_including_closed(pattern)?;
    let mut out = Map::new();
    for h in handles {
        out.insert(
            h.name.clone(),
            json!({ "mappings": h.mapping.read().to_es_json() }),
        );
    }
    Ok(es_ok(Value::Object(out)))
}

pub async fn get_settings_all(State(state): State<AppState>) -> Result<Response, ApiError> {
    get_settings_impl(state, "_all").await
}

pub async fn get_settings_index(
    State(state): State<AppState>,
    Path(pattern): Path<String>,
) -> Result<Response, ApiError> {
    get_settings_impl(state, &pattern).await
}

async fn get_settings_impl(state: AppState, pattern: &str) -> Result<Response, ApiError> {
    let handles = state.engine.resolve_indices_including_closed(pattern)?;
    let mut out = Map::new();
    for h in handles {
        let meta = state.engine.index_metadata_json(&h);
        out.insert(h.name.clone(), json!({ "settings": meta["settings"] }));
    }
    Ok(es_ok(Value::Object(out)))
}

pub async fn put_settings_index(
    State(state): State<AppState>,
    Path(index): Path<String>,
    body: Bytes,
) -> Result<Response, ApiError> {
    if !body.is_empty() {
        let val: Value = serde_json::from_slice(&body)
            .map_err(|e| RsError::ParsingException(format!("invalid settings body: {e}")))?;
        state.engine.update_index_settings(&index, &val)?;
    }
    Ok(es_ok(json!({ "acknowledged": true })))
}

pub async fn post_aliases(
    State(state): State<AppState>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let val: Value = serde_json::from_slice(&body)
        .map_err(|e| RsError::ParsingException(format!("invalid aliases body: {e}")))?;
    let actions = val
        .get("actions")
        .and_then(|v| v.as_array())
        .ok_or_else(|| RsError::ParsingException("aliases request missing 'actions' array".into()))?;
    if state.coord.is_single_node() {
        state.engine.update_aliases(actions)?;
    } else {
        state.coord.update_aliases(actions.clone()).await?;
    }
    Ok(es_ok(json!({ "acknowledged": true })))
}

pub async fn get_aliases_all(State(state): State<AppState>) -> Result<Response, ApiError> {
    get_aliases_impl(state, "_all").await
}

pub async fn get_aliases_index(
    State(state): State<AppState>,
    Path(pattern): Path<String>,
) -> Result<Response, ApiError> {
    get_aliases_impl(state, &pattern).await
}

pub async fn get_alias_index_name(
    State(state): State<AppState>,
    Path((pattern, alias_name)): Path<(String, String)>,
) -> Result<Response, ApiError> {
    let handles = state.engine.resolve_indices_including_closed(&pattern)?;
    let mut out = Map::new();
    for h in handles {
        let matched: Map<String, Value> = h
            .aliases
            .read()
            .iter()
            .filter(|a| *a == &alias_name || rs_storage::wildcard_match(&alias_name, a))
            .map(|a| (a.clone(), json!({})))
            .collect();
        if !matched.is_empty() {
            out.insert(h.name.clone(), json!({ "aliases": matched }));
        }
    }
    if out.is_empty() {
        return Ok(es_json(
            StatusCode::NOT_FOUND,
            json!({
                "error": {
                    "type": "resource_not_found_exception",
                    "reason": format!("alias [{alias_name}] missing")
                },
                "status": 404
            }),
        ));
    }
    Ok(es_ok(Value::Object(out)))
}

pub async fn put_alias_index(
    State(state): State<AppState>,
    Path((index, alias_name)): Path<(String, String)>,
    body: Bytes,
) -> Result<Response, ApiError> {
    if !body.is_empty() {
        let _: Value = serde_json::from_slice(&body)
            .map_err(|e| RsError::ParsingException(format!("invalid alias body: {e}")))?;
    }
    let actions = vec![json!({ "add": { "index": index, "alias": alias_name } })];
    if state.coord.is_single_node() {
        state.engine.update_aliases(&actions)?;
    } else {
        state.coord.update_aliases(actions).await?;
    }
    Ok(es_ok(json!({ "acknowledged": true })))
}

pub async fn delete_alias_index(
    State(state): State<AppState>,
    Path((index, alias_name)): Path<(String, String)>,
) -> Result<Response, ApiError> {
    let actions = vec![json!({ "remove": { "index": index, "alias": alias_name } })];
    if state.coord.is_single_node() {
        state.engine.update_aliases(&actions)?;
    } else {
        state.coord.update_aliases(actions).await?;
    }
    Ok(es_ok(json!({ "acknowledged": true })))
}

async fn get_aliases_impl(state: AppState, pattern: &str) -> Result<Response, ApiError> {
    let handles = state.engine.resolve_indices_including_closed(pattern)?;
    let mut out = Map::new();
    for h in handles {
        let amap: Map<String, Value> = h
            .aliases
            .read()
            .iter()
            .map(|a| (a.clone(), json!({})))
            .collect();
        out.insert(h.name.clone(), json!({ "aliases": amap }));
    }
    Ok(es_ok(Value::Object(out)))
}

// ---------- Single Document CRUD ----------

#[derive(Debug, Deserialize, Default)]
pub struct DocWriteParams {
    pub refresh: Option<String>,
    pub routing: Option<String>,
    pub op_type: Option<String>,
    pub pipeline: Option<String>,
    pub if_seq_no: Option<u64>,
    pub if_primary_term: Option<u64>,
    pub wait_for_completion: Option<bool>,
}

pub async fn post_doc_auto_id(
    State(state): State<AppState>,
    Path(index): Path<String>,
    Query(params): Query<DocWriteParams>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let id = Uuid::now_v7().to_string();
    index_doc_impl(state, index, id, params, WriteOpType::Index, body).await
}

pub async fn put_doc(
    State(state): State<AppState>,
    Path((index, id)): Path<(String, String)>,
    Query(params): Query<DocWriteParams>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let op = if params.op_type.as_deref() == Some("create") {
        WriteOpType::Create
    } else {
        WriteOpType::Index
    };
    index_doc_impl(state, index, id, params, op, body).await
}

pub async fn create_doc(
    State(state): State<AppState>,
    Path((index, id)): Path<(String, String)>,
    Query(params): Query<DocWriteParams>,
    body: Bytes,
) -> Result<Response, ApiError> {
    index_doc_impl(state, index, id, params, WriteOpType::Create, body).await
}

async fn index_doc_impl(
    state: AppState,
    index: String,
    id: String,
    params: DocWriteParams,
    op_type: WriteOpType,
    body: Bytes,
) -> Result<Response, ApiError> {
    let refresh = parse_refresh_param(params.refresh.as_deref());
    let Some(src) = state.engine.apply_ingest_pipeline(
        &index,
        params.pipeline.as_deref(),
        body.to_vec(),
    )? else {
        return Ok(es_ok(json!({
            "_index": index,
            "_id": id,
            "_version": -1,
            "result": "noop",
            "_shards": { "total": 0, "successful": 0, "failed": 0 }
        })));
    };
    let (resolved_index, _sid, outcome) = state
        .coord
        .distributed_put_doc(
            &index,
            id,
            src,
            params.routing.as_deref(),
            op_type,
            params.if_seq_no,
            params.if_primary_term,
            refresh,
        )
        .await?;

    state.telemetry.record_indexed(1, false);
    let status = if outcome.result == "created" {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok(es_json(
        status,
        json!({
            "_index": resolved_index,
            "_id": outcome.id,
            "_version": outcome.version,
            "result": outcome.result,
            "_shards": { "total": 1, "successful": 1, "failed": 0 },
            "_seq_no": outcome.seq_no,
            "_primary_term": outcome.primary_term
        }),
    ))
}

pub async fn update_doc(
    State(state): State<AppState>,
    Path((index, id)): Path<(String, String)>,
    Query(params): Query<DocWriteParams>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let val: Value = serde_json::from_slice(&body)
        .map_err(|e| RsError::ParsingException(format!("invalid update JSON: {e}")))?;
    let refresh = parse_refresh_param(params.refresh.as_deref());

    let (resolved_index, _sid, outcome) = if let Some(script_val) = val.get("script") {
        let raw_script = ScriptSpec::from_es_json(script_val)?;
        let script = state.engine.resolve_script(raw_script)?;
        let upsert = val.get("upsert").cloned();
        state
            .coord
            .distributed_script_update_doc(
                &index,
                id,
                script,
                upsert,
                params.routing.as_deref(),
                params.if_seq_no,
                params.if_primary_term,
                refresh,
            )
            .await?
    } else {
        let doc_patch = val
            .get("doc")
            .cloned()
            .ok_or_else(|| RsError::ParsingException("update body missing 'doc' or 'script'".into()))?;
        let doc_as_upsert = val
            .get("doc_as_upsert")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        state
            .coord
            .distributed_update_doc(
                &index,
                id,
                doc_patch,
                doc_as_upsert,
                params.routing.as_deref(),
                params.if_seq_no,
                params.if_primary_term,
                refresh,
            )
            .await?
    };

    state.telemetry.record_indexed(1, false);
    let status = if outcome.result == "created" {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok(es_json(
        status,
        json!({
            "_index": resolved_index,
            "_id": outcome.id,
            "_version": outcome.version,
            "result": outcome.result,
            "_shards": { "total": 1, "successful": 1, "failed": 0 },
            "_seq_no": outcome.seq_no,
            "_primary_term": outcome.primary_term
        }),
    ))
}

#[derive(Debug, Deserialize, Default)]
pub struct DocReadParams {
    pub routing: Option<String>,
}

pub async fn get_doc(
    State(state): State<AppState>,
    principal: Option<Extension<AuthenticatedPrincipal>>,
    Path((index, id)): Path<(String, String)>,
    Query(params): Query<DocReadParams>,
) -> Result<Response, ApiError> {
    let (resolved_index, doc_opt) = state
        .coord
        .distributed_get_doc(&index, &id, params.routing.as_deref())
        .await?;
    match doc_opt {
        Some(doc) => {
            let mut source: Value = serde_json::from_slice(&doc.source).unwrap_or(Value::Null);
            if let Some(Extension(ref p)) = principal {
                let pol = resolve_dls_fls_for_concrete_index(&state, p, &resolved_index);
                if !pol.unrestricted {
                    if let Some(ref dls_q) = pol.dls_query {
                        if !doc_matches_dls_value(&source, dls_q) {
                            return Ok(es_json(
                                StatusCode::NOT_FOUND,
                                json!({ "_index": resolved_index, "_id": id, "found": false }),
                            ));
                        }
                    }
                    apply_fls_to_json(&mut source, &pol.fls_includes, &pol.fls_excludes);
                }
            }
            Ok(es_ok(json!({
                "_index": resolved_index,
                "_id": doc.id,
                "_version": doc.meta.version,
                "_seq_no": doc.meta.seq_no,
                "_primary_term": doc.meta.primary_term,
                "found": true,
                "_source": source
            })))
        }
        None => Ok(es_json(
            StatusCode::NOT_FOUND,
            json!({
                "_index": resolved_index,
                "_id": id,
                "found": false
            }),
        )),
    }
}

pub async fn get_doc_source(
    State(state): State<AppState>,
    principal: Option<Extension<AuthenticatedPrincipal>>,
    Path((index, id)): Path<(String, String)>,
    Query(params): Query<DocReadParams>,
) -> Result<Response, ApiError> {
    let (resolved_index, doc_opt) = state
        .coord
        .distributed_get_doc(&index, &id, params.routing.as_deref())
        .await?;
    match doc_opt {
        Some(doc) => {
            let mut source: Value = serde_json::from_slice(&doc.source).unwrap_or(Value::Null);
            if let Some(Extension(ref p)) = principal {
                let pol = resolve_dls_fls_for_concrete_index(&state, p, &resolved_index);
                if !pol.unrestricted {
                    if let Some(ref dls_q) = pol.dls_query {
                        if !doc_matches_dls_value(&source, dls_q) {
                            return Err(RsError::DocumentMissing { index, id }.into());
                        }
                    }
                    apply_fls_to_json(&mut source, &pol.fls_includes, &pol.fls_excludes);
                }
            }
            Ok(es_ok(source))
        }
        None => Err(RsError::DocumentMissing { index, id }.into()),
    }
}

pub async fn head_doc(
    State(state): State<AppState>,
    principal: Option<Extension<AuthenticatedPrincipal>>,
    Path((index, id)): Path<(String, String)>,
    Query(params): Query<DocReadParams>,
) -> StatusCode {
    match state
        .coord
        .distributed_get_doc(&index, &id, params.routing.as_deref())
        .await
    {
        Ok((resolved_index, Some(doc))) => {
            if let Some(Extension(ref p)) = principal {
                let pol = resolve_dls_fls_for_concrete_index(&state, p, &resolved_index);
                if let Some(ref dls_q) = pol.dls_query {
                    let source: Value = serde_json::from_slice(&doc.source).unwrap_or(Value::Null);
                    if !doc_matches_dls_value(&source, dls_q) {
                        return StatusCode::NOT_FOUND;
                    }
                }
            }
            StatusCode::OK
        }
        _ => StatusCode::NOT_FOUND,
    }
}

pub async fn delete_doc(
    State(state): State<AppState>,
    Path((index, id)): Path<(String, String)>,
    Query(params): Query<DocWriteParams>,
) -> Result<Response, ApiError> {
    let refresh = parse_refresh_param(params.refresh.as_deref());
    let (resolved_index, _sid, outcome) = state
        .coord
        .distributed_delete_doc(
            &index,
            id,
            params.routing.as_deref(),
            params.if_seq_no,
            params.if_primary_term,
            refresh,
        )
        .await?;
    let status = if outcome.result == "deleted" {
        StatusCode::OK
    } else {
        StatusCode::NOT_FOUND
    };
    Ok(es_json(
        status,
        json!({
            "_index": resolved_index,
            "_id": outcome.id,
            "_version": outcome.version,
            "result": outcome.result,
            "_shards": { "total": 1, "successful": 1, "failed": 0 },
            "_seq_no": outcome.seq_no,
            "_primary_term": outcome.primary_term
        }),
    ))
}

pub async fn mget_root(
    State(state): State<AppState>,
    principal: Option<Extension<AuthenticatedPrincipal>>,
    body: Bytes,
) -> Result<Response, ApiError> {
    mget_impl(state, principal.map(|e| e.0), None, body).await
}

pub async fn mget_index(
    State(state): State<AppState>,
    principal: Option<Extension<AuthenticatedPrincipal>>,
    Path(index): Path<String>,
    body: Bytes,
) -> Result<Response, ApiError> {
    mget_impl(state, principal.map(|e| e.0), Some(index), body).await
}

async fn mget_impl(
    state: AppState,
    principal: Option<AuthenticatedPrincipal>,
    default_index: Option<String>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let val: Value = serde_json::from_slice(&body)
        .map_err(|e| RsError::ParsingException(format!("invalid _mget JSON: {e}")))?;

    let mut pairs: Vec<(String, String, Option<String>)> = Vec::new();
    if let Some(docs) = val.get("docs").and_then(|v| v.as_array()) {
        for d in docs {
            let idx = d
                .get("_index")
                .and_then(|v| v.as_str())
                .or(default_index.as_deref())
                .ok_or_else(|| RsError::ParsingException("_mget item missing '_index'".into()))?;
            let id = d
                .get("_id")
                .and_then(|v| v.as_str())
                .ok_or_else(|| RsError::ParsingException("_mget item missing '_id'".into()))?;
            let routing = d
                .get("routing")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string());
            pairs.push((idx.to_string(), id.to_string(), routing));
        }
    } else if let Some(ids) = val.get("ids").and_then(|v| v.as_array()) {
        let idx = default_index
            .as_deref()
            .ok_or_else(|| RsError::ParsingException("_mget with 'ids' requires index in URL".into()))?;
        for id_v in ids {
            if let Some(id) = id_v.as_str() {
                pairs.push((idx.to_string(), id.to_string(), None));
            }
        }
    }

    let mut docs_out = Vec::with_capacity(pairs.len());
    for (idx, id, routing) in pairs {
        state.ensure_index_action(principal.as_ref(), &idx, ActionPrivilege::Read)?;
        match state
            .coord
            .distributed_get_doc(&idx, &id, routing.as_deref())
            .await
        {
            Ok((resolved, Some(doc))) => {
                let mut src: Value = serde_json::from_slice(&doc.source).unwrap_or(Value::Null);
                let mut blocked = false;
                if let Some(ref p) = principal {
                    let pol = resolve_dls_fls_for_concrete_index(&state, p, &resolved);
                    if !pol.unrestricted {
                        if let Some(ref dls_q) = pol.dls_query {
                            if !doc_matches_dls_value(&src, dls_q) {
                                blocked = true;
                            }
                        }
                        if !blocked {
                            apply_fls_to_json(&mut src, &pol.fls_includes, &pol.fls_excludes);
                        }
                    }
                }
                if blocked {
                    docs_out.push(json!({ "_index": resolved, "_id": id, "found": false }));
                } else {
                    docs_out.push(json!({
                        "_index": resolved,
                        "_id": doc.id,
                        "_version": doc.meta.version,
                        "_seq_no": doc.meta.seq_no,
                        "_primary_term": doc.meta.primary_term,
                        "found": true,
                        "_source": src
                    }));
                }
            }
            Ok((resolved, None)) => {
                docs_out.push(json!({
                    "_index": resolved,
                    "_id": id,
                    "found": false
                }));
            }
            Err(RsError::IndexNotFound(_)) | Err(RsError::DocumentMissing { .. }) => {
                docs_out.push(json!({
                    "_index": idx,
                    "_id": id,
                    "found": false
                }));
            }
            Err(err) => {
                docs_out.push(json!({
                    "_index": idx,
                    "_id": id,
                    "error": {
                        "type": err.es_error_type(),
                        "reason": err.to_string(),
                        "index": idx
                    }
                }));
            }
        }
    }
    Ok(es_ok(json!({ "docs": docs_out })))
}

// ---------- Search, Multi-Search, Count, Delete-By-Query ----------

#[derive(Debug, Deserialize, Default)]
pub struct SearchUrlParams {
    pub q: Option<String>,
    pub from: Option<usize>,
    pub size: Option<usize>,
    pub sort: Option<String>,
    pub profile: Option<bool>,
    pub scroll: Option<String>,
    pub routing: Option<String>,
    pub timeout: Option<String>,
    pub terminate_after: Option<u64>,
    pub search_type: Option<String>,
    pub typed_keys: Option<bool>,
    #[serde(rename = "_source")]
    pub source: Option<String>,
    #[serde(rename = "_source_includes")]
    pub source_includes: Option<String>,
    #[serde(rename = "_source_excludes")]
    pub source_excludes: Option<String>,
}

#[derive(Debug, Deserialize, Default)]
pub struct MsearchUrlParams {
    pub typed_keys: Option<bool>,
}

pub async fn search_root(
    State(state): State<AppState>,
    principal: Option<Extension<AuthenticatedPrincipal>>,
    Query(params): Query<SearchUrlParams>,
    body: Bytes,
) -> Result<Response, ApiError> {
    search_impl(state, principal.map(|e| e.0), "_all".to_string(), params, body).await
}

pub async fn search_index(
    State(state): State<AppState>,
    principal: Option<Extension<AuthenticatedPrincipal>>,
    Path(pattern): Path<String>,
    Query(params): Query<SearchUrlParams>,
    body: Bytes,
) -> Result<Response, ApiError> {
    search_impl(state, principal.map(|e| e.0), pattern, params, body).await
}

async fn search_impl(
    state: AppState,
    principal: Option<AuthenticatedPrincipal>,
    pattern: String,
    params: SearchUrlParams,
    body: Bytes,
) -> Result<Response, ApiError> {
    let body_json: Value = if body.is_empty() {
        json!({})
    } else {
        serde_json::from_slice(&body)
            .map_err(|e| RsError::ParsingException(format!("invalid search body JSON: {e}")))?
    };

    let mut req = SearchRequest::from_es_json(&body_json)?;
    if let Some(r) = params.routing {
        req.routing = Some(r);
    }
    if let Some(t) = params.timeout.as_deref().and_then(parse_duration_ms) {
        req.timeout_ms = Some(t.max(1) as u64);
    }
    if let Some(ta) = params.terminate_after {
        req.terminate_after = Some(ta);
    }
    if params.search_type.as_deref() == Some("dfs_query_then_fetch") {
        req.dfs_query_then_fetch = true;
    }
    if let Some(q) = params.q {
        req.query = QueryNode::QueryString {
            query: q,
            default_field: None,
            fields: Vec::new(),
            default_operator: MatchOperator::Or,
            boost: 1.0,
        };
    }
    if let Some(from) = params.from {
        req.from = from;
    }
    if let Some(size) = params.size {
        req.size = size;
    }
    if let Some(sort_str) = params.sort {
        for part in sort_str.split(',') {
            let (field, order) = match part.split_once(':') {
                Some((f, o)) if o.eq_ignore_ascii_case("desc") => (f, SortOrder::Desc),
                Some((f, _)) => (f, SortOrder::Asc),
                None => (part, SortOrder::Asc),
            };
            if !field.trim().is_empty() {
                req.sort.push(SortSpec {
                    field: field.trim().to_string(),
                    order,
                    geo_distance: None,
                });
            }
        }
    }
    if let Some(src_param) = params.source.as_deref() {
        let trimmed = src_param.trim();
        if trimmed.eq_ignore_ascii_case("false") || trimmed == "0" {
            req.source_filter = SourceFilter::None;
        } else if trimmed.eq_ignore_ascii_case("true") || trimmed == "1" {
            req.source_filter = SourceFilter::All;
        } else {
            let incs: Vec<String> = trimmed
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect();
            if !incs.is_empty() {
                req.source_filter = SourceFilter::Patterns {
                    includes: incs,
                    excludes: Vec::new(),
                };
            }
        }
    }
    if params.source_includes.is_some() || params.source_excludes.is_some() {
        let url_inc: Vec<String> = params
            .source_includes
            .as_deref()
            .unwrap_or("")
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
        let url_exc: Vec<String> = params
            .source_excludes
            .as_deref()
            .unwrap_or("")
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
        if !url_inc.is_empty() || !url_exc.is_empty() {
            match &mut req.source_filter {
                SourceFilter::None => {}
                SourceFilter::All => {
                    req.source_filter = SourceFilter::Patterns {
                        includes: url_inc,
                        excludes: url_exc,
                    };
                }
                SourceFilter::Patterns { includes, excludes } => {
                    includes.extend(url_inc);
                    excludes.extend(url_exc);
                }
            }
        }
    }
    let user_requested_profile = req.profile || params.profile.unwrap_or(false);
    let typed_keys = params.typed_keys.unwrap_or(false);
    let agg_specs = if typed_keys {
        Some(req.aggs.clone())
    } else {
        None
    };
    let scroll_ttl = params
        .scroll
        .as_deref()
        .and_then(parse_duration_ms)
        .map(|d| d as u64);
    let requested_page_size = req.size;
    if scroll_ttl.is_some() {
        // Materialize full ordered cursor window for scroll pagination.
        req.size = req.size.max(100_000);
    }
    req.profile = true;
    req.raw_source_passthrough = scroll_ttl.is_none();

    let start = Instant::now();
    let mut resp = if let Some(pit_id) = req.pit_id.clone() {
        let pit = state.coord.sessions.get_pit(&pit_id)?;
        state
            .security
            .authorize_owner(principal.as_ref(), pit.owner.as_deref())?;
        execute_authorized_pit_search(&state, principal.as_ref(), &pit, req).await?
    } else {
        execute_authorized_search_with_dls_fls(&state, principal.as_ref(), &pattern, req).await?
    };
    let took_us = start.elapsed().as_micros() as u64;

    let (tot_segs, pruned_segs) = resp
        .profile
        .as_ref()
        .map(|p| (p.total_segments, p.pruned_segments))
        .unwrap_or((0, 0));

    state.telemetry.record_search(
        &pattern,
        took_us,
        resp.total_hits,
        tot_segs,
        pruned_segs,
        &body_json,
    );

    if !user_requested_profile {
        resp.profile = None;
    }

    if let Some(ttl_ms) = scroll_ttl {
        let all_json_hits: Vec<Value> = resp
            .to_es_json()
            .get("hits")
            .and_then(|h| h.get("hits"))
            .and_then(|a| a.as_array())
            .cloned()
            .unwrap_or_default();
        let batch_sz = requested_page_size.max(1);
        let first_len = batch_sz.min(all_json_hits.len());
        let scroll_id = state.coord.sessions.create_scroll_with_owner(
            resp.total_hits,
            resp.total_shards,
            batch_sz,
            all_json_hits,
            first_len,
            ttl_ms,
            principal.as_ref().map(|p| p.username.clone()),
        );
        resp.hits.truncate(first_len);
        resp.scroll_id = Some(scroll_id);
    }

    if let Some(ref specs) = agg_specs {
        if !resp.aggs.is_empty() {
            rs_query::agg::apply_typed_keys(&mut resp.aggs, specs);
        }
    }

    Ok((
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        )],
        resp.to_es_json_bytes(),
    )
        .into_response())
}

pub async fn msearch_root(
    State(state): State<AppState>,
    principal: Option<Extension<AuthenticatedPrincipal>>,
    Query(params): Query<MsearchUrlParams>,
    body: Bytes,
) -> Result<Response, ApiError> {
    msearch_impl(state, principal.map(|e| e.0), None, params, body).await
}

pub async fn msearch_index(
    State(state): State<AppState>,
    principal: Option<Extension<AuthenticatedPrincipal>>,
    Path(index): Path<String>,
    Query(params): Query<MsearchUrlParams>,
    body: Bytes,
) -> Result<Response, ApiError> {
    msearch_impl(state, principal.map(|e| e.0), Some(index), params, body).await
}

async fn msearch_impl(
    state: AppState,
    principal: Option<AuthenticatedPrincipal>,
    default_index: Option<String>,
    params: MsearchUrlParams,
    body: Bytes,
) -> Result<Response, ApiError> {
    let start = Instant::now();
    let text = std::str::from_utf8(&body)
        .map_err(|e| RsError::ParsingException(format!("_msearch body must be UTF-8: {e}")))?;

    let mut lines = text.lines();
    let mut responses = Vec::new();
    while let Some(hdr_line) = lines.next() {
        let hdr_trim = hdr_line.trim();
        if hdr_trim.is_empty() {
            continue;
        }
        let hdr_val: Value = serde_json::from_str(hdr_trim)
            .map_err(|e| RsError::ParsingException(format!("invalid _msearch header JSON: {e}")))?;
        let body_line = lines.next().ok_or_else(|| {
            RsError::ParsingException("_msearch header missing search body line".into())
        })?;
        let target = match hdr_val.get("index") {
            Some(Value::String(s)) => s.clone(),
            Some(Value::Array(arr)) => {
                let mut names = Vec::with_capacity(arr.len());
                for elem in arr {
                    let s = elem.as_str().ok_or_else(|| {
                        RsError::ParsingException(
                            "_msearch header 'index' array elements must be strings".into(),
                        )
                    })?;
                    names.push(s);
                }
                if names.is_empty() {
                    default_index.clone().unwrap_or_else(|| "_all".to_string())
                } else {
                    names.join(",")
                }
            }
            Some(Value::Null) | None => {
                default_index.clone().unwrap_or_else(|| "_all".to_string())
            }
            Some(_) => {
                return Err(RsError::ParsingException(
                    "_msearch header 'index' must be a string or array of strings".into(),
                )
                .into());
            }
        };

        if state.security.enabled {
            let _ = state.resolve_authorized_read_pattern(principal.as_ref(), &target)?;
        }
        let item_typed_keys = hdr_val
            .get("typed_keys")
            .and_then(|v| v.as_bool())
            .or(params.typed_keys)
            .unwrap_or(false);
        match serde_json::from_str::<Value>(body_line)
            .map_err(RsError::from)
            .and_then(|bv| SearchRequest::from_es_json(&bv))
        {
            Ok(req) => {
                let agg_specs = if item_typed_keys {
                    Some(req.aggs.clone())
                } else {
                    None
                };
                match execute_authorized_search_with_dls_fls(
                    &state,
                    principal.as_ref(),
                    &target,
                    req,
                )
                .await
                {
                    Ok(mut resp) => {
                        if let Some(ref specs) = agg_specs {
                            if !resp.aggs.is_empty() {
                                rs_query::agg::apply_typed_keys(&mut resp.aggs, specs);
                            }
                        }
                        let mut val = resp.to_es_json();
                        if let Some(m) = val.as_object_mut() {
                            m.insert("status".into(), json!(200));
                        }
                        responses.push(val);
                    }
                    Err(err) => {
                        responses.push(err.to_es_json());
                    }
                }
            }
            Err(err) => {
                responses.push(err.to_es_json());
            }
        }
    }

    Ok(es_ok(json!({
        "took": start.elapsed().as_millis() as u64,
        "responses": responses
    })))
}

pub async fn count_root(
    State(state): State<AppState>,
    principal: Option<Extension<AuthenticatedPrincipal>>,
    body: Bytes,
) -> Result<Response, ApiError> {
    count_impl(state, principal.map(|e| e.0), "_all".into(), body).await
}

pub async fn count_index(
    State(state): State<AppState>,
    principal: Option<Extension<AuthenticatedPrincipal>>,
    Path(pattern): Path<String>,
    body: Bytes,
) -> Result<Response, ApiError> {
    count_impl(state, principal.map(|e| e.0), pattern, body).await
}

async fn count_impl(
    state: AppState,
    principal: Option<AuthenticatedPrincipal>,
    pattern: String,
    body: Bytes,
) -> Result<Response, ApiError> {
    let req = if body.is_empty() {
        SearchRequest::default()
    } else {
        let val: Value = serde_json::from_slice(&body)
            .map_err(|e| RsError::ParsingException(format!("invalid _count JSON: {e}")))?;
        SearchRequest::from_es_json(&val)?
    };
    let (count, shards) = if state.security.enabled {
        let allowed = state.resolve_authorized_read_pattern(principal.as_ref(), &pattern)?;
        if allowed.is_empty() {
            (0, 0)
        } else if let Some(ref p) = principal {
            let groups = group_indices_by_dls_fls(&state, p, &allowed)?;
            let mut total_count = 0u64;
            let mut total_shards = 0usize;
            for (names, pol) in groups {
                let eff_q = if let Some(ref dq) = pol.dls_query {
                    let parsed = rs_query::dsl::parse_query(dq)?;
                    QueryNode::Bool {
                        must: vec![req.query.clone()],
                        filter: vec![parsed],
                        should: Vec::new(),
                        must_not: Vec::new(),
                        minimum_should_match: None,
                        boost: 1.0,
                    }
                } else {
                    req.query.clone()
                };
                let pat = names.join(",");
                let (c, s) = state
                    .coord
                    .distributed_count(&pat, eff_q, req.now_ms)
                    .await?;
                total_count += c;
                total_shards += s;
            }
            (total_count, total_shards)
        } else {
            return Err(RsError::SecurityException("missing authentication credentials".into()).into());
        }
    } else {
        state
            .coord
            .distributed_count(&pattern, req.query, req.now_ms)
            .await?
    };
    Ok(es_ok(json!({
        "count": count,
        "_shards": {
            "total": shards,
            "successful": shards,
            "skipped": 0,
            "failed": 0
        }
    })))
}

pub async fn delete_by_query(
    State(state): State<AppState>,
    principal: Option<Extension<AuthenticatedPrincipal>>,
    Path(pattern): Path<String>,
    Query(params): Query<DocWriteParams>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let owner = principal.as_ref().map(|p| p.0.username.clone());
    state.ensure_index_action(
        principal.as_ref().map(|p| &p.0),
        &pattern,
        ActionPrivilege::Write,
    )?;
    let start = Instant::now();
    let req = if body.is_empty() {
        SearchRequest::default()
    } else {
        let val: Value = serde_json::from_slice(&body)
            .map_err(|e| RsError::ParsingException(format!("invalid _delete_by_query JSON: {e}")))?;
        SearchRequest::from_es_json(&val)?
    };
    let principal_owned = principal.map(|e| e.0);
    let refresh = parse_refresh_param(params.refresh.as_deref());
    if params.wait_for_completion == Some(false) {
        let tid = state.coord.tasks.start_task_with_owner(
            "indices:data/write/delete/byquery",
            &format!("delete-by-query [{pattern}]"),
            true,
            owner,
        );
        let st = state.clone();
        let tid_bg = tid.clone();
        let pat_bg = pattern.clone();
        tokio::spawn(async move {
            let st_match = st.clone();
            let pat_match = pat_bg.clone();
            let res: Result<Value, RsError> = async {
                let matched = tokio::task::spawn_blocking(move || {
                    collect_authorized_matching_ids(
                        &st_match,
                        principal_owned.as_ref(),
                        &pat_match,
                        &req.query,
                        req.now_ms,
                    )
                })
                .await
                .map_err(|e| RsError::Internal(e.to_string()))??;
                if st.coord.tasks.is_cancelled(&tid_bg) {
                    return Err(RsError::Internal("task cancelled".into()));
                }
                let total = matched.len();
                let actions: Vec<BulkAction> = matched
                    .into_iter()
                    .map(|(index, id)| BulkAction {
                        index,
                        id: id.clone(),
                        routing: None,
                        request: ShardWriteRequest::Delete {
                            id,
                            if_seq_no: None,
                            if_primary_term: None,
                        },
                    })
                    .collect();
                let results = st.coord.distributed_bulk(actions, refresh).await?;
                let deleted = results
                    .iter()
                    .filter(|r| matches!(&r.outcome, Ok(o) if o.result == "deleted"))
                    .count();
                Ok(json!({
                    "took": start.elapsed().as_millis() as u64,
                    "timed_out": false,
                    "total": total,
                    "deleted": deleted,
                    "batches": 1,
                    "version_conflicts": 0,
                    "noops": 0,
                    "failures": []
                }))
            }
            .await;
            match res {
                Ok(v) => st.coord.tasks.complete_task(&tid_bg, v),
                Err(e) => st.coord.tasks.fail_task(&tid_bg, e.to_string()),
            }
        });
        return Ok(es_ok(json!({ "task": tid })));
    }
    let matched = collect_authorized_matching_ids(
        &state,
        principal_owned.as_ref(),
        &pattern,
        &req.query,
        req.now_ms,
    )?;
    let total = matched.len();
    let actions: Vec<BulkAction> = matched
        .into_iter()
        .map(|(index, id)| BulkAction {
            index,
            id: id.clone(),
            routing: None,
            request: ShardWriteRequest::Delete {
                id,
                if_seq_no: None,
                if_primary_term: None,
            },
        })
        .collect();
    let results = state.coord.distributed_bulk(actions, refresh).await?;
    let deleted = results
        .iter()
        .filter(|r| matches!(&r.outcome, Ok(o) if o.result == "deleted"))
        .count();
    Ok(es_ok(json!({
        "took": start.elapsed().as_millis() as u64,
        "timed_out": false,
        "total": total,
        "deleted": deleted,
        "batches": 1,
        "version_conflicts": 0,
        "noops": 0,
        "failures": []
    })))
}

// ---------- Lifecycle: Refresh / Flush / ForceMerge ----------

pub async fn refresh_all(State(state): State<AppState>) -> Result<Response, ApiError> {
    refresh_impl(state, None).await
}

pub async fn refresh_index(
    State(state): State<AppState>,
    Path(pattern): Path<String>,
) -> Result<Response, ApiError> {
    refresh_impl(state, Some(pattern)).await
}

async fn refresh_impl(state: AppState, pattern: Option<String>) -> Result<Response, ApiError> {
    let count = state.coord.distributed_refresh(pattern.as_deref()).await?;
    Ok(es_ok(json!({
        "_shards": { "total": count.max(1), "successful": count.max(1), "failed": 0 }
    })))
}

#[derive(Debug, Deserialize, Default)]
pub struct ForceMergeParams {
    pub max_num_segments: Option<usize>,
}

pub async fn forcemerge_all(
    State(state): State<AppState>,
    Query(params): Query<ForceMergeParams>,
) -> Result<Response, ApiError> {
    forcemerge_impl(state, None, params.max_num_segments.unwrap_or(1)).await
}

pub async fn forcemerge_index(
    State(state): State<AppState>,
    Path(pattern): Path<String>,
    Query(params): Query<ForceMergeParams>,
) -> Result<Response, ApiError> {
    forcemerge_impl(state, Some(pattern), params.max_num_segments.unwrap_or(1)).await
}

async fn forcemerge_impl(
    state: AppState,
    pattern: Option<String>,
    max_segs: usize,
) -> Result<Response, ApiError> {
    let merged = state
        .coord
        .distributed_forcemerge(pattern.as_deref(), max_segs)
        .await?;
    Ok(es_ok(json!({
        "_shards": { "total": 1, "successful": 1, "failed": 0 },
        "merged_segments": merged
    })))
}

fn parse_u32_flex(v: Option<&Value>) -> Option<u32> {
    v.and_then(|x| {
        x.as_u64()
            .map(|u| u as u32)
            .or_else(|| x.as_str().and_then(|s| s.parse::<u32>().ok()))
    })
}

pub fn parse_index_settings_json(s: &Value, state: &AppState) -> IndexSettings {
    let idx_s = s.get("index").unwrap_or(s);
    let mut st = IndexSettings {
        number_of_shards: state.engine.config.default_shards.max(1),
        number_of_replicas: 0,
        refresh_interval_ms: state.engine.config.refresh_interval_ms,
        default_pipeline: idx_s
            .get("default_pipeline")
            .and_then(|v| v.as_str())
            .map(|x| x.to_string()),
        final_pipeline: idx_s
            .get("final_pipeline")
            .and_then(|v| v.as_str())
            .map(|x| x.to_string()),
        ilm_policy: idx_s
            .get("lifecycle")
            .and_then(|l| l.get("name"))
            .and_then(|v| v.as_str())
            .map(|x| x.to_string()),
        analysis: s
            .get("analysis")
            .or_else(|| idx_s.get("analysis"))
            .and_then(|v| serde_json::from_value::<AnalysisSettings>(v.clone()).ok())
            .unwrap_or_default(),
        closed: false,
        hidden: idx_s.get("hidden").and_then(|v| v.as_bool()).unwrap_or(false),
    };
    if let Some(n) = parse_u32_flex(idx_s.get("number_of_shards")) {
        st.number_of_shards = n.max(1);
    }
    if let Some(r) = parse_u32_flex(idx_s.get("number_of_replicas")) {
        st.number_of_replicas = r;
    }
    if let Some(ri) = idx_s
        .get("refresh_interval")
        .and_then(|v| v.as_str())
        .and_then(parse_duration_ms)
    {
        st.refresh_interval_ms = ri.max(100) as u64;
    }
    st
}

pub fn resolve_dls_fls_for_concrete_index(
    state: &AppState,
    principal: &AuthenticatedPrincipal,
    concrete_index: &str,
) -> rs_security::DlsFlsPolicy {
    if let Some(ds) = state.engine.data_stream_for_backing_index(concrete_index) {
        state
            .security
            .resolve_dls_fls_with_aliases(principal, concrete_index, &[ds.as_str()])
    } else {
        state.security.resolve_dls_fls(principal, concrete_index)
    }
}

pub fn apply_dls_fls_to_search(
    state: &AppState,
    principal: &AuthenticatedPrincipal,
    pattern: &str,
    req: &mut SearchRequest,
) -> Result<(), RsError> {
    let pol = resolve_dls_fls_for_concrete_index(state, principal, pattern);
    apply_policy_to_search_req(&pol, req)
}

fn apply_policy_to_search_req(
    pol: &rs_security::DlsFlsPolicy,
    req: &mut SearchRequest,
) -> Result<(), RsError> {
    if !pol.unrestricted {
        if let Some(ref dls_q) = pol.dls_query {
            req.dls_filter = Some(rs_query::dsl::parse_query(dls_q)?);
        }
        req.fls_includes = pol.fls_includes.clone();
        req.fls_excludes = pol.fls_excludes.clone();
    }
    Ok(())
}

pub fn group_indices_by_dls_fls(
    state: &AppState,
    principal: &AuthenticatedPrincipal,
    indices: &[std::sync::Arc<rs_storage::IndexHandle>],
) -> Result<Vec<(Vec<String>, rs_security::DlsFlsPolicy)>, RsError> {
    let mut groups: Vec<(String, Vec<String>, rs_security::DlsFlsPolicy)> = Vec::new();
    for h in indices {
        let pol = resolve_dls_fls_for_concrete_index(state, principal, &h.name);
        let key = format!(
            "{:?}|{:?}|{:?}",
            pol.dls_query, pol.fls_includes, pol.fls_excludes
        );
        if let Some((_, names, _)) = groups.iter_mut().find(|(k, _, _)| k == &key) {
            names.push(h.name.clone());
        } else {
            groups.push((key, vec![h.name.clone()], pol));
        }
    }
    Ok(groups
        .into_iter()
        .map(|(_, names, pol)| (names, pol))
        .collect())
}

pub async fn execute_authorized_search_with_dls_fls(
    state: &AppState,
    principal: Option<&AuthenticatedPrincipal>,
    pattern: &str,
    mut req: SearchRequest,
) -> Result<rs_query::SearchResponse, RsError> {
    if !state.security.enabled {
        return state.coord.distributed_search(pattern, req).await;
    }
    let Some(p) = principal else {
        return Err(RsError::SecurityException(
            "missing authentication credentials".into(),
        ));
    };
    let allowed = state.resolve_authorized_read_pattern(Some(p), pattern)?;
    if allowed.is_empty() {
        return Ok(rs_query::SearchResponse::empty());
    }
    if state.security.is_superuser(p) {
        let eff = allowed
            .iter()
            .map(|h| h.name.as_str())
            .collect::<Vec<_>>()
            .join(",");
        return state.coord.distributed_search(&eff, req).await;
    }

    let groups = group_indices_by_dls_fls(state, p, &allowed)?;
    if groups.len() == 1 {
        let (names, pol) = groups.into_iter().next().unwrap();
        apply_policy_to_search_req(&pol, &mut req)?;
        return state.coord.distributed_search(&names.join(","), req).await;
    }

    // Multiple distinct DLS/FLS policies across matched indices: execute per policy group
    // so unrestricted access on one index can never dilute DLS/FLS on another.
    let mut merged = rs_query::SearchResponse::empty();
    let orig_from = req.from;
    let orig_size = req.size;
    let fetch_cap = orig_from.saturating_add(orig_size).max(1);
    let has_sort = !req.sort.is_empty();
    for (names, pol) in groups {
        let mut sub_req = req.clone();
        sub_req.from = 0;
        sub_req.size = if orig_size == 0 { 0 } else { fetch_cap };
        apply_policy_to_search_req(&pol, &mut sub_req)?;
        let sub_resp = state
            .coord
            .distributed_search(&names.join(","), sub_req)
            .await?;
        merged.took_ms = merged.took_ms.max(sub_resp.took_ms);
        merged.timed_out |= sub_resp.timed_out;
        merged.total_shards += sub_resp.total_shards;
        merged.successful_shards += sub_resp.successful_shards;
        merged.total_hits += sub_resp.total_hits;
        if let Some(ms) = sub_resp.max_score {
            merged.max_score = Some(merged.max_score.map_or(ms, |cur| cur.max(ms)));
        }
        merged.hits.extend(sub_resp.hits);
        for (k, v) in sub_resp.aggs {
            merged.aggs.entry(k).or_insert(v);
        }
        for (k, v) in sub_resp.suggest {
            merged.suggest.entry(k).or_insert(v);
        }
    }
    if !has_sort {
        merged.hits.sort_by(|a, b| {
            b.score
                .unwrap_or(0.0)
                .total_cmp(&a.score.unwrap_or(0.0))
                .then_with(|| a.id.cmp(&b.id))
        });
    }
    if orig_size == 0 {
        merged.hits.clear();
    } else if orig_from >= merged.hits.len() {
        merged.hits.clear();
    } else {
        merged.hits = merged
            .hits
            .into_iter()
            .skip(orig_from)
            .take(orig_size)
            .collect();
    }
    Ok(merged)
}

async fn execute_authorized_pit_search(
    state: &AppState,
    principal: Option<&AuthenticatedPrincipal>,
    pit: &std::sync::Arc<rs_query::PitSession>,
    mut req: SearchRequest,
) -> Result<rs_query::SearchResponse, RsError> {
    let breaker = state.coord.breaker.clone();
    if !state.security.enabled {
        let pit_c = pit.clone();
        return tokio::task::spawn_blocking(move || execute_search_on_pit(&pit_c, &req, Some(&breaker)))
            .await
            .map_err(|e| RsError::Internal(format!("pit search join error: {e}")))?;
    }
    let Some(p) = principal else {
        return Err(RsError::SecurityException(
            "missing authentication credentials".into(),
        ));
    };
    if state.security.is_superuser(p) || pit.index_snapshots.is_empty() {
        let pit_c = pit.clone();
        return tokio::task::spawn_blocking(move || execute_search_on_pit(&pit_c, &req, Some(&breaker)))
            .await
            .map_err(|e| RsError::Internal(format!("pit search join error: {e}")))?;
    }

    // Group PIT snapshots by per-index DLS/FLS policy so an unrestricted index in a multi-index PIT
    // can never bypass DLS/FLS on another index in the same PIT.
    let mut groups: Vec<(
        String,
        Vec<rs_query::cache::PitIndexSnapshot>,
        rs_security::DlsFlsPolicy,
    )> = Vec::new();
    for snap in &pit.index_snapshots {
        if !state.is_concrete_index_authorized(p, &snap.index_name, ActionPrivilege::Read) {
            continue;
        }
        let pol = resolve_dls_fls_for_concrete_index(state, p, &snap.index_name);
        let key = format!(
            "{}|{:?}|{:?}|{:?}",
            pol.unrestricted, pol.dls_query, pol.fls_includes, pol.fls_excludes
        );
        if let Some((_, snaps, _)) = groups.iter_mut().find(|(k, _, _)| k == &key) {
            snaps.push(snap.clone());
        } else {
            groups.push((key, vec![snap.clone()], pol));
        }
    }
    if groups.is_empty() {
        let mut empty = rs_query::SearchResponse::empty();
        empty.pit_id = Some(pit.id.clone());
        return Ok(empty);
    }
    if groups.len() == 1 {
        let (_, snaps, pol) = groups.into_iter().next().unwrap();
        apply_policy_to_search_req(&pol, &mut req)?;
        let sub_pit = std::sync::Arc::new(rs_query::PitSession {
            id: pit.id.clone(),
            owner: pit.owner.clone(),
            index_snapshots: snaps,
            expires_at: pit.expires_at,
        });
        return tokio::task::spawn_blocking(move || execute_search_on_pit(&sub_pit, &req, Some(&breaker)))
            .await
            .map_err(|e| RsError::Internal(format!("pit search join error: {e}")))?;
    }

    let mut merged = rs_query::SearchResponse::empty();
    merged.pit_id = Some(pit.id.clone());
    let orig_from = req.from;
    let orig_size = req.size;
    let fetch_cap = orig_from.saturating_add(orig_size).max(1);
    let has_sort = !req.sort.is_empty();
    for (_, snaps, pol) in groups {
        let mut sub_req = req.clone();
        sub_req.from = 0;
        sub_req.size = if orig_size == 0 { 0 } else { fetch_cap };
        apply_policy_to_search_req(&pol, &mut sub_req)?;
        let sub_pit = std::sync::Arc::new(rs_query::PitSession {
            id: pit.id.clone(),
            owner: pit.owner.clone(),
            index_snapshots: snaps,
            expires_at: pit.expires_at,
        });
        let brk = breaker.clone();
        let sub_resp = tokio::task::spawn_blocking(move || {
            execute_search_on_pit(&sub_pit, &sub_req, Some(&brk))
        })
        .await
        .map_err(|e| RsError::Internal(format!("pit search join error: {e}")))??;
        merged.took_ms = merged.took_ms.max(sub_resp.took_ms);
        merged.timed_out |= sub_resp.timed_out;
        merged.total_shards += sub_resp.total_shards;
        merged.successful_shards += sub_resp.successful_shards;
        merged.total_hits += sub_resp.total_hits;
        if let Some(ms) = sub_resp.max_score {
            merged.max_score = Some(merged.max_score.map_or(ms, |cur| cur.max(ms)));
        }
        merged.hits.extend(sub_resp.hits);
        for (k, v) in sub_resp.aggs {
            merged.aggs.entry(k).or_insert(v);
        }
        for (k, v) in sub_resp.suggest {
            merged.suggest.entry(k).or_insert(v);
        }
    }
    if !has_sort {
        merged.hits.sort_by(|a, b| {
            b.score
                .unwrap_or(0.0)
                .total_cmp(&a.score.unwrap_or(0.0))
                .then_with(|| a.id.cmp(&b.id))
        });
    }
    if orig_size == 0 || orig_from >= merged.hits.len() {
        merged.hits.clear();
    } else {
        merged.hits = merged
            .hits
            .into_iter()
            .skip(orig_from)
            .take(orig_size)
            .collect();
    }
    Ok(merged)
}

pub fn collect_authorized_matching_ids(
    state: &AppState,
    principal: Option<&AuthenticatedPrincipal>,
    pattern: &str,
    query: &QueryNode,
    now_ms: i64,
) -> Result<Vec<(String, String)>, RsError> {
    let indices = state.engine.resolve_indices(pattern)?;
    if !state.security.enabled {
        return Ok(collect_matching_doc_ids(&indices, query, now_ms));
    }
    let Some(p) = principal else {
        return Err(RsError::SecurityException(
            "missing authentication credentials".into(),
        ));
    };
    if state.security.is_superuser(p) {
        return Ok(collect_matching_doc_ids(&indices, query, now_ms));
    }
    let mut out = Vec::new();
    for h in indices {
        let pol = resolve_dls_fls_for_concrete_index(state, p, &h.name);
        let eff_q = if let Some(ref dls_q) = pol.dls_query {
            let parsed = rs_query::dsl::parse_query(dls_q)?;
            QueryNode::Bool {
                must: vec![query.clone()],
                filter: vec![parsed],
                should: Vec::new(),
                must_not: Vec::new(),
                minimum_should_match: None,
                boost: 1.0,
            }
        } else {
            query.clone()
        };
        out.extend(collect_matching_doc_ids(&[h], &eff_q, now_ms));
    }
    Ok(out)
}

fn doc_matches_dls_value(doc: &Value, dls_q: &Value) -> bool {
    let Ok(parsed) = rs_query::dsl::parse_query(dls_q) else {
        return false;
    };
    rs_query::eval_dls_query_on_json(&parsed, doc, chrono::Utc::now().timestamp_millis())
}

fn apply_fls_to_json(val: &mut Value, includes: &[String], excludes: &[String]) {
    if includes.is_empty() && excludes.is_empty() {
        return;
    }
    let taken = std::mem::replace(val, Value::Null);
    *val = rs_query::filter_json_fields(taken, includes, excludes);
}

// ---------- Index Lifecycle, Stats, Segments, Field Caps, Explain, Validate & Analyze ----------

pub async fn open_index(
    State(state): State<AppState>,
    Path(pattern): Path<String>,
) -> Result<Response, ApiError> {
    let opened = state.engine.open_index(&pattern)?;
    Ok(es_ok(json!({
        "acknowledged": true,
        "shards_acknowledged": true,
        "indices": opened
    })))
}

pub async fn close_index(
    State(state): State<AppState>,
    Path(pattern): Path<String>,
) -> Result<Response, ApiError> {
    let closed = state.engine.close_index(&pattern)?;
    Ok(es_ok(json!({
        "acknowledged": true,
        "shards_acknowledged": true,
        "indices": closed
    })))
}

pub async fn clone_index(
    State(state): State<AppState>,
    principal: Option<Extension<AuthenticatedPrincipal>>,
    Path((source, target)): Path<(String, String)>,
) -> Result<Response, ApiError> {
    state.ensure_index_action(
        principal.as_ref().map(|p| &p.0),
        &target,
        ActionPrivilege::Manage,
    )?;
    let docs = state.engine.clone_or_reshard_index(&source, &target, None)?;
    Ok(es_ok(json!({
        "acknowledged": true,
        "shards_acknowledged": true,
        "index": target,
        "copied_docs": docs
    })))
}

pub async fn shrink_index(
    State(state): State<AppState>,
    principal: Option<Extension<AuthenticatedPrincipal>>,
    Path((source, target)): Path<(String, String)>,
    body: Bytes,
) -> Result<Response, ApiError> {
    state.ensure_index_action(
        principal.as_ref().map(|p| &p.0),
        &target,
        ActionPrivilege::Manage,
    )?;
    let new_shards = if body.is_empty() {
        1
    } else {
        let val: Value = serde_json::from_slice(&body)
            .map_err(|e| RsError::ParsingException(format!("invalid _shrink JSON: {e}")))?;
        val.get("settings")
            .and_then(|s| s.get("index").unwrap_or(s).get("number_of_shards"))
            .and_then(|v| v.as_u64())
            .unwrap_or(1) as u32
    };
    let docs = state
        .engine
        .clone_or_reshard_index(&source, &target, Some(new_shards.max(1)))?;
    Ok(es_ok(json!({
        "acknowledged": true,
        "shards_acknowledged": true,
        "index": target,
        "copied_docs": docs
    })))
}

pub async fn split_index(
    State(state): State<AppState>,
    principal: Option<Extension<AuthenticatedPrincipal>>,
    Path((source, target)): Path<(String, String)>,
    body: Bytes,
) -> Result<Response, ApiError> {
    state.ensure_index_action(
        principal.as_ref().map(|p| &p.0),
        &target,
        ActionPrivilege::Manage,
    )?;
    let new_shards = if body.is_empty() {
        2
    } else {
        let val: Value = serde_json::from_slice(&body)
            .map_err(|e| RsError::ParsingException(format!("invalid _split JSON: {e}")))?;
        val.get("settings")
            .and_then(|s| s.get("index").unwrap_or(s).get("number_of_shards"))
            .and_then(|v| v.as_u64())
            .unwrap_or(2) as u32
    };
    let docs = state
        .engine
        .clone_or_reshard_index(&source, &target, Some(new_shards.max(1)))?;
    Ok(es_ok(json!({
        "acknowledged": true,
        "shards_acknowledged": true,
        "index": target,
        "copied_docs": docs
    })))
}

pub async fn index_stats_all(State(state): State<AppState>) -> Result<Response, ApiError> {
    index_stats_impl(state, "_all", None).await
}

pub async fn index_stats_all_metrics(
    State(state): State<AppState>,
    Path(metrics): Path<String>,
) -> Result<Response, ApiError> {
    index_stats_impl(state, "_all", Some(&metrics)).await
}

pub async fn index_stats_pattern(
    State(state): State<AppState>,
    Path(pattern): Path<String>,
) -> Result<Response, ApiError> {
    index_stats_impl(state, &pattern, None).await
}

pub async fn index_stats_pattern_metrics(
    State(state): State<AppState>,
    Path((pattern, metrics)): Path<(String, String)>,
) -> Result<Response, ApiError> {
    index_stats_impl(state, &pattern, Some(&metrics)).await
}

fn build_stats_section(
    docs: u64,
    deleted: u64,
    bytes: u64,
    segs: usize,
    metric_set: Option<&BTreeSet<&str>>,
) -> Value {
    let want = |k: &str| match metric_set {
        None => true,
        Some(set) => set.contains("_all") || set.contains("*") || set.contains(k),
    };
    let mut m = Map::new();
    if want("docs") {
        m.insert("docs".into(), json!({ "count": docs, "deleted": deleted }));
    }
    if want("store") {
        m.insert("store".into(), json!({ "size_in_bytes": bytes }));
    }
    if want("segments") {
        m.insert("segments".into(), json!({ "count": segs }));
    }
    Value::Object(m)
}

async fn index_stats_impl(
    state: AppState,
    pattern: &str,
    metrics: Option<&str>,
) -> Result<Response, ApiError> {
    let metric_set: Option<BTreeSet<&str>> = metrics.map(|m| {
        m.split(',')
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .collect()
    });
    let handles = state.engine.resolve_indices(pattern)?;
    let mut tot_docs = 0u64;
    let mut tot_del = 0u64;
    let mut tot_bytes = 0u64;
    let mut tot_segs = 0usize;
    let mut tot_shards = 0usize;
    let mut indices_obj = Map::new();
    for h in handles {
        let st = h.stats();
        tot_docs += st.live_docs;
        tot_del += st.deleted_docs;
        tot_bytes += st.disk_size_bytes;
        tot_segs += st.segment_count;
        tot_shards += st.shards.len();
        let sec = build_stats_section(
            st.live_docs,
            st.deleted_docs,
            st.disk_size_bytes,
            st.segment_count,
            metric_set.as_ref(),
        );
        indices_obj.insert(
            st.name.clone(),
            json!({
                "uuid": st.uuid,
                "primaries": sec,
                "total": sec
            }),
        );
    }
    let all_sec = build_stats_section(
        tot_docs,
        tot_del,
        tot_bytes,
        tot_segs,
        metric_set.as_ref(),
    );
    Ok(es_ok(json!({
        "_shards": { "total": tot_shards, "successful": tot_shards, "failed": 0 },
        "_all": {
            "primaries": all_sec,
            "total": all_sec
        },
        "indices": indices_obj
    })))
}

pub async fn segments_all(State(state): State<AppState>) -> Result<Response, ApiError> {
    Ok(es_ok(state.engine.segment_details(None)?))
}

pub async fn segments_pattern(
    State(state): State<AppState>,
    Path(pattern): Path<String>,
) -> Result<Response, ApiError> {
    Ok(es_ok(state.engine.segment_details(Some(&pattern))?))
}

pub async fn recovery_all(State(state): State<AppState>) -> Response {
    es_ok(state.coord.recovery_status(None))
}

pub async fn recovery_pattern(
    State(state): State<AppState>,
    Path(pattern): Path<String>,
) -> Response {
    es_ok(state.coord.recovery_status(Some(&pattern)))
}

#[derive(Debug, Deserialize, Default)]
pub struct FieldCapsParams {
    pub fields: Option<String>,
}

pub async fn field_caps_all(
    State(state): State<AppState>,
    Query(params): Query<FieldCapsParams>,
) -> Result<Response, ApiError> {
    let pats: Vec<String> = params
        .fields
        .as_deref()
        .map(|s| s.split(',').map(|x| x.trim().to_string()).collect())
        .unwrap_or_default();
    Ok(es_ok(state.engine.field_caps(None, &pats)?))
}

pub async fn field_caps_pattern(
    State(state): State<AppState>,
    Path(pattern): Path<String>,
    Query(params): Query<FieldCapsParams>,
) -> Result<Response, ApiError> {
    let pats: Vec<String> = params
        .fields
        .as_deref()
        .map(|s| s.split(',').map(|x| x.trim().to_string()).collect())
        .unwrap_or_default();
    Ok(es_ok(state.engine.field_caps(Some(&pattern), &pats)?))
}

pub async fn cache_clear_all(State(state): State<AppState>) -> Result<Response, ApiError> {
    let cleared = state.engine.clear_cache(None)?;
    Ok(es_ok(json!({
        "_shards": { "total": cleared.max(1), "successful": cleared.max(1), "failed": 0 }
    })))
}

pub async fn cache_clear_pattern(
    State(state): State<AppState>,
    Path(pattern): Path<String>,
) -> Result<Response, ApiError> {
    let cleared = state.engine.clear_cache(Some(&pattern))?;
    Ok(es_ok(json!({
        "_shards": { "total": cleared.max(1), "successful": cleared.max(1), "failed": 0 }
    })))
}

pub async fn resolve_index(
    State(state): State<AppState>,
    Path(pattern): Path<String>,
) -> Result<Response, ApiError> {
    let handles = state
        .engine
        .resolve_indices_including_closed(&pattern)
        .unwrap_or_default();
    let indices: Vec<Value> = handles
        .iter()
        .map(|h| {
            let aliases: Vec<String> = h.aliases.read().iter().cloned().collect();
            json!({
                "name": h.name,
                "attributes": if h.settings.read().closed { vec!["closed"] } else { vec!["open"] },
                "aliases": aliases
            })
        })
        .collect();
    let mut alias_map: std::collections::BTreeMap<String, Vec<String>> =
        std::collections::BTreeMap::new();
    for h in &handles {
        for a in h.aliases.read().iter() {
            if rs_storage::wildcard_match(&pattern, a) || pattern == "*" || pattern == "_all" {
                alias_map.entry(a.clone()).or_default().push(h.name.clone());
            }
        }
    }
    let aliases: Vec<Value> = alias_map
        .into_iter()
        .map(|(name, idx_list)| json!({ "name": name, "indices": idx_list }))
        .collect();
    let data_streams: Vec<Value> = state
        .engine
        .get_data_streams(Some(&pattern))
        .into_iter()
        .map(|ds| {
            json!({
                "name": ds.name,
                "backing_indices": ds.indices,
                "timestamp_field": ds.timestamp_field
            })
        })
        .collect();
    Ok(es_ok(json!({
        "indices": indices,
        "aliases": aliases,
        "data_streams": data_streams
    })))
}

pub async fn explain_doc(
    State(state): State<AppState>,
    principal: Option<Extension<AuthenticatedPrincipal>>,
    Path((index, id)): Path<(String, String)>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let val: Value = if body.is_empty() {
        json!({})
    } else {
        serde_json::from_slice(&body)
            .map_err(|e| RsError::ParsingException(format!("invalid _explain JSON: {e}")))?
    };
    let req = SearchRequest::from_es_json(&val)?;
    let handle = state.engine.get_index(&index)?;
    let mut eff_query = req.query;
    if let Some(Extension(ref p)) = principal {
        let pol = resolve_dls_fls_for_concrete_index(&state, p, &handle.name);
        if let Some(ref dls_q) = pol.dls_query {
            let parsed = rs_query::dsl::parse_query(dls_q)?;
            eff_query = QueryNode::Bool {
                must: vec![eff_query],
                filter: vec![parsed],
                should: Vec::new(),
                must_not: Vec::new(),
                minimum_should_match: None,
                boost: 1.0,
            };
        }
    }
    let out = explain_document(&handle, &id, &eff_query, req.now_ms);
    Ok(es_ok(out))
}

pub async fn validate_query_all(
    State(state): State<AppState>,
    body: Bytes,
) -> Result<Response, ApiError> {
    validate_query_impl(state, "_all", body).await
}

pub async fn validate_query_index(
    State(state): State<AppState>,
    Path(pattern): Path<String>,
    body: Bytes,
) -> Result<Response, ApiError> {
    validate_query_impl(state, &pattern, body).await
}

async fn validate_query_impl(
    state: AppState,
    pattern: &str,
    body: Bytes,
) -> Result<Response, ApiError> {
    let val: Value = if body.is_empty() {
        json!({})
    } else {
        serde_json::from_slice(&body)
            .map_err(|e| RsError::ParsingException(format!("invalid _validate/query JSON: {e}")))?
    };
    let handles = state.engine.resolve_indices(pattern).unwrap_or_default();
    let shards_n = handles.iter().map(|h| h.shards.len()).sum::<usize>().max(1);
    match SearchRequest::from_es_json(&val) {
        Ok(req) => Ok(es_ok(json!({
            "_shards": { "total": shards_n, "successful": shards_n, "failed": 0 },
            "valid": true,
            "explanations": [{
                "index": pattern,
                "valid": true,
                "explanation": format!("{:?}", req.query)
            }]
        }))),
        Err(e) => Ok(es_ok(json!({
            "_shards": { "total": shards_n, "successful": shards_n, "failed": 0 },
            "valid": false,
            "error": e.to_string(),
            "explanations": [{
                "index": pattern,
                "valid": false,
                "error": e.to_string()
            }]
        }))),
    }
}

pub async fn analyze_global(
    State(state): State<AppState>,
    body: Bytes,
) -> Result<Response, ApiError> {
    analyze_impl(state, None, body).await
}

pub async fn analyze_index(
    State(state): State<AppState>,
    Path(index): Path<String>,
    body: Bytes,
) -> Result<Response, ApiError> {
    analyze_impl(state, Some(index), body).await
}

async fn analyze_impl(
    state: AppState,
    index: Option<String>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let mut val: Value = serde_json::from_slice(&body)
        .map_err(|e| RsError::ParsingException(format!("invalid _analyze JSON: {e}")))?;

    let idx_analysis = if let Some(ref idx_name) = index {
        let h = state.engine.get_index(idx_name)?;
        let an_cfg = h.analysis.read().clone();
        if val.get("analyzer").is_none() {
            if let Some(f) = val.get("field").and_then(|v| v.as_str()) {
                if let Some(fa) = h
                    .mapping
                    .read()
                    .resolve_field(f)
                    .and_then(|fm| fm.search_analyzer.clone().or_else(|| fm.analyzer.clone()))
                {
                    if let Some(obj) = val.as_object_mut() {
                        obj.insert("analyzer".into(), json!(fa));
                    }
                }
            }
        }
        Some(an_cfg)
    } else {
        None
    };

    let tokens = AnalyzerRegistry::analyze_ad_hoc(&val, idx_analysis.as_ref())?;

    let out_tokens: Vec<Value> = tokens
        .into_iter()
        .map(|t| {
            json!({
                "token": t.text,
                "start_offset": t.start_offset,
                "end_offset": t.end_offset,
                "type": "<ALPHANUM>",
                "position": t.position
            })
        })
        .collect();
    Ok(es_ok(json!({ "tokens": out_tokens })))
}

// ---------- ES 7.x Legacy Typed Document Compatibility (`/{index}/{type}/{id}`) ----------

fn unknown_endpoint_404(uri: &str) -> Response {
    es_json(
        StatusCode::NOT_FOUND,
        json!({
            "error": format!("no handler found for uri [{uri}]"),
            "status": 404
        }),
    )
}

pub async fn legacy_post_doc(
    State(state): State<AppState>,
    Path((index, doc_type)): Path<(String, String)>,
    Query(params): Query<DocWriteParams>,
    body: Bytes,
) -> Result<Response, ApiError> {
    if index.starts_with('_') || doc_type.starts_with('_') {
        return Ok(unknown_endpoint_404(&format!("/{index}/{doc_type}")));
    }
    let id = Uuid::now_v7().to_string();
    index_doc_impl(state, index, id, params, WriteOpType::Index, body).await
}

pub async fn legacy_put_doc(
    State(state): State<AppState>,
    Path((index, doc_type, id)): Path<(String, String, String)>,
    Query(params): Query<DocWriteParams>,
    body: Bytes,
) -> Result<Response, ApiError> {
    if index.starts_with('_') || doc_type.starts_with('_') {
        return Ok(unknown_endpoint_404(&format!("/{index}/{doc_type}/{id}")));
    }
    let op = if params.op_type.as_deref() == Some("create") {
        WriteOpType::Create
    } else {
        WriteOpType::Index
    };
    index_doc_impl(state, index, id, params, op, body).await
}

pub async fn legacy_get_doc(
    State(state): State<AppState>,
    principal: Option<Extension<AuthenticatedPrincipal>>,
    Path((index, doc_type, id)): Path<(String, String, String)>,
    Query(params): Query<DocReadParams>,
) -> Result<Response, ApiError> {
    if index.starts_with('_') || doc_type.starts_with('_') {
        return Ok(unknown_endpoint_404(&format!("/{index}/{doc_type}/{id}")));
    }
    get_doc(State(state), principal, Path((index, id)), Query(params)).await
}

pub async fn legacy_head_doc(
    State(state): State<AppState>,
    principal: Option<Extension<AuthenticatedPrincipal>>,
    Path((index, doc_type, id)): Path<(String, String, String)>,
    Query(params): Query<DocReadParams>,
) -> StatusCode {
    if index.starts_with('_') || doc_type.starts_with('_') {
        return StatusCode::NOT_FOUND;
    }
    head_doc(State(state), principal, Path((index, id)), Query(params)).await
}

pub async fn legacy_delete_doc(
    State(state): State<AppState>,
    Path((index, doc_type, id)): Path<(String, String, String)>,
    Query(params): Query<DocWriteParams>,
) -> Result<Response, ApiError> {
    if index.starts_with('_') || doc_type.starts_with('_') {
        return Ok(unknown_endpoint_404(&format!("/{index}/{doc_type}/{id}")));
    }
    delete_doc(State(state), Path((index, id)), Query(params)).await
}

#[cfg(test)]
#[path = "handlers_tests.rs"]
mod handlers_tests;
