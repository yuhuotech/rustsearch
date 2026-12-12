use crate::state::{ApiError, AppState, es_json, es_ok, parse_refresh_param};
use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use rs_common::RsError;
use rs_query::{
    MatchOperator, QueryNode, SearchRequest, SortOrder, SortSpec, collect_matching_doc_ids,
    execute_search, execute_search_on_pit,
};
use rs_schema::{IndexMapping, ScriptSpec, parse_duration_ms};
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

async fn cluster_health_impl(
    state: AppState,
    pattern: Option<String>,
) -> Result<Response, ApiError> {
    let handles = state
        .engine
        .resolve_indices(pattern.as_deref().unwrap_or("_all"))?;
    let active_primary_shards: usize = handles.iter().map(|h| h.shards.len()).sum();
    let sm = state.coord.store.state_snapshot();
    let mut active_shards = 0usize;
    for h in &handles {
        if let Some(rmap) = sm.shard_routing.get(&h.name) {
            for a in rmap.values() {
                active_shards += 1 + a.replica_nodes.len();
            }
        } else {
            active_shards += h.shards.len();
        }
    }
    let node_count = state.coord.cluster_nodes().len();
    Ok(es_ok(json!({
        "cluster_name": state.engine.config.cluster_name,
        "status": "green",
        "timed_out": false,
        "number_of_nodes": node_count,
        "number_of_data_nodes": node_count,
        "active_primary_shards": active_primary_shards,
        "active_shards": active_shards,
        "relocating_shards": 0,
        "initializing_shards": 0,
        "unassigned_shards": 0,
        "delayed_unassigned_shards": 0,
        "number_of_pending_tasks": 0,
        "number_of_in_flight_fetch": 0,
        "task_max_waiting_in_queue_millis": 0,
        "active_shards_percent_as_number": 100.0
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
            let idx_s = s.get("index").unwrap_or(s);
            let mut st = IndexSettings {
                number_of_shards: state.engine.config.default_shards.max(1),
                number_of_replicas: 0,
                refresh_interval_ms: state.engine.config.refresh_interval_ms,
                default_pipeline: idx_s
                    .get("default_pipeline")
                    .and_then(|v| v.as_str())
                    .map(|x| x.to_string()),
                ilm_policy: idx_s
                    .get("lifecycle")
                    .and_then(|l| l.get("name"))
                    .and_then(|v| v.as_str())
                    .map(|x| x.to_string()),
            };
            if let Some(n) = parse_u32_flex(idx_s.get("number_of_shards")) {
                st.number_of_shards = n.max(1);
            }
            if let Some(r) = parse_u32_flex(idx_s.get("number_of_replicas")) {
                st.number_of_replicas = r;
            }
            settings = Some(st);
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
    let handles = state.engine.resolve_indices(&pattern)?;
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
    let handles = state.engine.resolve_indices(pattern)?;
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
    let handles = state.engine.resolve_indices(pattern)?;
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
    let h = state.engine.get_index(&index)?;
    if !body.is_empty() {
        let val: Value = serde_json::from_slice(&body)
            .map_err(|e| RsError::ParsingException(format!("invalid settings body: {e}")))?;
        let idx_s = val.get("index").unwrap_or(&val);
        if let Some(r) = parse_u32_flex(idx_s.get("number_of_replicas")) {
            h.settings.write().number_of_replicas = r;
        }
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

async fn get_aliases_impl(state: AppState, pattern: &str) -> Result<Response, ApiError> {
    let handles = state.engine.resolve_indices(pattern)?;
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
    let src = state.engine.apply_ingest_pipeline(
        &index,
        params.pipeline.as_deref(),
        body.to_vec(),
    )?;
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
    let engine = state.engine.clone();
    let routing = params.routing.clone();

    let (resolved_index, _sid, outcome) = if let Some(script_val) = val.get("script") {
        let script = ScriptSpec::from_es_json(script_val)?;
        let upsert = val.get("upsert").cloned();
        tokio::task::spawn_blocking(move || {
            engine.script_update_doc(
                &index,
                id,
                script,
                upsert,
                routing.as_deref(),
                params.if_seq_no,
                params.if_primary_term,
                refresh,
            )
        })
        .await
        .map_err(|e| RsError::Internal(format!("script update task error: {e}")))??
    } else {
        let doc_patch = val
            .get("doc")
            .cloned()
            .ok_or_else(|| RsError::ParsingException("update body missing 'doc' or 'script'".into()))?;
        let doc_as_upsert = val
            .get("doc_as_upsert")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        tokio::task::spawn_blocking(move || {
            engine.update_doc(
                &index,
                id,
                doc_patch,
                doc_as_upsert,
                routing.as_deref(),
                params.if_seq_no,
                params.if_primary_term,
                refresh,
            )
        })
        .await
        .map_err(|e| RsError::Internal(format!("update task error: {e}")))??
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
    Path((index, id)): Path<(String, String)>,
    Query(params): Query<DocReadParams>,
) -> Result<Response, ApiError> {
    let (resolved_index, doc_opt) = state
        .coord
        .distributed_get_doc(&index, &id, params.routing.as_deref())
        .await?;
    match doc_opt {
        Some(doc) => {
            let source: Value = serde_json::from_slice(&doc.source).unwrap_or(Value::Null);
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
    Path((index, id)): Path<(String, String)>,
    Query(params): Query<DocReadParams>,
) -> Result<Response, ApiError> {
    let (_, doc_opt) = state
        .coord
        .distributed_get_doc(&index, &id, params.routing.as_deref())
        .await?;
    match doc_opt {
        Some(doc) => {
            let source: Value = serde_json::from_slice(&doc.source).unwrap_or(Value::Null);
            Ok(es_ok(source))
        }
        None => Err(RsError::DocumentMissing { index, id }.into()),
    }
}

pub async fn head_doc(
    State(state): State<AppState>,
    Path((index, id)): Path<(String, String)>,
    Query(params): Query<DocReadParams>,
) -> StatusCode {
    match state
        .coord
        .distributed_get_doc(&index, &id, params.routing.as_deref())
        .await
    {
        Ok((_, Some(_))) => StatusCode::OK,
        _ => StatusCode::NOT_FOUND,
    }
}

pub async fn delete_doc(
    State(state): State<AppState>,
    Path((index, id)): Path<(String, String)>,
    Query(params): Query<DocWriteParams>,
) -> Result<Response, ApiError> {
    let refresh = parse_refresh_param(params.refresh.as_deref());
    let (resolved_index, _sid, outcome) = state.engine.delete_doc(
        &index,
        id,
        params.routing.as_deref(),
        params.if_seq_no,
        params.if_primary_term,
        refresh,
    )?;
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

pub async fn mget_root(State(state): State<AppState>, body: Bytes) -> Result<Response, ApiError> {
    mget_impl(state, None, body).await
}

pub async fn mget_index(
    State(state): State<AppState>,
    Path(index): Path<String>,
    body: Bytes,
) -> Result<Response, ApiError> {
    mget_impl(state, Some(index), body).await
}

async fn mget_impl(
    state: AppState,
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
        match state.engine.get_doc(&idx, &id, routing.as_deref()) {
            Ok((resolved, Some(doc))) => {
                let src: Value = serde_json::from_slice(&doc.source).unwrap_or(Value::Null);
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
            _ => {
                docs_out.push(json!({
                    "_index": idx,
                    "_id": id,
                    "found": false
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
}

pub async fn search_root(
    State(state): State<AppState>,
    Query(params): Query<SearchUrlParams>,
    body: Bytes,
) -> Result<Response, ApiError> {
    search_impl(state, "_all".to_string(), params, body).await
}

pub async fn search_index(
    State(state): State<AppState>,
    Path(pattern): Path<String>,
    Query(params): Query<SearchUrlParams>,
    body: Bytes,
) -> Result<Response, ApiError> {
    search_impl(state, pattern, params, body).await
}

async fn search_impl(
    state: AppState,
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
                });
            }
        }
    }
    let user_requested_profile = req.profile || params.profile.unwrap_or(false);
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

    let start = Instant::now();
    let mut resp = if let Some(pit_id) = req.pit_id.clone() {
        let pit = state.coord.sessions.get_pit(&pit_id)?;
        let breaker = state.coord.breaker.clone();
        tokio::task::spawn_blocking(move || execute_search_on_pit(&pit, &req, Some(&breaker)))
            .await
            .map_err(|e| RsError::Internal(format!("pit search join error: {e}")))??
    } else {
        state.coord.distributed_search(&pattern, req).await?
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
        let scroll_id = state.coord.sessions.create_scroll(
            resp.total_hits,
            resp.total_shards,
            batch_sz,
            all_json_hits,
            first_len,
            ttl_ms,
        );
        resp.hits.truncate(first_len);
        resp.scroll_id = Some(scroll_id);
    }

    Ok(es_ok(resp.to_es_json()))
}

pub async fn msearch_root(State(state): State<AppState>, body: Bytes) -> Result<Response, ApiError> {
    msearch_impl(state, None, body).await
}

pub async fn msearch_index(
    State(state): State<AppState>,
    Path(index): Path<String>,
    body: Bytes,
) -> Result<Response, ApiError> {
    msearch_impl(state, Some(index), body).await
}

async fn msearch_impl(
    state: AppState,
    default_index: Option<String>,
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
        let body_line = lines.next().unwrap_or("{}");
        let hdr_val: Value = serde_json::from_str(hdr_trim).unwrap_or(json!({}));
        let target = hdr_val
            .get("index")
            .and_then(|v| v.as_str())
            .or(default_index.as_deref())
            .unwrap_or("_all")
            .to_string();

        match serde_json::from_str::<Value>(body_line)
            .map_err(RsError::from)
            .and_then(|bv| {
                let req = SearchRequest::from_es_json(&bv)?;
                let indices = state.engine.resolve_indices(&target)?;
                execute_search(&indices, &req)
            }) {
            Ok(resp) => {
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

    Ok(es_ok(json!({
        "took": start.elapsed().as_millis() as u64,
        "responses": responses
    })))
}

pub async fn count_root(State(state): State<AppState>, body: Bytes) -> Result<Response, ApiError> {
    count_impl(state, "_all".into(), body).await
}

pub async fn count_index(
    State(state): State<AppState>,
    Path(pattern): Path<String>,
    body: Bytes,
) -> Result<Response, ApiError> {
    count_impl(state, pattern, body).await
}

async fn count_impl(
    state: AppState,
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
    let (count, shards) = state
        .coord
        .distributed_count(&pattern, req.query, req.now_ms)
        .await?;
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
    Path(pattern): Path<String>,
    Query(params): Query<DocWriteParams>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let start = Instant::now();
    let req = if body.is_empty() {
        SearchRequest::default()
    } else {
        let val: Value = serde_json::from_slice(&body)
            .map_err(|e| RsError::ParsingException(format!("invalid _delete_by_query JSON: {e}")))?;
        SearchRequest::from_es_json(&val)?
    };
    let refresh = parse_refresh_param(params.refresh.as_deref());
    let indices = state.engine.resolve_indices(&pattern)?;
    let matched = collect_matching_doc_ids(&indices, &req.query, req.now_ms);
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
    let results = state.engine.bulk(actions, refresh)?;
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
