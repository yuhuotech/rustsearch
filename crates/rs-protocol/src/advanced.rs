use crate::handlers::{
    collect_authorized_matching_ids, execute_authorized_search_with_dls_fls,
    parse_index_settings_json,
};
use crate::state::{ApiError, AppState, es_json, es_ok, parse_refresh_param};
use axum::body::Bytes;
use axum::extract::{Extension, Path, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::Response;
use rs_cluster::{IlmPhaseSpec, SnapshotRepoSpec};
use rs_common::RsError;
use rs_query::SearchRequest;
use rs_schema::{IndexMapping, IngestPipeline, PipelineOutcome, ScriptSpec, parse_duration_ms};
use rs_security::{ActionPrivilege, AuthenticatedPrincipal, IndexPrivilegeRule, RoleMappingSpec, RoleSpec};
use rs_storage::{
    BulkAction, ComponentTemplate, IndexTemplate, ShardWriteRequest, WriteOpType,
};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;
use std::time::Instant;

// ==================== Point in Time (PIT) ====================

#[derive(Debug, Deserialize, Default)]
pub struct KeepAliveParams {
    pub keep_alive: Option<String>,
}

pub async fn create_pit(
    State(state): State<AppState>,
    principal: Option<Extension<AuthenticatedPrincipal>>,
    Path(pattern): Path<String>,
    Query(params): Query<KeepAliveParams>,
) -> Result<Response, ApiError> {
    let keep_ms = params
        .keep_alive
        .as_deref()
        .and_then(parse_duration_ms)
        .unwrap_or(60_000) as u64;
    let indices = state.resolve_authorized_read_pattern(principal.as_ref().map(|p| &p.0), &pattern)?;
    let pit_id = state.coord.sessions.create_pit_with_owner(
        &indices,
        keep_ms,
        principal.map(|p| p.0.username),
    );
    Ok(es_ok(json!({ "id": pit_id })))
}

pub async fn delete_pit(
    State(state): State<AppState>,
    principal: Option<Extension<AuthenticatedPrincipal>>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let val: Value = serde_json::from_slice(&body)
        .map_err(|e| RsError::ParsingException(format!("invalid delete pit JSON: {e}")))?;
    let id = val
        .get("id")
        .and_then(|v| v.as_str())
        .ok_or_else(|| RsError::ParsingException("delete _pit requires 'id'".into()))?;
    if let Ok(pit) = state.coord.sessions.get_pit(id) {
        state
            .security
            .authorize_owner(principal.as_ref().map(|p| &p.0), pit.owner.as_deref())?;
    }
    let existed = state.coord.sessions.delete_pit(id);
    Ok(es_ok(json!({ "succeeded": existed, "num_freed": if existed { 1 } else { 0 } })))
}

// ==================== Scroll API ====================

pub async fn scroll_next(
    State(state): State<AppState>,
    principal: Option<Extension<AuthenticatedPrincipal>>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let val: Value = serde_json::from_slice(&body)
        .map_err(|e| RsError::ParsingException(format!("invalid scroll JSON: {e}")))?;
    let scroll_id = val
        .get("scroll_id")
        .and_then(|v| v.as_str())
        .ok_or_else(|| RsError::ParsingException("scroll request missing 'scroll_id'".into()))?;
    if let Some(owner) = state.coord.sessions.scroll_owner(scroll_id) {
        state
            .security
            .authorize_owner(principal.as_ref().map(|p| &p.0), owner.as_deref())?;
    }
    let keep_ms = val
        .get("scroll")
        .and_then(|v| v.as_str())
        .and_then(parse_duration_ms)
        .unwrap_or(60_000) as u64;

    let (sid, total_hits, total_shards, hits) = state.coord.sessions.next_scroll(scroll_id, keep_ms)?;
    Ok(es_ok(json!({
        "_scroll_id": sid,
        "took": 1,
        "timed_out": false,
        "_shards": { "total": total_shards, "successful": total_shards, "skipped": 0, "failed": 0 },
        "hits": {
            "total": { "value": total_hits, "relation": "eq" },
            "max_score": Value::Null,
            "hits": hits
        }
    })))
}

pub async fn scroll_clear_body(
    State(state): State<AppState>,
    principal: Option<Extension<AuthenticatedPrincipal>>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let mut freed = 0usize;
    if !body.is_empty() {
        let val: Value = serde_json::from_slice(&body)
            .map_err(|e| RsError::ParsingException(format!("invalid clear scroll JSON: {e}")))?;
        let mut ids: Vec<&str> = Vec::new();
        if let Some(id) = val.get("scroll_id").and_then(|v| v.as_str()) {
            ids.push(id);
        } else if let Some(arr) = val.get("scroll_id").and_then(|v| v.as_array()) {
            for item in arr {
                if let Some(id) = item.as_str() {
                    ids.push(id);
                }
            }
        }
        for id in ids {
            if let Some(owner) = state.coord.sessions.scroll_owner(id) {
                state
                    .security
                    .authorize_owner(principal.as_ref().map(|p| &p.0), owner.as_deref())?;
            }
            if state.coord.sessions.delete_scroll(id) {
                freed += 1;
            }
        }
    }
    Ok(es_ok(json!({ "succeeded": true, "num_freed": freed })))
}

pub async fn scroll_clear_path(
    State(state): State<AppState>,
    principal: Option<Extension<AuthenticatedPrincipal>>,
    Path(scroll_id): Path<String>,
) -> Result<Response, ApiError> {
    if let Some(owner) = state.coord.sessions.scroll_owner(&scroll_id) {
        state
            .security
            .authorize_owner(principal.as_ref().map(|p| &p.0), owner.as_deref())?;
    }
    let freed = if state.coord.sessions.delete_scroll(&scroll_id) { 1 } else { 0 };
    Ok(es_ok(json!({ "succeeded": true, "num_freed": freed })))
}

// ==================== Index Templates ====================

pub async fn put_index_template(
    State(state): State<AppState>,
    Path(name): Path<String>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let val: Value = serde_json::from_slice(&body)
        .map_err(|e| RsError::ParsingException(format!("invalid template JSON: {e}")))?;
    let patterns: Vec<String> = val
        .get("index_patterns")
        .and_then(|v| v.as_array())
        .ok_or_else(|| RsError::ParsingException("template missing 'index_patterns'".into()))?
        .iter()
        .filter_map(|v| v.as_str().map(|s| s.to_string()))
        .collect();
    let priority = val
        .get("priority")
        .or_else(|| val.get("order"))
        .and_then(|v| v.as_i64())
        .unwrap_or(0) as i32;
    let composed_of: Vec<String> = val
        .get("composed_of")
        .and_then(|v| v.as_array())
        .map(|a| a.iter().filter_map(|x| x.as_str().map(|s| s.to_string())).collect())
        .unwrap_or_default();
    let data_stream = val.get("data_stream").is_some();
    let tpl_section = val.get("template").unwrap_or(&val);

    let settings = tpl_section
        .get("settings")
        .map(|s| parse_index_settings_json(s, &state));
    let mappings = match tpl_section.get("mappings") {
        Some(m) => Some(IndexMapping::from_es_json(m.clone())?),
        None => None,
    };

    state.engine.put_index_template(IndexTemplate {
        name,
        index_patterns: patterns,
        priority,
        composed_of,
        data_stream,
        settings,
        mappings,
    })?;
    Ok(es_ok(json!({ "acknowledged": true })))
}

pub async fn get_index_templates_all(State(state): State<AppState>) -> Response {
    let list: Vec<Value> = state
        .engine
        .list_index_templates()
        .into_iter()
        .map(template_to_json)
        .collect();
    es_ok(json!({ "index_templates": list }))
}

pub async fn get_index_template(
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> Result<Response, ApiError> {
    let tpl = state.engine.get_index_template(&name).ok_or_else(|| {
        RsError::IndexNotFound(format!("index template [{name}] not found"))
    })?;
    Ok(es_ok(json!({ "index_templates": [template_to_json(tpl)] })))
}

pub async fn delete_index_template(
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> Result<Response, ApiError> {
    if !state.engine.delete_index_template(&name)? {
        return Err(RsError::IndexNotFound(format!("index template [{name}] not found")).into());
    }
    Ok(es_ok(json!({ "acknowledged": true })))
}

fn template_to_json(t: IndexTemplate) -> Value {
    let mut inner = Map::new();
    inner.insert("index_patterns".into(), json!(t.index_patterns));
    inner.insert("priority".into(), json!(t.priority));
    if !t.composed_of.is_empty() {
        inner.insert("composed_of".into(), json!(t.composed_of));
    }
    if t.data_stream {
        inner.insert("data_stream".into(), json!({}));
    }
    inner.insert(
        "template".into(),
        json!({
            "settings": t.settings,
            "mappings": t.mappings.map(|m| m.to_es_json())
        }),
    );
    json!({
        "name": t.name,
        "index_template": Value::Object(inner)
    })
}

// ==================== Component Templates & Legacy /_template ====================

pub async fn put_component_template(
    State(state): State<AppState>,
    Path(name): Path<String>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let val: Value = serde_json::from_slice(&body)
        .map_err(|e| RsError::ParsingException(format!("invalid component template JSON: {e}")))?;
    let tpl_section = val.get("template").unwrap_or(&val);
    let settings = tpl_section
        .get("settings")
        .map(|s| parse_index_settings_json(s, &state));
    let mappings = match tpl_section.get("mappings") {
        Some(m) => Some(IndexMapping::from_es_json(m.clone())?),
        None => None,
    };
    state.engine.put_component_template(ComponentTemplate {
        name,
        settings,
        mappings,
    })?;
    Ok(es_ok(json!({ "acknowledged": true })))
}

pub async fn get_component_templates_all(State(state): State<AppState>) -> Response {
    let list: Vec<Value> = state
        .engine
        .list_component_templates()
        .into_iter()
        .map(|ct| {
            json!({
                "name": ct.name,
                "component_template": {
                    "template": {
                        "settings": ct.settings,
                        "mappings": ct.mappings.map(|m| m.to_es_json())
                    }
                }
            })
        })
        .collect();
    es_ok(json!({ "component_templates": list }))
}

pub async fn get_component_template(
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> Result<Response, ApiError> {
    let ct = state.engine.get_component_template(&name).ok_or_else(|| {
        RsError::IndexNotFound(format!("component template [{name}] not found"))
    })?;
    Ok(es_ok(json!({
        "component_templates": [{
            "name": ct.name,
            "component_template": {
                "template": {
                    "settings": ct.settings,
                    "mappings": ct.mappings.map(|m| m.to_es_json())
                }
            }
        }]
    })))
}

pub async fn delete_component_template(
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> Result<Response, ApiError> {
    if !state.engine.delete_component_template(&name)? {
        return Err(RsError::IndexNotFound(format!("component template [{name}] not found")).into());
    }
    Ok(es_ok(json!({ "acknowledged": true })))
}

pub async fn get_legacy_templates_all(State(state): State<AppState>) -> Response {
    let mut map = Map::new();
    for t in state.engine.list_index_templates() {
        map.insert(
            t.name.clone(),
            json!({
                "order": t.priority,
                "index_patterns": t.index_patterns,
                "settings": t.settings,
                "mappings": t.mappings.map(|m| m.to_es_json())
            }),
        );
    }
    es_ok(Value::Object(map))
}

pub async fn get_legacy_template(
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> Result<Response, ApiError> {
    let t = state
        .engine
        .get_index_template(&name)
        .ok_or_else(|| RsError::IndexNotFound(format!("template [{name}] not found")))?;
    let mut map = Map::new();
    map.insert(
        t.name,
        json!({
            "order": t.priority,
            "index_patterns": t.index_patterns,
            "settings": t.settings,
            "mappings": t.mappings.map(|m| m.to_es_json())
        }),
    );
    Ok(es_ok(Value::Object(map)))
}

// ==================== Data Streams (`/_data_stream/*`) ====================

pub async fn put_data_stream(
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> Result<Response, ApiError> {
    state.engine.create_data_stream(&name)?;
    Ok(es_ok(json!({ "acknowledged": true })))
}

pub async fn get_data_streams_all(State(state): State<AppState>) -> Response {
    let list: Vec<Value> = state
        .engine
        .get_data_streams(None)
        .into_iter()
        .map(data_stream_to_json)
        .collect();
    es_ok(json!({ "data_streams": list }))
}

pub async fn get_data_stream(
    State(state): State<AppState>,
    Path(pattern): Path<String>,
) -> Result<Response, ApiError> {
    let found = state.engine.get_data_streams(Some(&pattern));
    if found.is_empty() && !pattern.contains('*') {
        return Err(RsError::IndexNotFound(format!("data stream [{pattern}] not found")).into());
    }
    let list: Vec<Value> = found.into_iter().map(data_stream_to_json).collect();
    Ok(es_ok(json!({ "data_streams": list })))
}

pub async fn delete_data_stream(
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> Result<Response, ApiError> {
    if !state.engine.delete_data_stream(&name)? {
        return Err(RsError::IndexNotFound(format!("data stream [{name}] not found")).into());
    }
    Ok(es_ok(json!({ "acknowledged": true })))
}

pub async fn rollover_data_stream(
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> Result<Response, ApiError> {
    let (old_idx, new_idx) = state.engine.rollover_data_stream(&name)?;
    Ok(es_ok(json!({
        "acknowledged": true,
        "shards_acknowledged": true,
        "old_index": old_idx,
        "new_index": new_idx,
        "rolled_over": true,
        "dry_run": false,
        "conditions": {}
    })))
}

fn data_stream_to_json(ds: rs_storage::DataStreamMeta) -> Value {
    let indices: Vec<Value> = ds
        .indices
        .iter()
        .map(|name| json!({ "index_name": name }))
        .collect();
    json!({
        "name": ds.name,
        "timestamp_field": { "name": ds.timestamp_field },
        "indices": indices,
        "generation": ds.generation,
        "status": "GREEN",
        "hidden": false
    })
}

// ==================== Stored Scripts (`/_scripts/{id}`) ====================

pub async fn put_script(
    State(state): State<AppState>,
    Path(id): Path<String>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let val: Value = serde_json::from_slice(&body)
        .map_err(|e| RsError::ParsingException(format!("invalid script JSON: {e}")))?;
    let sc_obj = val.get("script").unwrap_or(&val);
    let source = sc_obj
        .get("source")
        .and_then(|v| v.as_str())
        .ok_or_else(|| RsError::ParsingException("stored script missing 'script.source'".into()))?
        .to_string();
    let lang = sc_obj
        .get("lang")
        .and_then(|v| v.as_str())
        .unwrap_or("painless")
        .to_string();
    let spec = ScriptSpec {
        source,
        id: Some(id.clone()),
        lang: Some(lang),
        params: Map::new(),
    };
    state.engine.put_script(id, spec)?;
    Ok(es_ok(json!({ "acknowledged": true })))
}

pub async fn get_script(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    match state.engine.get_script(&id) {
        Some(spec) => Ok(es_ok(json!({
            "_id": id,
            "found": true,
            "script": {
                "lang": spec.lang.unwrap_or_else(|| "painless".into()),
                "source": spec.source
            }
        }))),
        None => Ok(es_json(
            StatusCode::NOT_FOUND,
            json!({ "_id": id, "found": false }),
        )),
    }
}

pub async fn delete_script(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    if !state.engine.delete_script(&id)? {
        return Err(RsError::IndexNotFound(format!("stored script [{id}] not found")).into());
    }
    Ok(es_ok(json!({ "acknowledged": true })))
}

// ==================== Ingest Pipelines ====================

pub async fn put_pipeline(
    State(state): State<AppState>,
    Path(id): Path<String>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let pipe: IngestPipeline = serde_json::from_slice(&body)
        .map_err(|e| RsError::ParsingException(format!("invalid pipeline JSON: {e}")))?;
    state.engine.put_pipeline(id, pipe)?;
    Ok(es_ok(json!({ "acknowledged": true })))
}

pub async fn get_pipelines_all(State(state): State<AppState>) -> Response {
    es_ok(json!(state.engine.list_pipelines()))
}

pub async fn get_pipeline(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    let pipe = state
        .engine
        .get_pipeline(&id)
        .ok_or_else(|| RsError::IndexNotFound(format!("pipeline [{id}] not found")))?;
    let mut m = Map::new();
    m.insert(id, json!(pipe));
    Ok(es_ok(Value::Object(m)))
}

pub async fn delete_pipeline(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    if !state.engine.delete_pipeline(&id)? {
        return Err(RsError::IndexNotFound(format!("pipeline [{id}] not found")).into());
    }
    Ok(es_ok(json!({ "acknowledged": true })))
}

pub async fn simulate_pipeline(
    State(state): State<AppState>,
    Path(id): Path<String>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let pipe = state
        .engine
        .get_pipeline(&id)
        .ok_or_else(|| RsError::IndexNotFound(format!("pipeline [{id}] not found")))?;
    let val: Value = serde_json::from_slice(&body)
        .map_err(|e| RsError::ParsingException(format!("invalid simulate body: {e}")))?;
    let docs = val
        .get("docs")
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default();
    let mut results = Vec::with_capacity(docs.len());
    for d in docs {
        let mut src = d.get("_source").cloned().unwrap_or(d);
        let outcome = pipe.apply_with_resolver(&mut src, &|nested_id| {
            state.engine.get_pipeline(nested_id)
        })?;
        match outcome {
            PipelineOutcome::Keep => results.push(json!({ "doc": { "_source": src } })),
            PipelineOutcome::Dropped => results.push(json!({ "doc": Value::Null })),
        }
    }
    Ok(es_ok(json!({ "docs": results })))
}

// ==================== Update By Query & Reindex ====================

#[derive(Debug, Deserialize, Default)]
pub struct RefreshParam {
    pub refresh: Option<String>,
    pub wait_for_completion: Option<bool>,
}

pub async fn update_by_query(
    State(state): State<AppState>,
    principal: Option<Extension<AuthenticatedPrincipal>>,
    Path(pattern): Path<String>,
    Query(params): Query<RefreshParam>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let owner = principal.as_ref().map(|p| p.0.username.clone());
    state.ensure_index_action(
        principal.as_ref().map(|p| &p.0),
        &pattern,
        ActionPrivilege::Write,
    )?;
    let start = Instant::now();
    let val: Value = if body.is_empty() {
        json!({})
    } else {
        serde_json::from_slice(&body)
            .map_err(|e| RsError::ParsingException(format!("invalid _update_by_query JSON: {e}")))?
    };
    let req = SearchRequest::from_es_json(&val)?;
    let script = match val.get("script") {
        Some(s) => Some(state.engine.resolve_script(ScriptSpec::from_es_json(s)?)?),
        None => None,
    };
    let principal_owned = principal.map(|p| p.0);
    let refresh = parse_refresh_param(params.refresh.as_deref());
    if params.wait_for_completion == Some(false) {
        let tid = state.coord.tasks.start_task_with_owner(
            "indices:data/write/update/byquery",
            &format!("update-by-query [{pattern}]"),
            true,
            owner,
        );
        let st = state.clone();
        let tid_bg = tid.clone();
        let pat_bg = pattern.clone();
        tokio::spawn(async move {
            let res: Result<Value, RsError> = async {
                let matched = collect_authorized_matching_ids(
                    &st,
                    principal_owned.as_ref(),
                    &pat_bg,
                    &req.query,
                    req.now_ms,
                )?;
                let total = matched.len();
                let mut updated = 0usize;
                for (idx, id) in matched {
                    if st.coord.tasks.is_cancelled(&tid_bg) {
                        return Err(RsError::Internal("task cancelled".into()));
                    }
                    if let Some(ref sc) = script {
                        st.coord
                            .distributed_script_update_doc(
                                &idx,
                                id,
                                sc.clone(),
                                None,
                                None,
                                None,
                                None,
                                false,
                            )
                            .await?;
                        updated += 1;
                    } else if let (_, Some(doc)) =
                        st.coord.distributed_get_doc(&idx, &id, None).await?
                    {
                        st.coord
                            .distributed_put_doc(
                                &idx,
                                id,
                                doc.source,
                                None,
                                WriteOpType::Index,
                                None,
                                None,
                                false,
                            )
                            .await?;
                        updated += 1;
                    }
                }
                if refresh {
                    let _ = st.coord.distributed_refresh(Some(&pat_bg)).await;
                }
                Ok(json!({
                    "took": start.elapsed().as_millis() as u64,
                    "timed_out": false,
                    "total": total,
                    "updated": updated,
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
    let mut updated = 0usize;

    for (idx, id) in matched {
        if let Some(ref sc) = script {
            state
                .coord
                .distributed_script_update_doc(
                    &idx,
                    id,
                    sc.clone(),
                    None,
                    None,
                    None,
                    None,
                    false,
                )
                .await?;
            updated += 1;
        } else if let (_, Some(doc)) = state.coord.distributed_get_doc(&idx, &id, None).await? {
            state
                .coord
                .distributed_put_doc(
                    &idx,
                    id,
                    doc.source,
                    None,
                    WriteOpType::Index,
                    None,
                    None,
                    false,
                )
                .await?;
            updated += 1;
        }
    }
    if refresh {
        let _ = state.coord.distributed_refresh(Some(&pattern)).await;
    }

    Ok(es_ok(json!({
        "took": start.elapsed().as_millis() as u64,
        "timed_out": false,
        "total": total,
        "updated": updated,
        "batches": 1,
        "version_conflicts": 0,
        "noops": 0,
        "failures": []
    })))
}

pub async fn reindex(
    State(state): State<AppState>,
    principal: Option<Extension<AuthenticatedPrincipal>>,
    Query(params): Query<RefreshParam>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let start = Instant::now();
    let val: Value = serde_json::from_slice(&body)
        .map_err(|e| RsError::ParsingException(format!("invalid _reindex JSON: {e}")))?;
    let src_index = val
        .get("source")
        .and_then(|s| s.get("index"))
        .and_then(parse_index_list_value)
        .ok_or_else(|| RsError::ParsingException("_reindex missing 'source.index'".into()))?;
    let dest_index = val
        .get("dest")
        .and_then(|d| d.get("index"))
        .and_then(|v| v.as_str())
        .ok_or_else(|| RsError::ParsingException("_reindex missing 'dest.index'".into()))?;
    state.ensure_index_action(
        principal.as_ref().map(|p| &p.0),
        &src_index,
        ActionPrivilege::Read,
    )?;
    state.ensure_index_action(
        principal.as_ref().map(|p| &p.0),
        dest_index,
        ActionPrivilege::Write,
    )?;
    let owner = principal.as_ref().map(|p| p.0.username.clone());
    let principal_owned = principal.map(|p| p.0);
    let dest_pipeline = val
        .get("dest")
        .and_then(|d| d.get("pipeline"))
        .and_then(|v| v.as_str());
    let script = match val.get("script") {
        Some(s) => Some(state.engine.resolve_script(ScriptSpec::from_es_json(s)?)?),
        None => None,
    };

    let mut search_req = SearchRequest::default();
    search_req.size = val
        .get("max_docs")
        .and_then(|v| v.as_u64())
        .unwrap_or(1_000_000) as usize;
    if let Some(q) = val.get("source").and_then(|s| s.get("query")) {
        search_req.query = rs_query::dsl::parse_query(q)?;
    }

    if params.wait_for_completion == Some(false) {
        let tid = state.coord.tasks.start_task_with_owner(
            "indices:data/write/reindex",
            &format!("reindex from [{src_index}] to [{dest_index}]"),
            true,
            owner,
        );
        let st = state.clone();
        let tid_bg = tid.clone();
        let src_s = src_index.clone();
        let dest_s = dest_index.to_string();
        let pipe_s = dest_pipeline.map(|s| s.to_string());
        let refresh = parse_refresh_param(params.refresh.as_deref());
        tokio::spawn(async move {
            let res: Result<Value, RsError> = async {
                let resp = execute_authorized_search_with_dls_fls(
                    &st,
                    principal_owned.as_ref(),
                    &src_s,
                    search_req,
                )
                .await?;
                let mut actions = Vec::with_capacity(resp.hits.len());
                for hit in resp.hits {
                    if st.coord.tasks.is_cancelled(&tid_bg) {
                        return Err(RsError::Internal("task cancelled".into()));
                    }
                    let Some(mut src_val) = hit.source else {
                        continue;
                    };
                    if let Some(ref sc) = script {
                        rs_schema::execute_doc_script(&mut src_val, sc)?;
                    }
                    let raw = serde_json::to_vec(&src_val)?;
                    let Some(final_raw) =
                        st.engine.apply_ingest_pipeline(&dest_s, pipe_s.as_deref(), raw)?
                    else {
                        continue;
                    };
                    actions.push(BulkAction {
                        index: dest_s.clone(),
                        id: hit.id.clone(),
                        routing: None,
                        request: ShardWriteRequest::Put {
                            id: hit.id,
                            source: final_raw,
                            op_type: WriteOpType::Index,
                            if_seq_no: None,
                            if_primary_term: None,
                        },
                    });
                }
                let total = actions.len();
                let action_ids: Vec<String> = actions.iter().map(|a| a.id.clone()).collect();
                let results = st.coord.distributed_bulk(actions, refresh).await?;
                Ok(build_reindex_response(start, total, &action_ids, &results))
            }
            .await;
            match res {
                Ok(v) => st.coord.tasks.complete_task(&tid_bg, v),
                Err(e) => st.coord.tasks.fail_task(&tid_bg, e.to_string()),
            }
        });
        return Ok(es_ok(json!({ "task": tid })));
    }

    let resp = execute_authorized_search_with_dls_fls(
        &state,
        principal_owned.as_ref(),
        &src_index,
        search_req,
    )
    .await?;
    let mut actions = Vec::with_capacity(resp.hits.len());
    for hit in resp.hits {
        let Some(mut src_val) = hit.source else {
            continue;
        };
        if let Some(ref sc) = script {
            rs_schema::execute_doc_script(&mut src_val, sc)?;
        }
        let raw = serde_json::to_vec(&src_val)?;
        let Some(final_raw) = state
            .engine
            .apply_ingest_pipeline(dest_index, dest_pipeline, raw)?
        else {
            continue;
        };
        actions.push(BulkAction {
            index: dest_index.to_string(),
            id: hit.id.clone(),
            routing: None,
            request: ShardWriteRequest::Put {
                id: hit.id,
                source: final_raw,
                op_type: WriteOpType::Index,
                if_seq_no: None,
                if_primary_term: None,
            },
        });
    }

    let total = actions.len();
    let action_ids: Vec<String> = actions.iter().map(|a| a.id.clone()).collect();
    let refresh = parse_refresh_param(params.refresh.as_deref());
    let results = state.coord.distributed_bulk(actions, refresh).await?;

    Ok(es_ok(build_reindex_response(start, total, &action_ids, &results)))
}

fn parse_index_list_value(v: &Value) -> Option<String> {
    match v {
        Value::String(s) if !s.trim().is_empty() => Some(s.clone()),
        Value::Array(arr) => {
            let mut parts = Vec::with_capacity(arr.len());
            for item in arr {
                let s = item.as_str()?.trim();
                if !s.is_empty() {
                    parts.push(s);
                }
            }
            if parts.is_empty() {
                None
            } else {
                Some(parts.join(","))
            }
        }
        _ => None,
    }
}

fn build_reindex_response(
    start: Instant,
    total: usize,
    action_ids: &[String],
    results: &[rs_storage::BulkItemResult],
) -> Value {
    let mut created = 0usize;
    let mut updated = 0usize;
    let mut failures = Vec::new();
    for (idx_pos, r) in results.iter().enumerate() {
        match &r.outcome {
            Ok(out) if out.result == "updated" => updated += 1,
            Ok(_) => created += 1,
            Err(err) => {
                let doc_id = action_ids.get(idx_pos).map(String::as_str).unwrap_or("");
                failures.push(json!({
                    "index": r.index,
                    "id": doc_id,
                    "status": err.status_code(),
                    "cause": {
                        "type": err.es_error_type(),
                        "reason": err.to_string(),
                    }
                }));
            }
        }
    }
    json!({
        "took": start.elapsed().as_millis() as u64,
        "timed_out": false,
        "total": total,
        "created": created,
        "updated": updated,
        "deleted": 0,
        "batches": 1,
        "failures": failures
    })
}

// ==================== ILM Policies & Rollover ====================

pub async fn put_ilm_policy(
    State(state): State<AppState>,
    Path(name): Path<String>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let val: Value = serde_json::from_slice(&body)
        .map_err(|e| RsError::ParsingException(format!("invalid ILM policy JSON: {e}")))?;
    let phases_val = val
        .get("policy")
        .and_then(|p| p.get("phases"))
        .or_else(|| val.get("phases"))
        .ok_or_else(|| RsError::ParsingException("ILM policy missing 'phases'".into()))?;
    let phases: BTreeMap<String, IlmPhaseSpec> = serde_json::from_value(phases_val.clone())
        .map_err(|e| RsError::ParsingException(format!("invalid ILM phases: {e}")))?;
    state.coord.ilm.put_policy(name, phases)?;
    Ok(es_ok(json!({ "acknowledged": true })))
}

pub async fn get_ilm_policies_all(State(state): State<AppState>) -> Response {
    let mut map = Map::new();
    for (name, p) in state.coord.ilm.list_policies() {
        map.insert(name, json!({ "policy": { "phases": p.phases } }));
    }
    es_ok(Value::Object(map))
}

pub async fn get_ilm_policy(
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> Result<Response, ApiError> {
    let p = state
        .coord
        .ilm
        .get_policy(&name)
        .ok_or_else(|| RsError::IndexNotFound(format!("ILM policy [{name}] not found")))?;
    let mut map = Map::new();
    map.insert(name, json!({ "policy": { "phases": p.phases } }));
    Ok(es_ok(Value::Object(map)))
}

pub async fn delete_ilm_policy(
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> Result<Response, ApiError> {
    if !state.coord.ilm.delete_policy(&name)? {
        return Err(RsError::IndexNotFound(format!("ILM policy [{name}] not found")).into());
    }
    Ok(es_ok(json!({ "acknowledged": true })))
}

pub async fn ilm_status(State(state): State<AppState>) -> Response {
    es_ok(json!({
        "operation_mode": state.coord.ilm.operation_mode(),
        "indices": state.coord.ilm.index_states()
    }))
}

pub async fn ilm_start(State(state): State<AppState>) -> Result<Response, ApiError> {
    state.coord.ilm.start()?;
    Ok(es_ok(json!({ "acknowledged": true })))
}

pub async fn ilm_stop(State(state): State<AppState>) -> Result<Response, ApiError> {
    state.coord.ilm.stop()?;
    Ok(es_ok(json!({ "acknowledged": true })))
}

pub async fn ilm_explain_all(State(state): State<AppState>) -> Response {
    es_ok(state.coord.ilm.explain(&state.engine, "_all"))
}

pub async fn ilm_explain_index(
    State(state): State<AppState>,
    Path(pattern): Path<String>,
) -> Response {
    es_ok(state.coord.ilm.explain(&state.engine, &pattern))
}

pub async fn ilm_move(
    State(state): State<AppState>,
    Path(index): Path<String>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let val: Value = serde_json::from_slice(&body)
        .map_err(|e| RsError::ParsingException(format!("invalid ILM move JSON: {e}")))?;
    let next_phase = val
        .get("next_step")
        .and_then(|s| s.get("phase"))
        .or_else(|| val.get("phase"))
        .and_then(|v| v.as_str())
        .ok_or_else(|| RsError::ParsingException("ILM move missing 'next_step.phase'".into()))?;
    state
        .coord
        .ilm
        .move_to_step(&state.engine, state.coord.cold_store.as_ref(), &index, next_phase)
        .await?;
    Ok(es_ok(json!({ "acknowledged": true })))
}

pub async fn ilm_retry(
    State(state): State<AppState>,
    Path(index): Path<String>,
) -> Result<Response, ApiError> {
    state.coord.ilm.retry(&index)?;
    Ok(es_ok(json!({ "acknowledged": true })))
}

pub async fn rollover_alias(
    State(state): State<AppState>,
    Path(alias): Path<String>,
    body: Bytes,
) -> Result<Response, ApiError> {
    rollover_impl(state, alias, None, body).await
}

pub async fn rollover_alias_explicit(
    State(state): State<AppState>,
    Path((alias, new_idx)): Path<(String, String)>,
    body: Bytes,
) -> Result<Response, ApiError> {
    rollover_impl(state, alias, Some(new_idx), body).await
}

async fn rollover_impl(
    state: AppState,
    alias: String,
    new_idx: Option<String>,
    body: Bytes,
) -> Result<Response, ApiError> {
    if state
        .engine
        .get_data_streams(Some(&alias))
        .iter()
        .any(|ds| ds.name == alias)
    {
        return rollover_data_stream(State(state), Path(alias)).await;
    }
    let val: Value = if body.is_empty() {
        json!({})
    } else {
        serde_json::from_slice(&body)
            .map_err(|e| RsError::ParsingException(format!("invalid rollover JSON: {e}")))?
    };
    let conditions = val.get("conditions").cloned().unwrap_or(json!({}));
    let resp = state
        .coord
        .ilm
        .rollover_alias(&state.engine, &alias, &conditions, new_idx.as_deref())?;
    Ok(es_ok(resp))
}

// ==================== Snapshots & Restore ====================

pub async fn put_snapshot_repo(
    State(state): State<AppState>,
    Path(repo): Path<String>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let val: Value = serde_json::from_slice(&body)
        .map_err(|e| RsError::ParsingException(format!("invalid repo JSON: {e}")))?;
    let repo_type = val
        .get("type")
        .and_then(|v| v.as_str())
        .unwrap_or("fs")
        .to_string();
    let settings = val.get("settings").unwrap_or(&val);
    let location = settings
        .get("location")
        .or_else(|| settings.get("bucket"))
        .and_then(|v| v.as_str())
        .ok_or_else(|| RsError::ParsingException("repository missing 'settings.location'".into()))?
        .to_string();

    state.coord.snapshots.put_repository(SnapshotRepoSpec {
        name: repo,
        repo_type,
        location,
        endpoint: settings
            .get("endpoint")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string()),
        region: settings
            .get("region")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string()),
        access_key: settings
            .get("access_key")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string()),
        secret_key: settings
            .get("secret_key")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string()),
    })?;
    Ok(es_ok(json!({ "acknowledged": true })))
}

pub async fn get_snapshot_repos(State(state): State<AppState>) -> Response {
    es_ok(json!(state.coord.snapshots.list_repositories()))
}

pub async fn get_snapshot_repo_single(
    State(state): State<AppState>,
    Path(repo): Path<String>,
) -> Response {
    let all = state.coord.snapshots.list_repositories();
    if repo == "_all" || repo == "*" {
        return es_ok(json!(all));
    }
    let filtered: std::collections::BTreeMap<_, _> = all
        .into_iter()
        .filter(|(k, _)| k == &repo || rs_storage::wildcard_match(&repo, k))
        .collect();
    if filtered.is_empty() {
        return es_json(
            StatusCode::NOT_FOUND,
            json!({
                "error": {
                    "type": "repository_missing_exception",
                    "reason": format!("[{repo}] missing")
                },
                "status": 404
            }),
        );
    }
    es_ok(json!(filtered))
}

pub async fn delete_snapshot_repo(
    State(state): State<AppState>,
    Path(repo): Path<String>,
) -> Result<Response, ApiError> {
    state.coord.snapshots.delete_repository(&repo)?;
    Ok(es_ok(json!({ "acknowledged": true })))
}

pub async fn create_snapshot(
    State(state): State<AppState>,
    Path((repo, snap)): Path<(String, String)>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let indices = if body.is_empty() {
        None
    } else {
        let val: Value = serde_json::from_slice(&body)
            .map_err(|e| RsError::ParsingException(format!("invalid snapshot JSON: {e}")))?;
        val.get("indices").and_then(parse_index_list_value)
    };
    let rec = state
        .coord
        .snapshots
        .create_snapshot(&state.engine, &repo, &snap, indices.as_deref())
        .await?;
    Ok(es_ok(json!({ "snapshot": rec })))
}

pub async fn get_snapshots(
    State(state): State<AppState>,
    Path((repo, snap)): Path<(String, String)>,
) -> Response {
    let all = state.coord.snapshots.list_snapshots(Some(&repo));
    let filtered: Vec<_> = if snap == "_all" || snap == "*" {
        all
    } else {
        all.into_iter().filter(|s| s.snapshot == snap).collect()
    };
    es_ok(json!({ "snapshots": filtered }))
}

pub async fn delete_snapshot(
    State(state): State<AppState>,
    Path((repo, snap)): Path<(String, String)>,
) -> Result<Response, ApiError> {
    state.coord.snapshots.delete_snapshot(&repo, &snap).await?;
    Ok(es_ok(json!({ "acknowledged": true })))
}

pub async fn restore_snapshot(
    State(state): State<AppState>,
    Path((repo, snap)): Path<(String, String)>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let val: Value = if body.is_empty() {
        json!({})
    } else {
        serde_json::from_slice(&body)
            .map_err(|e| RsError::ParsingException(format!("invalid restore JSON: {e}")))?
    };
    let rename_pattern = val.get("rename_pattern").and_then(|v| v.as_str());
    let rename_replacement = val.get("rename_replacement").and_then(|v| v.as_str());
    let resp = state
        .coord
        .snapshots
        .restore_snapshot(&state.engine, &repo, &snap, rename_pattern, rename_replacement)
        .await?;
    Ok(es_ok(resp))
}

// ==================== Security (Users, Roles, API Keys, Authenticate) ====================

pub async fn security_authenticate(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Response {
    let auth = headers.get(header::AUTHORIZATION).and_then(|v| v.to_str().ok());
    match state.security.authenticate_header(auth) {
        Ok(p) => es_ok(json!({
            "username": p.username,
            "roles": p.roles,
            "enabled": true,
            "authentication_realm": { "name": p.auth_type, "type": p.auth_type }
        })),
        Err(reason) => crate::state::es_security_error(StatusCode::UNAUTHORIZED, reason),
    }
}

pub async fn put_security_user(
    State(state): State<AppState>,
    principal: Option<Extension<AuthenticatedPrincipal>>,
    Path(username): Path<String>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let val: Value = serde_json::from_slice(&body)
        .map_err(|e| RsError::ParsingException(format!("invalid user JSON: {e}")))?;
    let password = val
        .get("password")
        .and_then(|v| v.as_str())
        .ok_or_else(|| RsError::ParsingException("user missing 'password'".into()))?
        .to_string();
    let roles: Vec<String> = val
        .get("roles")
        .and_then(|v| v.as_array())
        .map(|arr| arr.iter().filter_map(|x| x.as_str().map(|s| s.to_string())).collect())
        .unwrap_or_default();
    if state.security.enabled {
        let p = principal
            .as_ref()
            .map(|e| &e.0)
            .ok_or_else(|| RsError::SecurityException("missing authentication credentials".into()))?;
        if !state.security.can_grant_roles(p, &roles) {
            return Err(RsError::SecurityException(format!(
                "user [{}] is not allowed to grant privileged roles {:?}",
                p.username, roles
            ))
            .into());
        }
    }
    let full_name = val
        .get("full_name")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());
    let email = val
        .get("email")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());
    let enabled = val.get("enabled").and_then(|v| v.as_bool()).unwrap_or(true);
    let created = state
        .security
        .upsert_user(username, password, roles, full_name, email, enabled)?;
    Ok(es_ok(json!({ "created": created })))
}

pub async fn get_security_users(State(state): State<AppState>) -> Response {
    let mut map = Map::new();
    for u in state.security.list_users() {
        map.insert(
            u.username.clone(),
            json!({
                "username": u.username,
                "roles": u.roles,
                "full_name": u.full_name,
                "email": u.email,
                "enabled": u.enabled
            }),
        );
    }
    es_ok(Value::Object(map))
}

pub async fn get_security_user_single(
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> Response {
    let mut map = Map::new();
    for u in state.security.list_users() {
        if u.username == name {
            map.insert(
                u.username.clone(),
                json!({
                    "username": u.username,
                    "roles": u.roles,
                    "full_name": u.full_name,
                    "email": u.email,
                    "enabled": u.enabled
                }),
            );
        }
    }
    if map.is_empty() {
        return es_json(
            StatusCode::NOT_FOUND,
            json!({
                "error": {
                    "type": "resource_not_found_exception",
                    "reason": format!("user [{name}] not found")
                },
                "status": 404
            }),
        );
    }
    es_ok(Value::Object(map))
}

pub async fn delete_security_user(
    State(state): State<AppState>,
    Path(username): Path<String>,
) -> Result<Response, ApiError> {
    let found = state.security.delete_user(&username)?;
    Ok(es_json(
        if found { StatusCode::OK } else { StatusCode::NOT_FOUND },
        json!({ "found": found }),
    ))
}

pub async fn put_security_role(
    State(state): State<AppState>,
    principal: Option<Extension<AuthenticatedPrincipal>>,
    Path(name): Path<String>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let val: Value = serde_json::from_slice(&body)
        .map_err(|e| RsError::ParsingException(format!("invalid role JSON: {e}")))?;
    let cluster: Vec<String> = val
        .get("cluster")
        .and_then(|v| v.as_array())
        .map(|a| a.iter().filter_map(|x| x.as_str().map(|s| s.to_string())).collect())
        .unwrap_or_default();
    if state.security.enabled {
        let p = principal
            .as_ref()
            .map(|e| &e.0)
            .ok_or_else(|| RsError::SecurityException("missing authentication credentials".into()))?;
        if !state.security.is_superuser(p)
            && (name == "superuser" || cluster.iter().any(|c| c == "all"))
        {
            return Err(RsError::SecurityException(format!(
                "user [{}] is not allowed to define superuser or cluster:all role [{name}]",
                p.username
            ))
            .into());
        }
    }
    let indices: Vec<IndexPrivilegeRule> = match val.get("indices") {
        Some(v) => serde_json::from_value(v.clone()).map_err(|e| {
            RsError::ParsingException(format!("invalid role 'indices' specification: {e}"))
        })?,
        None => Vec::new(),
    };
    let created = state.security.upsert_role(RoleSpec {
        name,
        cluster,
        indices,
    })?;
    Ok(es_ok(json!({ "role": { "created": created } })))
}

pub async fn get_security_roles(State(state): State<AppState>) -> Response {
    let mut map = Map::new();
    for r in state.security.list_roles() {
        map.insert(r.name.clone(), json!({ "cluster": r.cluster, "indices": r.indices }));
    }
    es_ok(Value::Object(map))
}

pub async fn get_security_role_single(
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> Response {
    let mut map = Map::new();
    for r in state.security.list_roles() {
        if r.name == name {
            map.insert(
                r.name.clone(),
                json!({ "cluster": r.cluster, "indices": r.indices }),
            );
        }
    }
    if map.is_empty() {
        return es_json(
            StatusCode::NOT_FOUND,
            json!({
                "error": {
                    "type": "resource_not_found_exception",
                    "reason": format!("role [{name}] not found")
                },
                "status": 404
            }),
        );
    }
    es_ok(Value::Object(map))
}

pub async fn delete_security_role(
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> Result<Response, ApiError> {
    let found = state.security.delete_role(&name)?;
    Ok(es_json(
        if found { StatusCode::OK } else { StatusCode::NOT_FOUND },
        json!({ "found": found }),
    ))
}

pub async fn create_api_key(
    State(state): State<AppState>,
    principal_ext: Option<Extension<AuthenticatedPrincipal>>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let val: Value = serde_json::from_slice(&body)
        .map_err(|e| RsError::ParsingException(format!("invalid api_key JSON: {e}")))?;
    let name = val
        .get("name")
        .and_then(|v| v.as_str())
        .ok_or_else(|| RsError::ParsingException("api_key missing 'name'".into()))?
        .to_string();
    let expiration_ms = val
        .get("expiration")
        .and_then(|v| v.as_str())
        .and_then(parse_duration_ms)
        .map(|d| chrono::Utc::now().timestamp_millis().saturating_add(d.max(0)));

    let principal = if state.security.enabled {
        principal_ext
            .map(|e| e.0)
            .ok_or_else(|| RsError::SecurityException("missing authentication credentials".into()))?
    } else {
        principal_ext.map(|e| e.0).unwrap_or(AuthenticatedPrincipal {
            username: "anonymous".into(),
            roles: vec!["superuser".into()],
            auth_type: "anonymous".into(),
        })
    };
    let roles: Vec<String> = val
        .get("roles")
        .and_then(|v| v.as_array())
        .map(|a| a.iter().filter_map(|x| x.as_str().map(|s| s.to_string())).collect())
        .unwrap_or_else(|| principal.roles.clone());
    if state.security.enabled && !state.security.can_grant_roles(&principal, &roles) {
        return Err(RsError::SecurityException(format!(
            "user [{}] is not allowed to issue API key with roles {:?}",
            principal.username, roles
        ))
        .into());
    }

    let (id, api_key, encoded) =
        state
            .security
            .create_api_key(name.clone(), principal.username, roles, expiration_ms)?;
    Ok(es_ok(json!({
        "id": id,
        "name": name,
        "api_key": api_key,
        "encoded": encoded,
        "expiration": expiration_ms
    })))
}

pub async fn get_api_keys(State(state): State<AppState>) -> Response {
    let list: Vec<Value> = state
        .security
        .list_api_keys()
        .into_iter()
        .map(|k| {
            json!({
                "id": k.id,
                "name": k.name,
                "username": k.username,
                "roles": k.roles,
                "creation": k.created_at_ms,
                "expiration": k.expiration_ms,
                "invalidated": k.invalidated
            })
        })
        .collect();
    es_ok(json!({ "api_keys": list }))
}

pub async fn delete_api_key(
    State(state): State<AppState>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let val: Value = serde_json::from_slice(&body)
        .map_err(|e| RsError::ParsingException(format!("invalid delete api_key JSON: {e}")))?;
    let id = val
        .get("id")
        .and_then(|v| v.as_str())
        .ok_or_else(|| RsError::ParsingException("delete api_key missing 'id'".into()))?;
    let invalidated = state.security.invalidate_api_key(id)?;
    Ok(es_ok(json!({
        "invalidated_api_keys": if invalidated { vec![id] } else { vec![] },
        "previously_invalidated_api_keys": [],
        "error_count": 0
    })))
}

pub async fn change_security_password(
    State(state): State<AppState>,
    Path(username): Path<String>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let val: Value = serde_json::from_slice(&body)
        .map_err(|e| RsError::ParsingException(format!("invalid password JSON: {e}")))?;
    let password = val
        .get("password")
        .and_then(|v| v.as_str())
        .ok_or_else(|| RsError::ParsingException("change password missing 'password'".into()))?;
    if !state.security.change_password(&username, password)? {
        return Err(RsError::IndexNotFound(format!("user [{username}] not found")).into());
    }
    Ok(es_ok(json!({ "acknowledged": true })))
}

pub async fn put_role_mapping(
    State(state): State<AppState>,
    principal: Option<Extension<AuthenticatedPrincipal>>,
    Path(name): Path<String>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let val: Value = serde_json::from_slice(&body)
        .map_err(|e| RsError::ParsingException(format!("invalid role_mapping JSON: {e}")))?;
    let roles: Vec<String> = val
        .get("roles")
        .and_then(|v| v.as_array())
        .map(|a| a.iter().filter_map(|x| x.as_str().map(|s| s.to_string())).collect())
        .unwrap_or_default();
    if state.security.enabled {
        let p = principal
            .as_ref()
            .map(|e| &e.0)
            .ok_or_else(|| RsError::SecurityException("missing authentication credentials".into()))?;
        if !state.security.can_grant_roles(p, &roles) {
            return Err(RsError::SecurityException(format!(
                "user [{}] is not allowed to map privileged roles {:?}",
                p.username, roles
            ))
            .into());
        }
    }
    let enabled = val.get("enabled").and_then(|v| v.as_bool()).unwrap_or(true);
    let rules = val.get("rules").cloned().unwrap_or(json!({}));
    let created = state.security.upsert_role_mapping(RoleMappingSpec {
        name,
        enabled,
        roles,
        rules,
    })?;
    Ok(es_ok(json!({ "role_mapping": { "created": created } })))
}

pub async fn get_role_mappings(State(state): State<AppState>) -> Response {
    let mut map = Map::new();
    for rm in state.security.list_role_mappings() {
        map.insert(
            rm.name.clone(),
            json!({
                "enabled": rm.enabled,
                "roles": rm.roles,
                "rules": rm.rules
            }),
        );
    }
    es_ok(Value::Object(map))
}

pub async fn get_role_mapping_single(
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> Response {
    let mut map = Map::new();
    for rm in state.security.list_role_mappings() {
        if rm.name == name {
            map.insert(
                rm.name.clone(),
                json!({
                    "enabled": rm.enabled,
                    "roles": rm.roles,
                    "rules": rm.rules
                }),
            );
        }
    }
    if map.is_empty() {
        return es_json(
            StatusCode::NOT_FOUND,
            json!({
                "error": {
                    "type": "resource_not_found_exception",
                    "reason": format!("role_mapping [{name}] not found")
                },
                "status": 404
            }),
        );
    }
    es_ok(Value::Object(map))
}

pub async fn delete_role_mapping(
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> Result<Response, ApiError> {
    let found = state.security.delete_role_mapping(&name)?;
    Ok(es_json(
        if found { StatusCode::OK } else { StatusCode::NOT_FOUND },
        json!({ "found": found }),
    ))
}

#[derive(Debug, Deserialize, Default)]
pub struct AuditQueryParams {
    pub limit: Option<usize>,
}

pub async fn get_security_audit(
    State(state): State<AppState>,
    Query(params): Query<AuditQueryParams>,
) -> Response {
    let events = state.security.recent_audit_events(params.limit.unwrap_or(100));
    es_ok(json!({ "events": events }))
}

// ==================== Cluster Ops (Settings, Allocation Explain, Reroute) ====================

#[derive(Debug, Deserialize, Default)]
pub struct ClusterSettingsParams {
    pub include_defaults: Option<bool>,
}

pub async fn get_cluster_settings(
    State(state): State<AppState>,
    Query(params): Query<ClusterSettingsParams>,
) -> Response {
    es_ok(
        state
            .coord
            .get_cluster_settings(params.include_defaults.unwrap_or(false)),
    )
}

pub async fn put_cluster_settings(
    State(state): State<AppState>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let val: Value = serde_json::from_slice(&body)
        .map_err(|e| RsError::ParsingException(format!("invalid cluster settings JSON: {e}")))?;
    let persistent: BTreeMap<String, Value> = val
        .get("persistent")
        .and_then(|v| v.as_object())
        .map(|m| m.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
        .unwrap_or_default();
    let transient: BTreeMap<String, Value> = val
        .get("transient")
        .and_then(|v| v.as_object())
        .map(|m| m.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
        .unwrap_or_default();
    let resp = state
        .coord
        .update_cluster_settings(persistent, transient)
        .await?;
    Ok(es_ok(resp))
}

pub async fn cluster_allocation_explain(
    State(state): State<AppState>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let val: Value = if body.is_empty() {
        json!({})
    } else {
        serde_json::from_slice(&body)
            .map_err(|e| RsError::ParsingException(format!("invalid allocation explain JSON: {e}")))?
    };
    let index = if let Some(i) = val.get("index").and_then(|v| v.as_str()) {
        i.to_string()
    } else {
        state
            .engine
            .all_index_stats()
            .first()
            .map(|s| s.name.clone())
            .ok_or_else(|| RsError::IllegalArgument("no index available to explain".into()))?
    };
    let shard = val.get("shard").and_then(|v| v.as_u64()).unwrap_or(0) as u32;
    let primary = val.get("primary").and_then(|v| v.as_bool()).unwrap_or(true);
    Ok(es_ok(state.coord.allocation_explain(&index, shard, primary)?))
}

pub async fn cluster_reroute(
    State(state): State<AppState>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let val: Value = if body.is_empty() {
        json!({})
    } else {
        serde_json::from_slice(&body)
            .map_err(|e| RsError::ParsingException(format!("invalid reroute JSON: {e}")))?
    };
    if let Some(cmds) = val.get("commands").and_then(|v| v.as_array()) {
        if !cmds.is_empty() {
            let resp = state.coord.reroute(cmds).await?;
            return Ok(es_ok(resp));
        }
    }
    let moved = state.coord.rebalance_shards().await?;
    Ok(es_ok(json!({ "acknowledged": true, "rebalanced_shards": moved })))
}

// ==================== Tasks & Async Search (`/_tasks`, `/_async_search`) ====================

pub async fn list_tasks(
    State(state): State<AppState>,
    principal: Option<Extension<AuthenticatedPrincipal>>,
) -> Response {
    let tasks = state.coord.tasks.list_tasks(true);
    let mut node_tasks = Map::new();
    for t in tasks {
        if state
            .security
            .authorize_owner(principal.as_ref().map(|p| &p.0), t.owner.as_deref())
            .is_ok()
        {
            node_tasks.insert(t.id.clone(), t.to_es_task_json());
        }
    }
    let node_key = format!("node-{}", state.coord.node_id);
    let mut nodes_map = Map::new();
    nodes_map.insert(
        node_key,
        json!({
            "name": state.coord.self_desc.node_name,
            "transport_address": state.coord.self_desc.transport_addr,
            "tasks": Value::Object(node_tasks)
        }),
    );
    es_ok(json!({ "nodes": Value::Object(nodes_map) }))
}

pub async fn get_task(
    State(state): State<AppState>,
    principal: Option<Extension<AuthenticatedPrincipal>>,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    let rec = state
        .coord
        .tasks
        .get_task(&id)
        .ok_or_else(|| RsError::IndexNotFound(format!("task [{id}] not found")))?;
    state
        .security
        .authorize_owner(principal.as_ref().map(|p| &p.0), rec.owner.as_deref())?;
    Ok(es_ok(rec.to_es_get_json()))
}

pub async fn cancel_task(
    State(state): State<AppState>,
    principal: Option<Extension<AuthenticatedPrincipal>>,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    let existing = state
        .coord
        .tasks
        .get_task(&id)
        .ok_or_else(|| RsError::IndexNotFound(format!("task [{id}] not found")))?;
    state
        .security
        .authorize_owner(principal.as_ref().map(|p| &p.0), existing.owner.as_deref())?;
    let rec = state
        .coord
        .tasks
        .cancel_task(&id)
        .ok_or_else(|| RsError::IndexNotFound(format!("task [{id}] not found")))?;
    Ok(es_ok(json!({ "cancelled": rec.cancelled, "task": rec.to_es_task_json() })))
}

#[derive(Debug, Deserialize, Default)]
pub struct AsyncSearchParams {
    pub keep_alive: Option<String>,
    pub wait_for_completion_timeout: Option<String>,
    pub typed_keys: Option<bool>,
}

pub async fn async_search_root(
    State(state): State<AppState>,
    principal: Option<Extension<AuthenticatedPrincipal>>,
    Query(params): Query<AsyncSearchParams>,
    body: Bytes,
) -> Result<Response, ApiError> {
    async_search_impl(state, principal.map(|e| e.0), "_all".into(), params, body).await
}

pub async fn async_search_index(
    State(state): State<AppState>,
    principal: Option<Extension<AuthenticatedPrincipal>>,
    Path(pattern): Path<String>,
    Query(params): Query<AsyncSearchParams>,
    body: Bytes,
) -> Result<Response, ApiError> {
    async_search_impl(state, principal.map(|e| e.0), pattern, params, body).await
}

async fn async_search_impl(
    state: AppState,
    principal: Option<AuthenticatedPrincipal>,
    pattern: String,
    params: AsyncSearchParams,
    body: Bytes,
) -> Result<Response, ApiError> {
    let body_json: Value = if body.is_empty() {
        json!({})
    } else {
        serde_json::from_slice(&body)
            .map_err(|e| RsError::ParsingException(format!("invalid _async_search JSON: {e}")))?
    };
    let req = SearchRequest::from_es_json(&body_json)?;
    let agg_specs = if params.typed_keys.unwrap_or(false) {
        Some(req.aggs.clone())
    } else {
        None
    };
    let keep_ms = params
        .keep_alive
        .as_deref()
        .and_then(parse_duration_ms)
        .unwrap_or(5 * 60_000);
    let wait_ms = params
        .wait_for_completion_timeout
        .as_deref()
        .and_then(parse_duration_ms)
        .unwrap_or(1_000)
        .max(0) as u64;

    if state.security.enabled {
        let _ = state.resolve_authorized_read_pattern(principal.as_ref(), &pattern)?;
    }
    let owner = principal.as_ref().map(|p| p.username.clone());
    let id = state.coord.tasks.start_async_search_with_owner(keep_ms, owner);
    let st = state.clone();
    let id_bg = id.clone();
    let jh = tokio::spawn(async move {
        match execute_authorized_search_with_dls_fls(&st, principal.as_ref(), &pattern, req).await {
            Ok(mut resp) => {
                if let Some(ref specs) = agg_specs {
                    if !resp.aggs.is_empty() {
                        rs_query::agg::apply_typed_keys(&mut resp.aggs, specs);
                    }
                }
                st.coord.tasks.complete_async_search(&id_bg, resp.to_es_json())
            }
            Err(e) => st.coord.tasks.fail_async_search(&id_bg, e.to_string()),
        }
    });

    if wait_ms > 0 {
        let _ = tokio::time::timeout(std::time::Duration::from_millis(wait_ms), jh).await;
    }
    let rec = state
        .coord
        .tasks
        .get_async_search(&id)
        .ok_or_else(|| RsError::Internal("async search record disappeared".into()))?;
    Ok(es_ok(rec.to_es_json()))
}

pub async fn get_async_search(
    State(state): State<AppState>,
    principal: Option<Extension<AuthenticatedPrincipal>>,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    let rec = state
        .coord
        .tasks
        .get_async_search(&id)
        .ok_or_else(|| RsError::IndexNotFound(format!("async search [{id}] not found")))?;
    state
        .security
        .authorize_owner(principal.as_ref().map(|p| &p.0), rec.owner.as_deref())?;
    Ok(es_ok(rec.to_es_json()))
}

pub async fn async_search_status(
    State(state): State<AppState>,
    principal: Option<Extension<AuthenticatedPrincipal>>,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    let rec = state
        .coord
        .tasks
        .get_async_search(&id)
        .ok_or_else(|| RsError::IndexNotFound(format!("async search [{id}] not found")))?;
    state
        .security
        .authorize_owner(principal.as_ref().map(|p| &p.0), rec.owner.as_deref())?;
    Ok(es_ok(json!({
        "id": rec.id,
        "is_running": rec.is_running,
        "is_partial": rec.is_partial,
        "start_time_in_millis": rec.start_time_in_millis,
        "expiration_time_in_millis": rec.expiration_time_in_millis
    })))
}

pub async fn delete_async_search(
    State(state): State<AppState>,
    principal: Option<Extension<AuthenticatedPrincipal>>,
    Path(id): Path<String>,
) -> Result<Response, ApiError> {
    let rec = state
        .coord
        .tasks
        .get_async_search(&id)
        .ok_or_else(|| RsError::IndexNotFound(format!("async search [{id}] not found")))?;
    state
        .security
        .authorize_owner(principal.as_ref().map(|p| &p.0), rec.owner.as_deref())?;
    state.coord.tasks.delete_async_search(&id);
    Ok(es_ok(json!({ "acknowledged": true })))
}

#[cfg(test)]
#[path = "advanced_tests.rs"]
mod advanced_tests;
