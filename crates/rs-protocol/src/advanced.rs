use crate::state::{ApiError, AppState, es_json, es_ok, parse_refresh_param};
use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::Response;
use rs_cluster::{IlmPhaseSpec, SnapshotRepoSpec};
use rs_common::RsError;
use rs_query::{SearchRequest, collect_matching_doc_ids, execute_search};
use rs_schema::{IndexMapping, IngestPipeline, ScriptSpec, parse_duration_ms};
use rs_security::{IndexPrivilegeRule, RoleSpec};
use rs_storage::{BulkAction, IndexSettings, IndexTemplate, ShardWriteRequest, WriteOpType};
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
    Path(pattern): Path<String>,
    Query(params): Query<KeepAliveParams>,
) -> Result<Response, ApiError> {
    let keep_ms = params
        .keep_alive
        .as_deref()
        .and_then(parse_duration_ms)
        .unwrap_or(60_000) as u64;
    let indices = state.engine.resolve_indices(&pattern)?;
    let pit_id = state.coord.sessions.create_pit(&indices, keep_ms);
    Ok(es_ok(json!({ "id": pit_id })))
}

pub async fn delete_pit(State(state): State<AppState>, body: Bytes) -> Result<Response, ApiError> {
    let val: Value = serde_json::from_slice(&body)
        .map_err(|e| RsError::ParsingException(format!("invalid delete pit JSON: {e}")))?;
    let id = val
        .get("id")
        .and_then(|v| v.as_str())
        .ok_or_else(|| RsError::ParsingException("delete _pit requires 'id'".into()))?;
    let existed = state.coord.sessions.delete_pit(id);
    Ok(es_ok(json!({ "succeeded": existed, "num_freed": if existed { 1 } else { 0 } })))
}

// ==================== Scroll API ====================

pub async fn scroll_next(State(state): State<AppState>, body: Bytes) -> Result<Response, ApiError> {
    let val: Value = serde_json::from_slice(&body)
        .map_err(|e| RsError::ParsingException(format!("invalid scroll JSON: {e}")))?;
    let scroll_id = val
        .get("scroll_id")
        .and_then(|v| v.as_str())
        .ok_or_else(|| RsError::ParsingException("scroll request missing 'scroll_id'".into()))?;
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

pub async fn scroll_clear_body(State(state): State<AppState>, body: Bytes) -> Result<Response, ApiError> {
    let mut freed = 0usize;
    if !body.is_empty() {
        let val: Value = serde_json::from_slice(&body)
            .map_err(|e| RsError::ParsingException(format!("invalid clear scroll JSON: {e}")))?;
        if let Some(id) = val.get("scroll_id").and_then(|v| v.as_str()) {
            if state.coord.sessions.delete_scroll(id) {
                freed += 1;
            }
        } else if let Some(arr) = val.get("scroll_id").and_then(|v| v.as_array()) {
            for item in arr {
                if let Some(id) = item.as_str() {
                    if state.coord.sessions.delete_scroll(id) {
                        freed += 1;
                    }
                }
            }
        }
    }
    Ok(es_ok(json!({ "succeeded": true, "num_freed": freed })))
}

pub async fn scroll_clear_path(
    State(state): State<AppState>,
    Path(scroll_id): Path<String>,
) -> Result<Response, ApiError> {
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
    let priority = val.get("priority").and_then(|v| v.as_i64()).unwrap_or(0) as i32;
    let tpl_section = val.get("template").unwrap_or(&val);

    let settings = tpl_section.get("settings").map(|s| {
        let idx = s.get("index").unwrap_or(s);
        IndexSettings {
            number_of_shards: idx
                .get("number_of_shards")
                .and_then(|v| v.as_u64())
                .unwrap_or(state.engine.config.default_shards as u64) as u32,
            number_of_replicas: idx
                .get("number_of_replicas")
                .and_then(|v| v.as_u64())
                .unwrap_or(0) as u32,
            refresh_interval_ms: state.engine.config.refresh_interval_ms,
            default_pipeline: idx
                .get("default_pipeline")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string()),
            ilm_policy: idx
                .get("lifecycle")
                .and_then(|l| l.get("name"))
                .and_then(|v| v.as_str())
                .map(|s| s.to_string()),
        }
    });
    let mappings = match tpl_section.get("mappings") {
        Some(m) => Some(IndexMapping::from_es_json(m.clone())?),
        None => None,
    };

    state.engine.put_index_template(IndexTemplate {
        name,
        index_patterns: patterns,
        priority,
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
    json!({
        "name": t.name,
        "index_template": {
            "index_patterns": t.index_patterns,
            "priority": t.priority,
            "template": {
                "settings": t.settings,
                "mappings": t.mappings.map(|m| m.to_es_json())
            }
        }
    })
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
        pipe.apply(&mut src)?;
        results.push(json!({ "doc": { "_source": src } }));
    }
    Ok(es_ok(json!({ "docs": results })))
}

// ==================== Update By Query & Reindex ====================

#[derive(Debug, Deserialize, Default)]
pub struct RefreshParam {
    pub refresh: Option<String>,
}

pub async fn update_by_query(
    State(state): State<AppState>,
    Path(pattern): Path<String>,
    Query(params): Query<RefreshParam>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let start = Instant::now();
    let val: Value = if body.is_empty() {
        json!({})
    } else {
        serde_json::from_slice(&body)
            .map_err(|e| RsError::ParsingException(format!("invalid _update_by_query JSON: {e}")))?
    };
    let req = SearchRequest::from_es_json(&val)?;
    let script = match val.get("script") {
        Some(s) => Some(ScriptSpec::from_es_json(s)?),
        None => None,
    };
    let refresh = parse_refresh_param(params.refresh.as_deref());
    let indices = state.engine.resolve_indices(&pattern)?;
    let matched = collect_matching_doc_ids(&indices, &req.query, req.now_ms);
    let total = matched.len();
    let mut updated = 0usize;

    for (idx, id) in matched {
        if let Some(ref sc) = script {
            state
                .engine
                .script_update_doc(&idx, id, sc.clone(), None, None, None, None, false)?;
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
    Query(params): Query<RefreshParam>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let start = Instant::now();
    let val: Value = serde_json::from_slice(&body)
        .map_err(|e| RsError::ParsingException(format!("invalid _reindex JSON: {e}")))?;
    let src_index = val
        .get("source")
        .and_then(|s| s.get("index"))
        .and_then(|v| v.as_str())
        .ok_or_else(|| RsError::ParsingException("_reindex missing 'source.index'".into()))?;
    let dest_index = val
        .get("dest")
        .and_then(|d| d.get("index"))
        .and_then(|v| v.as_str())
        .ok_or_else(|| RsError::ParsingException("_reindex missing 'dest.index'".into()))?;
    let dest_pipeline = val
        .get("dest")
        .and_then(|d| d.get("pipeline"))
        .and_then(|v| v.as_str());
    let script = match val.get("script") {
        Some(s) => Some(ScriptSpec::from_es_json(s)?),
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

    let src_indices = state.engine.resolve_indices(src_index)?;
    let resp = execute_search(&src_indices, &search_req)?;
    let mut actions = Vec::with_capacity(resp.hits.len());
    for hit in resp.hits {
        let Some(mut src_val) = hit.source else {
            continue;
        };
        if let Some(ref sc) = script {
            rs_schema::execute_doc_script(&mut src_val, sc)?;
        }
        let mut raw = serde_json::to_vec(&src_val)?;
        if let Some(pipe) = dest_pipeline {
            raw = state
                .engine
                .apply_ingest_pipeline(dest_index, Some(pipe), raw)?;
        }
        actions.push(BulkAction {
            index: dest_index.to_string(),
            id: hit.id.clone(),
            routing: None,
            request: ShardWriteRequest::Put {
                id: hit.id,
                source: raw,
                op_type: WriteOpType::Index,
                if_seq_no: None,
                if_primary_term: None,
            },
        });
    }

    let total = actions.len();
    let refresh = parse_refresh_param(params.refresh.as_deref()) || true;
    let results = state.coord.distributed_bulk(actions, refresh).await?;
    let created = results.iter().filter(|r| r.outcome.is_ok()).count();

    Ok(es_ok(json!({
        "took": start.elapsed().as_millis() as u64,
        "timed_out": false,
        "total": total,
        "created": created,
        "updated": 0,
        "deleted": 0,
        "batches": 1,
        "failures": []
    })))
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
        "operation_mode": "RUNNING",
        "indices": state.coord.ilm.index_states()
    }))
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
        serde_json::from_slice::<Value>(&body)
            .ok()
            .and_then(|v| v.get("indices").and_then(|x| x.as_str()).map(|s| s.to_string()))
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
        serde_json::from_slice(&body).unwrap_or(json!({}))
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
    let indices: Vec<IndexPrivilegeRule> = val
        .get("indices")
        .and_then(|v| serde_json::from_value(v.clone()).ok())
        .unwrap_or_default();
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
    headers: HeaderMap,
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
        .map(|d| chrono::Utc::now().timestamp_millis() + d);

    let auth = headers.get(header::AUTHORIZATION).and_then(|v| v.to_str().ok());
    let principal = state.security.authenticate_header(auth).unwrap_or(
        rs_security::AuthenticatedPrincipal {
            username: "elastic".into(),
            roles: vec!["superuser".into()],
            auth_type: "anonymous".into(),
        },
    );
    let roles: Vec<String> = val
        .get("roles")
        .and_then(|v| v.as_array())
        .map(|a| a.iter().filter_map(|x| x.as_str().map(|s| s.to_string())).collect())
        .unwrap_or_else(|| principal.roles.clone());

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
