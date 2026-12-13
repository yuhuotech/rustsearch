use crate::state::{ApiError, AppState, es_ok, parse_refresh_param};
use axum::body::Bytes;
use axum::extract::{Extension, Path, Query, State};
use axum::response::Response;
use rs_common::RsError;
use rs_security::{ActionPrivilege, AuthenticatedPrincipal};
use rs_storage::{BulkAction, ShardWriteRequest, WriteOpType};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use std::time::Instant;
use uuid::Uuid;

#[derive(Debug, Deserialize, Default)]
pub struct BulkQueryParams {
    pub refresh: Option<String>,
    pub pipeline: Option<String>,
}

pub async fn bulk_root(
    State(state): State<AppState>,
    principal: Option<Extension<AuthenticatedPrincipal>>,
    Query(params): Query<BulkQueryParams>,
    body: Bytes,
) -> Result<Response, ApiError> {
    handle_bulk(state, principal.map(|e| e.0), None, params, body).await
}

pub async fn bulk_index(
    State(state): State<AppState>,
    principal: Option<Extension<AuthenticatedPrincipal>>,
    Path(index): Path<String>,
    Query(params): Query<BulkQueryParams>,
    body: Bytes,
) -> Result<Response, ApiError> {
    handle_bulk(state, principal.map(|e| e.0), Some(index), params, body).await
}

struct ParsedMetaLine {
    action_name: &'static str,
    index: String,
    id: String,
    routing: Option<String>,
    pipeline: Option<String>,
    if_seq_no: Option<u64>,
    if_primary_term: Option<u64>,
}

enum BulkPendingSlot {
    Executed {
        pos: usize,
        action: &'static str,
        id: String,
    },
    Dropped {
        action: &'static str,
        index: String,
        id: String,
    },
    Failed {
        action: &'static str,
        index: String,
        id: String,
        err: RsError,
    },
}

async fn handle_bulk(
    state: AppState,
    principal: Option<AuthenticatedPrincipal>,
    default_index: Option<String>,
    params: BulkQueryParams,
    body: Bytes,
) -> Result<Response, ApiError> {
    let start = Instant::now();
    let refresh = parse_refresh_param(params.refresh.as_deref());

    let text = std::str::from_utf8(&body)
        .map_err(|e| RsError::ParsingException(format!("bulk body must be UTF-8 NDJSON: {e}")))?;

    let mut lines = text.lines().peekable();
    let mut actions: Vec<BulkAction> = Vec::new();
    let mut slots: Vec<BulkPendingSlot> = Vec::new();

    while let Some(raw_line) = lines.next() {
        let line = raw_line.trim();
        if line.is_empty() {
            continue;
        }
        let meta_val: Value = serde_json::from_str(line)
            .map_err(|e| RsError::ParsingException(format!("invalid bulk action metadata: {e}")))?;
        let parsed = parse_action_meta(&meta_val, default_index.as_deref())?;
        state.ensure_index_action(principal.as_ref(), &parsed.index, ActionPrivilege::Write)?;

        match parsed.action_name {
            "index" | "create" => {
                let doc_line = lines.next().ok_or_else(|| {
                    RsError::ParsingException(format!(
                        "bulk {} action missing document body line",
                        parsed.action_name
                    ))
                })?;
                let op_type = if parsed.action_name == "create" {
                    WriteOpType::Create
                } else {
                    WriteOpType::Index
                };
                let eff_pipe = parsed.pipeline.as_deref().or(params.pipeline.as_deref());
                match state.engine.apply_ingest_pipeline(
                    &parsed.index,
                    eff_pipe,
                    doc_line.as_bytes().to_vec(),
                ) {
                    Ok(None) => {
                        slots.push(BulkPendingSlot::Dropped {
                            action: parsed.action_name,
                            index: parsed.index,
                            id: parsed.id,
                        });
                    }
                    Ok(Some(raw_src)) => {
                        let idx_pos = actions.len();
                        let id_slot = parsed.id.clone();
                        actions.push(BulkAction {
                            index: parsed.index,
                            id: parsed.id.clone(),
                            routing: parsed.routing,
                            request: ShardWriteRequest::Put {
                                id: parsed.id,
                                source: raw_src,
                                op_type,
                                if_seq_no: parsed.if_seq_no,
                                if_primary_term: parsed.if_primary_term,
                            },
                        });
                        slots.push(BulkPendingSlot::Executed {
                            pos: idx_pos,
                            action: parsed.action_name,
                            id: id_slot,
                        });
                    }
                    Err(err) => {
                        slots.push(BulkPendingSlot::Failed {
                            action: parsed.action_name,
                            index: parsed.index,
                            id: parsed.id,
                            err,
                        });
                    }
                }
            }
            "delete" => {
                let idx_pos = actions.len();
                let id_slot = parsed.id.clone();
                actions.push(BulkAction {
                    index: parsed.index,
                    id: parsed.id.clone(),
                    routing: parsed.routing,
                    request: ShardWriteRequest::Delete {
                        id: parsed.id,
                        if_seq_no: parsed.if_seq_no,
                        if_primary_term: parsed.if_primary_term,
                    },
                });
                slots.push(BulkPendingSlot::Executed {
                    pos: idx_pos,
                    action: "delete",
                    id: id_slot,
                });
            }
            "update" => {
                let upd_line = lines.next().ok_or_else(|| {
                    RsError::ParsingException("bulk update action missing body line".into())
                })?;
                let upd_val: Value = match serde_json::from_str(upd_line) {
                    Ok(v) => v,
                    Err(e) => {
                        slots.push(BulkPendingSlot::Failed {
                            action: "update",
                            index: parsed.index,
                            id: parsed.id,
                            err: RsError::ParsingException(format!(
                                "invalid bulk update body: {e}"
                            )),
                        });
                        continue;
                    }
                };
                if let Some(script_val) = upd_val.get("script") {
                    let resolved = rs_schema::ScriptSpec::from_es_json(script_val)
                        .and_then(|s| state.engine.resolve_script(s));
                    match resolved {
                        Ok(script) => {
                            let upsert = upd_val.get("upsert").cloned();
                            let idx_pos = actions.len();
                            let id_slot = parsed.id.clone();
                            actions.push(BulkAction {
                                index: parsed.index,
                                id: parsed.id.clone(),
                                routing: parsed.routing,
                                request: ShardWriteRequest::ScriptUpdate {
                                    id: parsed.id,
                                    script,
                                    upsert,
                                    if_seq_no: parsed.if_seq_no,
                                    if_primary_term: parsed.if_primary_term,
                                },
                            });
                            slots.push(BulkPendingSlot::Executed {
                                pos: idx_pos,
                                action: "update",
                                id: id_slot,
                            });
                        }
                        Err(err) => {
                            slots.push(BulkPendingSlot::Failed {
                                action: "update",
                                index: parsed.index,
                                id: parsed.id,
                                err,
                            });
                        }
                    }
                } else if let Some(doc_patch) = upd_val.get("doc").cloned() {
                    let doc_as_upsert = upd_val
                        .get("doc_as_upsert")
                        .and_then(|v| v.as_bool())
                        .unwrap_or(false);
                    let idx_pos = actions.len();
                    let id_slot = parsed.id.clone();
                    actions.push(BulkAction {
                        index: parsed.index,
                        id: parsed.id.clone(),
                        routing: parsed.routing,
                        request: ShardWriteRequest::Update {
                            id: parsed.id,
                            doc_patch,
                            doc_as_upsert,
                            if_seq_no: parsed.if_seq_no,
                            if_primary_term: parsed.if_primary_term,
                        },
                    });
                    slots.push(BulkPendingSlot::Executed {
                        pos: idx_pos,
                        action: "update",
                        id: id_slot,
                    });
                } else {
                    slots.push(BulkPendingSlot::Failed {
                        action: "update",
                        index: parsed.index,
                        id: parsed.id,
                        err: RsError::ParsingException(
                            "bulk update action requires 'doc' or 'script'".into(),
                        ),
                    });
                }
            }
            _ => unreachable!(),
        }
    }

    let results = if actions.is_empty() {
        Vec::new()
    } else {
        state.coord.distributed_bulk(actions, refresh).await?
    };

    let mut has_errors = false;
    let mut succeeded_docs = 0u64;
    let mut items_json = Vec::with_capacity(slots.len());
    for slot in slots {
        let mut entry = Map::new();
        match slot {
            BulkPendingSlot::Dropped { action, index, id } => {
                entry.insert(
                    action.to_string(),
                    json!({
                        "_index": index,
                        "_id": id,
                        "_version": -1,
                        "result": "noop",
                        "_shards": { "total": 0, "successful": 0, "failed": 0 },
                        "status": 200
                    }),
                );
            }
            BulkPendingSlot::Failed {
                action,
                index,
                id,
                err,
            } => {
                has_errors = true;
                state.telemetry.record_error();
                entry.insert(
                    action.to_string(),
                    json!({
                        "_index": index,
                        "_id": id,
                        "status": err.status_code(),
                        "error": {
                            "type": err.es_error_type(),
                            "reason": err.to_string()
                        }
                    }),
                );
            }
            BulkPendingSlot::Executed {
                pos,
                action: act_name,
                id: slot_id,
            } => {
                let res = &results[pos];
                match &res.outcome {
                    Ok(out) => {
                        if matches!(act_name, "index" | "create" | "update") {
                            succeeded_docs += 1;
                        }
                        let status = match out.result {
                            "created" => 201,
                            "not_found" => 404,
                            _ => 200,
                        };
                        entry.insert(
                            act_name.to_string(),
                            json!({
                                "_index": res.index,
                                "_id": out.id,
                                "_version": out.version,
                                "result": out.result,
                                "_shards": { "total": 1, "successful": 1, "failed": 0 },
                                "_seq_no": out.seq_no,
                                "_primary_term": out.primary_term,
                                "status": status
                            }),
                        );
                    }
                    Err(err) => {
                        has_errors = true;
                        state.telemetry.record_error();
                        entry.insert(
                            act_name.to_string(),
                            json!({
                                "_index": res.index,
                                "_id": slot_id,
                                "status": err.status_code(),
                                "error": {
                                    "type": err.es_error_type(),
                                    "reason": err.to_string()
                                }
                            }),
                        );
                    }
                }
            }
        }
        items_json.push(Value::Object(entry));
    }

    if succeeded_docs > 0 {
        state.telemetry.record_indexed(succeeded_docs, true);
    }
    Ok(es_ok(json!({
        "took": start.elapsed().as_millis() as u64,
        "errors": has_errors,
        "items": items_json
    })))
}

fn parse_action_meta(val: &Value, default_index: Option<&str>) -> Result<ParsedMetaLine, RsError> {
    let obj = val
        .as_object()
        .ok_or_else(|| RsError::ParsingException("bulk metadata line must be a JSON object".into()))?;
    let (action_key, meta) = obj
        .iter()
        .next()
        .ok_or_else(|| RsError::ParsingException("empty bulk metadata line".into()))?;

    let action_name: &'static str = match action_key.as_str() {
        "index" => "index",
        "create" => "create",
        "delete" => "delete",
        "update" => "update",
        other => {
            return Err(RsError::ParsingException(format!(
                "unsupported bulk action [{other}]"
            )));
        }
    };

    let index = meta
        .get("_index")
        .and_then(|v| v.as_str())
        .or(default_index)
        .ok_or_else(|| {
            RsError::ParsingException("bulk action missing '_index' and no index in URL".into())
        })?
        .to_string();

    let id = match meta.get("_id").and_then(|v| v.as_str()) {
        Some(s) if !s.is_empty() => s.to_string(),
        _ => {
            if action_name == "delete" || action_name == "update" {
                return Err(RsError::ParsingException(format!(
                    "bulk {action_name} action requires '_id'"
                )));
            }
            Uuid::now_v7().to_string()
        }
    };

    let routing = meta
        .get("routing")
        .or_else(|| meta.get("_routing"))
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());
    let pipeline = meta
        .get("pipeline")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());
    let if_seq_no = meta.get("if_seq_no").and_then(|v| v.as_u64());
    let if_primary_term = meta.get("if_primary_term").and_then(|v| v.as_u64());

    Ok(ParsedMetaLine {
        action_name,
        index,
        id,
        routing,
        pipeline,
        if_seq_no,
        if_primary_term,
    })
}

#[cfg(test)]
#[path = "bulk_tests.rs"]
mod bulk_tests;
