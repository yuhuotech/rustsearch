use crate::state::{ApiError, AppState, es_ok};
use axum::extract::{Path, Query, State};
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Debug, Deserialize, Default)]
pub struct CatParams {
    pub format: Option<String>,
    pub v: Option<String>,
}

impl CatParams {
    fn is_json(&self) -> bool {
        self.format
            .as_deref()
            .map(|f| f.eq_ignore_ascii_case("json"))
            .unwrap_or(false)
    }

    fn show_header(&self) -> bool {
        self.v.is_some()
    }
}

fn format_bytes(b: u64) -> String {
    if b >= 1024 * 1024 * 1024 {
        format!("{:.1}gb", b as f64 / (1024.0 * 1024.0 * 1024.0))
    } else if b >= 1024 * 1024 {
        format!("{:.1}mb", b as f64 / (1024.0 * 1024.0))
    } else if b >= 1024 {
        format!("{:.1}kb", b as f64 / 1024.0)
    } else {
        format!("{b}b")
    }
}

fn text_table(headers: &[&str], rows: Vec<Vec<String>>, show_header: bool) -> Response {
    let mut widths: Vec<usize> = headers.iter().map(|h| h.len()).collect();
    for row in &rows {
        for (i, cell) in row.iter().enumerate() {
            if i < widths.len() {
                widths[i] = widths[i].max(cell.len());
            }
        }
    }

    let mut out = String::new();
    if show_header {
        for (i, h) in headers.iter().enumerate() {
            if i > 0 {
                out.push(' ');
            }
            out.push_str(&format!("{:<width$}", h, width = widths[i]));
        }
        out.push('\n');
    }
    for row in rows {
        for (i, cell) in row.iter().enumerate() {
            if i > 0 {
                out.push(' ');
            }
            out.push_str(&format!("{:<width$}", cell, width = widths[i]));
        }
        out.push('\n');
    }

    let mut resp = (StatusCode::OK, out).into_response();
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    resp
}

pub async fn cat_indices(
    State(state): State<AppState>,
    Query(params): Query<CatParams>,
) -> Result<Response, ApiError> {
    cat_indices_impl(state, None, params).await
}

pub async fn cat_indices_pattern(
    State(state): State<AppState>,
    Path(pattern): Path<String>,
    Query(params): Query<CatParams>,
) -> Result<Response, ApiError> {
    cat_indices_impl(state, Some(pattern), params).await
}

async fn cat_indices_impl(
    state: AppState,
    pattern: Option<String>,
    params: CatParams,
) -> Result<Response, ApiError> {
    let handles = state
        .engine
        .resolve_indices(pattern.as_deref().unwrap_or("_all"))?;
    let stats: Vec<_> = handles.iter().map(|h| h.stats()).collect();

    if params.is_json() {
        let arr: Vec<Value> = stats
            .iter()
            .map(|s| {
                json!({
                    "health": "green",
                    "status": "open",
                    "index": s.name,
                    "uuid": s.uuid,
                    "pri": s.number_of_shards.to_string(),
                    "rep": s.number_of_replicas.to_string(),
                    "docs.count": s.live_docs.to_string(),
                    "docs.deleted": s.deleted_docs.to_string(),
                    "store.size": format_bytes(s.disk_size_bytes),
                    "pri.store.size": format_bytes(s.disk_size_bytes)
                })
            })
            .collect();
        return Ok(es_ok(Value::Array(arr)));
    }

    let rows: Vec<Vec<String>> = stats
        .iter()
        .map(|s| {
            vec![
                "green".into(),
                "open".into(),
                s.name.clone(),
                s.uuid.clone(),
                s.number_of_shards.to_string(),
                s.number_of_replicas.to_string(),
                s.live_docs.to_string(),
                s.deleted_docs.to_string(),
                format_bytes(s.disk_size_bytes),
                format_bytes(s.disk_size_bytes),
            ]
        })
        .collect();
    Ok(text_table(
        &[
            "health",
            "status",
            "index",
            "uuid",
            "pri",
            "rep",
            "docs.count",
            "docs.deleted",
            "store.size",
            "pri.store.size",
        ],
        rows,
        params.show_header(),
    ))
}

pub async fn cat_health(
    State(state): State<AppState>,
    Query(params): Query<CatParams>,
) -> Result<Response, ApiError> {
    let stats = state.engine.all_index_stats();
    let total_shards: usize = stats.iter().map(|s| s.shards.len()).sum();
    let now = chrono::Utc::now();

    if params.is_json() {
        return Ok(es_ok(json!([{
            "epoch": now.timestamp().to_string(),
            "timestamp": now.format("%H:%M:%S").to_string(),
            "cluster": state.engine.config.cluster_name,
            "status": "green",
            "node.total": "1",
            "node.data": "1",
            "shards": total_shards.to_string(),
            "pri": total_shards.to_string(),
            "relo": "0",
            "init": "0",
            "unassign": "0"
        }])));
    }

    Ok(text_table(
        &[
            "epoch",
            "timestamp",
            "cluster",
            "status",
            "node.total",
            "node.data",
            "shards",
            "pri",
            "relo",
            "init",
            "unassign",
        ],
        vec![vec![
            now.timestamp().to_string(),
            now.format("%H:%M:%S").to_string(),
            state.engine.config.cluster_name.clone(),
            "green".into(),
            "1".into(),
            "1".into(),
            total_shards.to_string(),
            total_shards.to_string(),
            "0".into(),
            "0".into(),
            "0".into(),
        ]],
        params.show_header(),
    ))
}

pub async fn cat_shards(
    State(state): State<AppState>,
    Query(params): Query<CatParams>,
) -> Result<Response, ApiError> {
    cat_shards_impl(state, None, params).await
}

pub async fn cat_shards_pattern(
    State(state): State<AppState>,
    Path(pattern): Path<String>,
    Query(params): Query<CatParams>,
) -> Result<Response, ApiError> {
    cat_shards_impl(state, Some(pattern), params).await
}

async fn cat_shards_impl(
    state: AppState,
    pattern: Option<String>,
    params: CatParams,
) -> Result<Response, ApiError> {
    let handles = state
        .engine
        .resolve_indices(pattern.as_deref().unwrap_or("_all"))?;
    let node_name = &state.engine.config.node_name;

    if params.is_json() {
        let mut arr = Vec::new();
        for h in handles {
            for s in h.stats().shards {
                arr.push(json!({
                    "index": h.name,
                    "shard": s.shard_id.to_string(),
                    "prirep": "p",
                    "state": "STARTED",
                    "docs": s.live_docs.to_string(),
                    "store": format_bytes(s.disk_size_bytes),
                    "node": node_name
                }));
            }
        }
        return Ok(es_ok(Value::Array(arr)));
    }

    let mut rows = Vec::new();
    for h in handles {
        for s in h.stats().shards {
            rows.push(vec![
                h.name.clone(),
                s.shard_id.to_string(),
                "p".into(),
                "STARTED".into(),
                s.live_docs.to_string(),
                format_bytes(s.disk_size_bytes),
                node_name.clone(),
            ]);
        }
    }
    Ok(text_table(
        &["index", "shard", "prirep", "state", "docs", "store", "node"],
        rows,
        params.show_header(),
    ))
}

pub async fn cat_count(
    State(state): State<AppState>,
    Query(params): Query<CatParams>,
) -> Result<Response, ApiError> {
    cat_count_impl(state, None, params).await
}

pub async fn cat_count_pattern(
    State(state): State<AppState>,
    Path(pattern): Path<String>,
    Query(params): Query<CatParams>,
) -> Result<Response, ApiError> {
    cat_count_impl(state, Some(pattern), params).await
}

async fn cat_count_impl(
    state: AppState,
    pattern: Option<String>,
    params: CatParams,
) -> Result<Response, ApiError> {
    let handles = state
        .engine
        .resolve_indices(pattern.as_deref().unwrap_or("_all"))?;
    let total: u64 = handles.iter().map(|h| h.stats().live_docs).sum();
    let now = chrono::Utc::now();

    if params.is_json() {
        return Ok(es_ok(json!([{
            "epoch": now.timestamp().to_string(),
            "timestamp": now.format("%H:%M:%S").to_string(),
            "count": total.to_string()
        }])));
    }
    Ok(text_table(
        &["epoch", "timestamp", "count"],
        vec![vec![
            now.timestamp().to_string(),
            now.format("%H:%M:%S").to_string(),
            total.to_string(),
        ]],
        params.show_header(),
    ))
}

pub async fn cat_aliases(
    State(state): State<AppState>,
    Query(params): Query<CatParams>,
) -> Result<Response, ApiError> {
    let stats = state.engine.all_index_stats();
    if params.is_json() {
        let mut arr = Vec::new();
        for s in stats {
            for a in s.aliases {
                arr.push(json!({ "alias": a, "index": s.name }));
            }
        }
        return Ok(es_ok(Value::Array(arr)));
    }
    let mut rows = Vec::new();
    for s in stats {
        for a in s.aliases {
            rows.push(vec![a, s.name.clone()]);
        }
    }
    Ok(text_table(&["alias", "index"], rows, params.show_header()))
}

pub async fn cat_nodes(
    State(state): State<AppState>,
    Query(params): Query<CatParams>,
) -> Result<Response, ApiError> {
    let nodes = state.coord.cluster_nodes();
    let leader_id = state.coord.current_leader_id();
    if params.is_json() {
        let arr: Vec<Value> = nodes
            .iter()
            .map(|n| {
                json!({
                    "ip": n.http_addr,
                    "node.role": n.roles.join(","),
                    "master": if leader_id == Some(n.node_id) { "*" } else { "-" },
                    "name": n.node_name
                })
            })
            .collect();
        return Ok(es_ok(Value::Array(arr)));
    }
    let rows: Vec<Vec<String>> = nodes
        .iter()
        .map(|n| {
            vec![
                n.http_addr.clone(),
                n.roles.join(","),
                if leader_id == Some(n.node_id) {
                    "*".into()
                } else {
                    "-".into()
                },
                n.node_name.clone(),
            ]
        })
        .collect();
    Ok(text_table(
        &["ip", "node.role", "master", "name"],
        rows,
        params.show_header(),
    ))
}
