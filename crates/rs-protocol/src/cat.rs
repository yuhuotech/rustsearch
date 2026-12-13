use crate::state::{ApiError, AppState, es_ok};
use axum::extract::{Path, Query, State};
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use serde_json::{Map, Value};
use std::cmp::Ordering;

#[derive(Debug, Deserialize, Default)]
pub struct CatParams {
    pub format: Option<String>,
    pub v: Option<String>,
    pub h: Option<String>,
    pub s: Option<String>,
}

impl CatParams {
    fn is_json(&self) -> bool {
        self.format
            .as_deref()
            .map(|f| f.eq_ignore_ascii_case("json"))
            .unwrap_or(false)
    }

    fn show_header(&self) -> bool {
        match self.v.as_deref() {
            None => false,
            Some(v) => {
                let t = v.trim();
                t.is_empty() || !(t.eq_ignore_ascii_case("false") || t == "0")
            }
        }
    }
}

fn parse_cat_sortable_number(s: &str) -> Option<f64> {
    let t = s.trim();
    if t.is_empty() {
        return None;
    }
    if let Ok(n) = t.parse::<f64>() {
        if n.is_finite() {
            return Some(n);
        }
        return None;
    }
    let lower = t.to_ascii_lowercase();
    for (suffix, mult) in [
        ("tb", 1024.0_f64.powi(4)),
        ("gb", 1024.0_f64.powi(3)),
        ("mb", 1024.0_f64.powi(2)),
        ("kb", 1024.0_f64),
        ("ms", 1.0),
        ("b", 1.0),
        ("s", 1_000.0),
        ("m", 60_000.0),
        ("h", 3_600_000.0),
    ] {
        if let Some(num_str) = lower.strip_suffix(suffix) {
            if let Ok(n) = num_str.parse::<f64>() {
                if n.is_finite() {
                    return Some(n * mult);
                }
            }
            return None;
        }
    }
    None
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

/// Unified `_cat/*` renderer supporting `?s=col[:asc|desc],...` sorting, `?h=col1,col2` projection,
/// `?format=json` JSON array output, and aligned plain-text table output (`?v`).
fn render_cat_table(all_headers: &[&str], mut rows: Vec<Vec<String>>, params: &CatParams) -> Response {
    // 1. Apply `?s=` multi-column sorting
    if let Some(sort_spec) = &params.s {
        let sort_keys: Vec<(usize, bool)> = sort_spec
            .split(',')
            .filter_map(|part| {
                let t = part.trim();
                if t.is_empty() {
                    return None;
                }
                let (col, desc) = match t.split_once(':') {
                    Some((c, o)) => (c.trim(), o.trim().eq_ignore_ascii_case("desc")),
                    None => (t, false),
                };
                let idx = all_headers
                    .iter()
                    .position(|h| h.eq_ignore_ascii_case(col))?;
                Some((idx, desc))
            })
            .collect();
        if !sort_keys.is_empty() {
            rows.sort_by(|a, b| {
                for &(idx, desc) in &sort_keys {
                    let av = a.get(idx).map(|s| s.as_str()).unwrap_or("");
                    let bv = b.get(idx).map(|s| s.as_str()).unwrap_or("");
                    let ord = match (parse_cat_sortable_number(av), parse_cat_sortable_number(bv)) {
                        (Some(an), Some(bn)) => an.total_cmp(&bn),
                        _ => av.cmp(bv),
                    };
                    if ord != Ordering::Equal {
                        return if desc { ord.reverse() } else { ord };
                    }
                }
                Ordering::Equal
            });
        }
    }

    // 2. Apply `?h=` column projection
    let selected_indices: Vec<usize> = if let Some(h_spec) = &params.h {
        let idxs: Vec<usize> = h_spec
            .split(',')
            .filter_map(|col| {
                let c = col.trim();
                all_headers.iter().position(|h| h.eq_ignore_ascii_case(c))
            })
            .collect();
        if idxs.is_empty() {
            (0..all_headers.len()).collect()
        } else {
            idxs
        }
    } else {
        (0..all_headers.len()).collect()
    };

    let headers: Vec<&str> = selected_indices.iter().map(|&i| all_headers[i]).collect();

    if params.is_json() {
        let arr: Vec<Value> = rows
            .into_iter()
            .map(|row| {
                let mut m = Map::new();
                for (&h, &idx) in headers.iter().zip(selected_indices.iter()) {
                    m.insert(
                        h.to_string(),
                        Value::String(row.get(idx).cloned().unwrap_or_default()),
                    );
                }
                Value::Object(m)
            })
            .collect();
        return es_ok(Value::Array(arr));
    }

    let proj_rows: Vec<Vec<String>> = rows
        .into_iter()
        .map(|row| {
            selected_indices
                .iter()
                .map(|&i| row.get(i).cloned().unwrap_or_default())
                .collect()
        })
        .collect();

    let mut widths: Vec<usize> = headers.iter().map(|h| h.chars().count()).collect();
    for row in &proj_rows {
        for (i, cell) in row.iter().enumerate() {
            if i < widths.len() {
                widths[i] = widths[i].max(cell.chars().count());
            }
        }
    }

    let mut out = String::new();
    if params.show_header() {
        for (i, h) in headers.iter().enumerate() {
            if i > 0 {
                out.push(' ');
            }
            let pad = widths[i].saturating_sub(h.chars().count());
            out.push_str(h);
            for _ in 0..pad {
                out.push(' ');
            }
        }
        out.push('\n');
    }
    for row in proj_rows {
        for (i, cell) in row.iter().enumerate() {
            if i > 0 {
                out.push(' ');
            }
            let pad = widths[i].saturating_sub(cell.chars().count());
            out.push_str(cell);
            for _ in 0..pad {
                out.push(' ');
            }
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
        .resolve_indices_including_closed(pattern.as_deref().unwrap_or("_all"))?;
    let rows: Vec<Vec<String>> = handles
        .iter()
        .map(|h| {
            let s = h.stats();
            let status = if h.settings.read().closed { "close" } else { "open" };
            vec![
                "green".into(),
                status.into(),
                s.name,
                s.uuid,
                s.number_of_shards.to_string(),
                s.number_of_replicas.to_string(),
                s.live_docs.to_string(),
                s.deleted_docs.to_string(),
                format_bytes(s.disk_size_bytes),
                format_bytes(s.disk_size_bytes),
            ]
        })
        .collect();
    Ok(render_cat_table(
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
        &params,
    ))
}

pub async fn cat_health(
    State(state): State<AppState>,
    Query(params): Query<CatParams>,
) -> Result<Response, ApiError> {
    let summary = crate::handlers::compute_cluster_health_summary(&state, None)?;
    let now = chrono::Utc::now();

    Ok(render_cat_table(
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
            summary.status.into(),
            summary.node_count.to_string(),
            summary.live_data_nodes.to_string(),
            summary.active_shards.to_string(),
            summary.active_primary_shards.to_string(),
            "0".into(),
            "0".into(),
            summary.unassigned_shards.to_string(),
        ]],
        &params,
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
    let sm = state.coord.store.state_snapshot();
    let dead = state.coord.unreachable_nodes.read().clone();
    let node_name = &state.engine.config.node_name;
    let mut rows = Vec::new();
    for h in handles {
        for s in h.stats().shards {
            let assign = sm
                .shard_routing
                .get(&h.name)
                .and_then(|m| m.get(&s.shard_id));
            let p_name = assign
                .and_then(|a| sm.nodes.get(&a.primary_node))
                .map(|d| d.node_name.as_str())
                .unwrap_or(node_name.as_str());
            let p_state = if assign.map(|a| dead.contains(&a.primary_node)).unwrap_or(false) {
                "UNASSIGNED"
            } else {
                "STARTED"
            };
            rows.push(vec![
                h.name.clone(),
                s.shard_id.to_string(),
                "p".into(),
                p_state.into(),
                s.live_docs.to_string(),
                format_bytes(s.disk_size_bytes),
                p_name.to_string(),
            ]);
            if let Some(a) = assign {
                for &rep_nid in &a.replica_nodes {
                    let r_name = sm
                        .nodes
                        .get(&rep_nid)
                        .map(|d| d.node_name.as_str())
                        .unwrap_or("");
                    let r_state = if dead.contains(&rep_nid) {
                        "UNASSIGNED"
                    } else {
                        "STARTED"
                    };
                    rows.push(vec![
                        h.name.clone(),
                        s.shard_id.to_string(),
                        "r".into(),
                        r_state.into(),
                        s.live_docs.to_string(),
                        format_bytes(s.disk_size_bytes),
                        r_name.to_string(),
                    ]);
                }
            }
        }
    }
    Ok(render_cat_table(
        &["index", "shard", "prirep", "state", "docs", "store", "node"],
        rows,
        &params,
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
    Ok(render_cat_table(
        &["epoch", "timestamp", "count"],
        vec![vec![
            now.timestamp().to_string(),
            now.format("%H:%M:%S").to_string(),
            total.to_string(),
        ]],
        &params,
    ))
}

pub async fn cat_aliases(
    State(state): State<AppState>,
    Query(params): Query<CatParams>,
) -> Result<Response, ApiError> {
    let stats = state.engine.all_index_stats();
    let mut rows = Vec::new();
    for s in stats {
        for a in s.aliases {
            rows.push(vec![a, s.name.clone(), "-".into(), "-".into(), "-".into()]);
        }
    }
    Ok(render_cat_table(
        &["alias", "index", "filter", "routing.index", "routing.search"],
        rows,
        &params,
    ))
}

pub async fn cat_nodes(
    State(state): State<AppState>,
    Query(params): Query<CatParams>,
) -> Result<Response, ApiError> {
    let nodes = state.coord.cluster_nodes();
    let leader_id = state.coord.current_leader_id();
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
    Ok(render_cat_table(
        &["ip", "node.role", "master", "name"],
        rows,
        &params,
    ))
}

pub async fn cat_master(
    State(state): State<AppState>,
    Query(params): Query<CatParams>,
) -> Result<Response, ApiError> {
    let nodes = state.coord.cluster_nodes();
    let leader_id = state.coord.current_leader_id().unwrap_or(state.coord.node_id);
    let master = nodes
        .iter()
        .find(|n| n.node_id == leader_id)
        .unwrap_or(&state.coord.self_desc);
    Ok(render_cat_table(
        &["id", "host", "ip", "node"],
        vec![vec![
            format!("node-{}", master.node_id),
            master.http_addr.clone(),
            master.http_addr.clone(),
            master.node_name.clone(),
        ]],
        &params,
    ))
}

pub async fn cat_allocation(
    State(state): State<AppState>,
    Query(params): Query<CatParams>,
) -> Result<Response, ApiError> {
    let nodes = state.coord.cluster_nodes();
    let sm = state.coord.store.state_snapshot();
    let stats = state.engine.all_index_stats();
    let total_disk: u64 = stats.iter().map(|s| s.disk_size_bytes).sum();
    let mut rows = Vec::new();
    for n in nodes {
        let mut shard_cnt = 0usize;
        for smap in sm.shard_routing.values() {
            for a in smap.values() {
                if a.primary_node == n.node_id || a.replica_nodes.contains(&n.node_id) {
                    shard_cnt += 1;
                }
            }
        }
        if shard_cnt == 0 && n.node_id == state.coord.node_id {
            shard_cnt = stats.iter().map(|s| s.shards.len()).sum();
        }
        rows.push(vec![
            shard_cnt.to_string(),
            format_bytes(total_disk),
            "0b".into(),
            "0b".into(),
            "0b".into(),
            "0".into(),
            n.http_addr.clone(),
            n.http_addr.clone(),
            n.node_name.clone(),
        ]);
    }
    Ok(render_cat_table(
        &[
            "shards",
            "disk.indices",
            "disk.used",
            "disk.avail",
            "disk.total",
            "disk.percent",
            "host",
            "ip",
            "node",
        ],
        rows,
        &params,
    ))
}

pub async fn cat_segments(
    State(state): State<AppState>,
    Query(params): Query<CatParams>,
) -> Result<Response, ApiError> {
    cat_segments_impl(state, None, params).await
}

pub async fn cat_segments_pattern(
    State(state): State<AppState>,
    Path(pattern): Path<String>,
    Query(params): Query<CatParams>,
) -> Result<Response, ApiError> {
    cat_segments_impl(state, Some(pattern), params).await
}

async fn cat_segments_impl(
    state: AppState,
    pattern: Option<String>,
    params: CatParams,
) -> Result<Response, ApiError> {
    let handles = state
        .engine
        .resolve_indices(pattern.as_deref().unwrap_or("_all"))?;
    let mut rows = Vec::new();
    for h in handles {
        for sh in &h.shards {
            for seg in sh.segments_snapshot().iter() {
                let del = seg.deleted_bitmap_clone().len();
                let live = (seg.doc_count as u64).saturating_sub(del);
                let sz = std::fs::metadata(&seg.path).map(|m| m.len()).unwrap_or(0);
                rows.push(vec![
                    h.name.clone(),
                    sh.shard_id.to_string(),
                    "p".into(),
                    state.coord.self_desc.http_addr.clone(),
                    format!("seg_{:016x}", seg.segment_id),
                    seg.segment_id.to_string(),
                    live.to_string(),
                    del.to_string(),
                    format_bytes(sz),
                    if seg.is_cold_archived.load(std::sync::atomic::Ordering::Relaxed) {
                        "cold".into()
                    } else {
                        "hot".into()
                    },
                ]);
            }
        }
    }
    Ok(render_cat_table(
        &[
            "index",
            "shard",
            "prirep",
            "ip",
            "segment",
            "generation",
            "docs.count",
            "docs.deleted",
            "size",
            "tier",
        ],
        rows,
        &params,
    ))
}

pub async fn cat_recovery(
    State(state): State<AppState>,
    Query(params): Query<CatParams>,
) -> Result<Response, ApiError> {
    cat_recovery_impl(state, None, params).await
}

pub async fn cat_recovery_pattern(
    State(state): State<AppState>,
    Path(pattern): Path<String>,
    Query(params): Query<CatParams>,
) -> Result<Response, ApiError> {
    cat_recovery_impl(state, Some(pattern), params).await
}

async fn cat_recovery_impl(
    state: AppState,
    pattern: Option<String>,
    params: CatParams,
) -> Result<Response, ApiError> {
    let handles = state
        .engine
        .resolve_indices(pattern.as_deref().unwrap_or("_all"))?;
    let mut rows = Vec::new();
    for h in handles {
        for sh in &h.shards {
            let st = sh.stats();
            rows.push(vec![
                h.name.clone(),
                sh.shard_id.to_string(),
                "1ms".into(),
                "existing_store".into(),
                "done".into(),
                state.coord.self_desc.node_name.clone(),
                state.coord.self_desc.node_name.clone(),
                st.segment_count.to_string(),
                "100.0%".into(),
                format_bytes(st.disk_size_bytes),
                "100.0%".into(),
            ]);
        }
    }
    Ok(render_cat_table(
        &[
            "index",
            "shard",
            "time",
            "type",
            "stage",
            "source_node",
            "target_node",
            "files",
            "files_percent",
            "bytes",
            "bytes_percent",
        ],
        rows,
        &params,
    ))
}

pub async fn cat_templates(
    State(state): State<AppState>,
    Query(params): Query<CatParams>,
) -> Result<Response, ApiError> {
    cat_templates_impl(state, None, params).await
}

pub async fn cat_templates_pattern(
    State(state): State<AppState>,
    Path(pattern): Path<String>,
    Query(params): Query<CatParams>,
) -> Result<Response, ApiError> {
    cat_templates_impl(state, Some(pattern), params).await
}

async fn cat_templates_impl(
    state: AppState,
    pattern: Option<String>,
    params: CatParams,
) -> Result<Response, ApiError> {
    let rows: Vec<Vec<String>> = state
        .engine
        .list_index_templates()
        .into_iter()
        .filter(|t| {
            pattern
                .as_deref()
                .map(|p| rs_storage::wildcard_match(p, &t.name))
                .unwrap_or(true)
        })
        .map(|t| {
            vec![
                t.name,
                format!("[{}]", t.index_patterns.join(", ")),
                t.priority.to_string(),
                t.composed_of.join(","),
            ]
        })
        .collect();
    Ok(render_cat_table(
        &["name", "index_patterns", "order", "composed_of"],
        rows,
        &params,
    ))
}

pub async fn cat_tasks(
    State(state): State<AppState>,
    Query(params): Query<CatParams>,
) -> Result<Response, ApiError> {
    let tasks = state.coord.tasks.list_tasks(true);
    let rows: Vec<Vec<String>> = tasks
        .into_iter()
        .map(|t| {
            vec![
                t.action.clone(),
                t.id.clone(),
                "-".into(),
                "transport".into(),
                t.start_time_in_millis.to_string(),
                format!("{}ms", t.running_time_in_nanos() / 1_000_000),
                state.coord.self_desc.http_addr.clone(),
                t.node.clone(),
            ]
        })
        .collect();
    Ok(render_cat_table(
        &[
            "action",
            "task_id",
            "parent_task_id",
            "type",
            "start_time",
            "running_time",
            "ip",
            "node",
        ],
        rows,
        &params,
    ))
}

pub async fn cat_thread_pool(
    State(state): State<AppState>,
    Query(params): Query<CatParams>,
) -> Result<Response, ApiError> {
    let cores = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4);
    let node = &state.coord.self_desc.node_name;
    let pools = ["search", "write", "get", "analyze", "force_merge", "refresh", "management"];
    let rows: Vec<Vec<String>> = pools
        .iter()
        .map(|p| {
            vec![
                node.clone(),
                (*p).into(),
                "0".into(),
                "0".into(),
                "0".into(),
                cores.to_string(),
            ]
        })
        .collect();
    Ok(render_cat_table(
        &["node_name", "name", "active", "queue", "rejected", "size"],
        rows,
        &params,
    ))
}

pub async fn cat_fielddata(
    State(state): State<AppState>,
    Query(params): Query<CatParams>,
) -> Result<Response, ApiError> {
    cat_fielddata_impl(state, None, params).await
}

pub async fn cat_fielddata_fields(
    State(state): State<AppState>,
    Path(fields): Path<String>,
    Query(params): Query<CatParams>,
) -> Result<Response, ApiError> {
    cat_fielddata_impl(state, Some(fields), params).await
}

async fn cat_fielddata_impl(
    state: AppState,
    fields_filter: Option<String>,
    params: CatParams,
) -> Result<Response, ApiError> {
    let filter_list: Vec<&str> = fields_filter
        .as_deref()
        .map(|s| s.split(',').map(|x| x.trim()).collect())
        .unwrap_or_default();
    let mut rows = Vec::new();
    let handles = state.engine.resolve_indices("_all").unwrap_or_default();
    let mut seen_fields = std::collections::BTreeSet::new();
    for h in handles {
        for f in h.mapping.read().flattened_field_types().keys() {
            if filter_list.is_empty() || filter_list.iter().any(|p| rs_storage::wildcard_match(p, f)) {
                seen_fields.insert(f.clone());
            }
        }
    }
    for f in seen_fields {
        rows.push(vec![
            format!("node-{}", state.coord.node_id),
            state.coord.self_desc.http_addr.clone(),
            state.coord.self_desc.http_addr.clone(),
            state.coord.self_desc.node_name.clone(),
            f,
            "0b".into(),
        ]);
    }
    Ok(render_cat_table(
        &["id", "host", "ip", "node", "field", "size"],
        rows,
        &params,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_cat_table_numeric_byte_sort_v_false_and_utf8_widths() {
        let params = CatParams {
            format: Some("json".into()),
            v: Some("false".into()),
            h: None,
            s: Some("store.size:asc".into()),
        };
        assert!(!params.show_header(), "v=false must hide header");

        let rows = vec![
            vec!["big".into(), "2.0mb".into()],
            vec!["small".into(), "900b".into()],
            vec!["mid".into(), "10.0kb".into()],
        ];
        let resp = render_cat_table(&["index", "store.size"], rows, &params);
        let bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let arr: Vec<Value> = serde_json::from_slice(&bytes).unwrap();
        let order: Vec<&str> = arr.iter().map(|v| v["index"].as_str().unwrap()).collect();
        assert_eq!(order, vec!["small", "mid", "big"]);

        // Plain-text UTF-8 alignment uses char count, not byte length
        let txt_params = CatParams {
            format: None,
            v: Some("true".into()),
            h: None,
            s: None,
        };
        let utf8_resp = render_cat_table(
            &["name", "val"],
            vec![vec!["日志".into(), "1".into()], vec!["abcd".into(), "2".into()]],
            &txt_params,
        );
        let txt = String::from_utf8(
            axum::body::to_bytes(utf8_resp.into_body(), 1024 * 1024)
                .await
                .unwrap()
                .to_vec(),
        )
        .unwrap();
        let lines: Vec<&str> = txt.lines().collect();
        assert_eq!(lines[0].chars().count(), lines[1].chars().count());
    }
}

#[cfg(test)]
#[path = "cat_tests.rs"]
mod cat_tests;
