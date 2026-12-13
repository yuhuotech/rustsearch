pub mod advanced;
pub mod bulk;
pub mod cat;
pub mod filter_path;
pub mod handlers;
pub mod state;

#[cfg(test)]
#[path = "test_support_tests.rs"]
pub(crate) mod test_support;

#[cfg(test)]
#[path = "lib_tests.rs"]
mod lib_tests;

use axum::Router;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{HeaderName, HeaderValue, Method, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::Response;
use axum::routing::{delete, get, head, post, put};
use rs_security::ActionPrivilege;
pub use state::AppState;

static X_ELASTIC_PRODUCT: HeaderName = HeaderName::from_static("x-elastic-product");
static X_ENGINE_HEADER: HeaderName = HeaderName::from_static("x-rustsearch-engine");

/// Injects mandatory ES 8.x client handshake headers (`X-Elastic-Product: Elasticsearch`),
/// negotiates `application/vnd.elasticsearch+json; compatible-with=8`, and applies global `?filter_path=` JSON pruning.
pub async fn es_headers_middleware(req: Request, next: Next) -> Response {
    let wants_vnd = req
        .headers()
        .get(header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.contains("application/vnd.elasticsearch+json"))
        .unwrap_or(false);

    let filter_path_expr: Option<String> = req.uri().query().and_then(extract_filter_path_query);
    let is_ui = req.uri().path().starts_with("/_ui");
    let mut resp = next.run(req).await;

    if !is_ui {
        // Apply global `?filter_path=` pruning on JSON responses when requested
        if let Some(fp) = filter_path_expr {
            let is_json = resp
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .map(|s| s.contains("json"))
                .unwrap_or(false);
            if is_json {
                let (mut parts, body) = resp.into_parts();
                if let Ok(bytes) = axum::body::to_bytes(body, 64 * 1024 * 1024).await {
                    if let Ok(val) = serde_json::from_slice::<serde_json::Value>(&bytes) {
                        let filtered = filter_path::apply_filter_path(val, &fp);
                        let new_bytes = serde_json::to_vec(&filtered).unwrap_or_default();
                        parts.headers.remove(header::CONTENT_LENGTH);
                        resp = Response::from_parts(parts, Body::from(new_bytes));
                    } else {
                        resp = Response::from_parts(parts, Body::from(bytes));
                    }
                } else {
                    resp = state::es_json(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        serde_json::json!({
                            "error": {
                                "type": "internal_server_error",
                                "reason": "response exceeded filter_path buffering limit (64 MiB)"
                            },
                            "status": 500
                        }),
                    );
                }
            }
        }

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

fn percent_decode_query_value(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            let h1 = (bytes[i + 1] as char).to_digit(16);
            let h2 = (bytes[i + 2] as char).to_digit(16);
            if let (Some(a), Some(b)) = (h1, h2) {
                out.push(((a << 4) | b) as u8);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn extract_filter_path_query(query: &str) -> Option<String> {
    for pair in query.split('&') {
        if let Some((k, v)) = pair.split_once('=') {
            if k == "filter_path" && !v.is_empty() {
                return Some(percent_decode_query_value(v));
            }
        }
    }
    None
}

/// Optional RBAC authentication, DLS/FLS principal injection & audit logging middleware (active when `--security-enabled`).
pub async fn security_auth_middleware(
    State(state): State<AppState>,
    mut req: Request,
    next: Next,
) -> Response {
    if !state.security.enabled {
        return next.run(req).await;
    }
    let path = req.uri().path().to_string();
    let method_str = req.method().as_str().to_string();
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
        Err(reason) => {
            state
                .security
                .record_audit("authentication_failed", "anonymous", &method_str, &path, false, reason);
            return state::es_security_error(StatusCode::UNAUTHORIZED, reason);
        }
    };

    // Any authenticated principal may inspect their own identity.
    if path == "/_security/_authenticate" {
        state.security.record_audit(
            "access_granted",
            &principal.username,
            &method_str,
            &path,
            true,
            "ok",
        );
        req.extensions_mut().insert(principal);
        return next.run(req).await;
    }

    let (index_target, privilege, defer_to_handler) =
        classify_request_privilege(req.method(), &path);
    let authorized = if defer_to_handler {
        true
    } else if let Some(ref target) = index_target {
        state
            .ensure_index_action(Some(&principal), target, privilege)
            .is_ok()
    } else {
        state.security.authorize(&principal, None, privilege)
    };
    if !authorized {
        let msg = format!(
            "action [{:?}] is unauthorized for user [{}] with roles {:?}",
            privilege, principal.username, principal.roles
        );
        state
            .security
            .record_audit("access_denied", &principal.username, &method_str, &path, false, &msg);
        return state::es_security_error(StatusCode::FORBIDDEN, &msg);
    }

    state.security.record_audit(
        "access_granted",
        &principal.username,
        &method_str,
        &path,
        true,
        "ok",
    );
    req.extensions_mut().insert(principal);
    next.run(req).await
}

/// Returns `(index_target, required_privilege, defer_index_auth_to_handler)`.
/// When `defer_index_auth_to_handler` is true, the middleware enforces authentication and the
/// handler validates per-target index privileges and/or resource ownership.
fn classify_request_privilege(
    method: &Method,
    path: &str,
) -> (Option<String>, ActionPrivilege, bool) {
    if path == "/_ui/api/security" || path.starts_with("/_ui/api/security/") {
        return (None, ActionPrivilege::ClusterAdmin, false);
    }
    if path.starts_with("/_security") {
        return (None, ActionPrivilege::ClusterAdmin, false);
    }
    if path.starts_with("/_snapshot") || path.starts_with("/_ilm") {
        let p = if matches!(*method, Method::GET | Method::HEAD) {
            ActionPrivilege::Read
        } else {
            ActionPrivilege::ClusterAdmin
        };
        return (None, p, false);
    }

    // Global data/session endpoints whose target indices or resource owners are checked in handlers.
    if matches!(
        path,
        "/_bulk"
            | "/_mget"
            | "/_msearch"
            | "/_search"
            | "/_count"
            | "/_async_search"
            | "/_reindex"
            | "/_pit"
            | "/_tasks"
    ) || path.starts_with("/_search/scroll")
        || path.starts_with("/_async_search/")
        || (path.starts_with("/_tasks/") && !path.ends_with("/_cancel"))
    {
        return (None, ActionPrivilege::Read, true);
    }

    // Cluster-wide mutating admin endpoints must always require ClusterAdmin (cluster: manage/all).
    if path.starts_with("/_cluster/")
        || path.starts_with("/_aliases")
        || path.starts_with("/_data_stream")
        || path.starts_with("/_index_template")
        || path.starts_with("/_component_template")
        || path.starts_with("/_template")
        || path.starts_with("/_ingest/pipeline")
        || path.starts_with("/_scripts")
        || path.starts_with("/_tasks/")
        || matches!(
            path,
            "/_forcemerge" | "/_refresh" | "/_flush" | "/_cache/clear"
        )
    {
        let p = if matches!(*method, Method::GET | Method::HEAD)
            || path == "/_cluster/allocation/explain"
        {
            ActionPrivilege::Read
        } else {
            ActionPrivilege::ClusterAdmin
        };
        return (None, p, false);
    }

    let trimmed = path.trim_start_matches('/');
    let first_seg = trimmed.split('/').next().unwrap_or("");
    let index_target = if first_seg.is_empty()
        || first_seg
            .split(',')
            .all(|seg| seg.starts_with('_') && seg != "_all")
    {
        None
    } else {
        Some(first_seg.to_string())
    };

    let is_read_endpoint = matches!(*method, Method::GET | Method::HEAD)
        || path.ends_with("/_search")
        || path.ends_with("/_msearch")
        || path.ends_with("/_async_search")
        || path.ends_with("/_count")
        || path.ends_with("/_mget")
        || path.ends_with("/_pit")
        || path.ends_with("/_validate/query")
        || path.ends_with("/_analyze")
        || path.contains("/_explain/")
        || path.starts_with("/_search/scroll");

    let is_manage_endpoint = index_target.is_some()
        && ((*method == Method::DELETE && !path.contains("/_doc/"))
            || path.ends_with("/_close")
            || path.ends_with("/_open")
            || path.ends_with("/_forcemerge")
            || path.ends_with("/_cache/clear")
            || path.contains("/_clone/")
            || path.contains("/_shrink/")
            || path.contains("/_split/")
            || path.contains("/_rollover")
            || (!matches!(*method, Method::GET | Method::HEAD)
                && (path.ends_with("/_mapping")
                    || path.ends_with("/_settings")
                    || path.contains("/_alias/")
                    || path.contains("/_aliases/"))));

    let priv_level = if is_read_endpoint {
        ActionPrivilege::Read
    } else if is_manage_endpoint {
        ActionPrivilege::Manage
    } else {
        ActionPrivilege::Write
    };

    // Only defer global wildcard (`*`/`_all`) checks to handlers that explicitly filter
    // readable indices via `resolve_authorized_read_pattern`. Metadata endpoints like
    // `GET /*/_mapping`, `GET /*/_settings`, and `GET /*/_stats` must NEVER bypass RBAC here.
    let handler_filters_wildcard_read = path.ends_with("/_search")
        || path.ends_with("/_msearch")
        || path.ends_with("/_async_search")
        || path.ends_with("/_count")
        || path.ends_with("/_pit");
    let defer_wildcard_read = handler_filters_wildcard_read
        && index_target
            .as_deref()
            .map(|t| t == "_all" || t == "*")
            .unwrap_or(false);

    (index_target, priv_level, defer_wildcard_read)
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
        .route(
            "/_cluster/settings",
            get(advanced::get_cluster_settings).put(advanced::put_cluster_settings),
        )
        .route(
            "/_cluster/allocation/explain",
            get(advanced::cluster_allocation_explain).post(advanced::cluster_allocation_explain),
        )
        .route("/_cluster/reroute", post(advanced::cluster_reroute))
        .route("/_nodes", get(handlers::nodes_info))
        .route("/_nodes/stats", get(handlers::nodes_info))
        // _cat APIs (full suite with ?h=, ?s=, ?format=json, ?v)
        .route("/_cat/indices", get(cat::cat_indices))
        .route("/_cat/indices/{index}", get(cat::cat_indices_pattern))
        .route("/_cat/health", get(cat::cat_health))
        .route("/_cat/shards", get(cat::cat_shards))
        .route("/_cat/shards/{index}", get(cat::cat_shards_pattern))
        .route("/_cat/count", get(cat::cat_count))
        .route("/_cat/count/{index}", get(cat::cat_count_pattern))
        .route("/_cat/aliases", get(cat::cat_aliases))
        .route("/_cat/nodes", get(cat::cat_nodes))
        .route("/_cat/master", get(cat::cat_master))
        .route("/_cat/allocation", get(cat::cat_allocation))
        .route("/_cat/segments", get(cat::cat_segments))
        .route("/_cat/segments/{index}", get(cat::cat_segments_pattern))
        .route("/_cat/recovery", get(cat::cat_recovery))
        .route("/_cat/recovery/{index}", get(cat::cat_recovery_pattern))
        .route("/_cat/templates", get(cat::cat_templates))
        .route("/_cat/templates/{name}", get(cat::cat_templates_pattern))
        .route("/_cat/tasks", get(cat::cat_tasks))
        .route("/_cat/thread_pool", get(cat::cat_thread_pool))
        .route("/_cat/fielddata", get(cat::cat_fielddata))
        .route("/_cat/fielddata/{fields}", get(cat::cat_fielddata_fields))
        // Global Bulk / Search / Async Search / Scroll / PIT / MSearch / MGet / Count / Reindex / Analysis / Ops
        .route("/_bulk", post(bulk::bulk_root).put(bulk::bulk_root))
        .route("/_search", get(handlers::search_root).post(handlers::search_root))
        .route("/_async_search", post(advanced::async_search_root))
        .route(
            "/_async_search/{id}",
            get(advanced::get_async_search).delete(advanced::delete_async_search),
        )
        .route("/_async_search/status/{id}", get(advanced::async_search_status))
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
        .route("/_stats", get(handlers::index_stats_all))
        .route("/_stats/{metrics}", get(handlers::index_stats_all_metrics))
        .route("/_segments", get(handlers::segments_all))
        .route("/_recovery", get(handlers::recovery_all))
        .route("/_field_caps", get(handlers::field_caps_all).post(handlers::field_caps_all))
        .route("/_cache/clear", post(handlers::cache_clear_all))
        .route("/_resolve/index/{name}", get(handlers::resolve_index))
        .route("/_validate/query", get(handlers::validate_query_all).post(handlers::validate_query_all))
        .route("/_analyze", get(handlers::analyze_global).post(handlers::analyze_global))
        .route("/_tasks", get(advanced::list_tasks))
        .route("/_tasks/{id}", get(advanced::get_task))
        .route("/_tasks/{id}/_cancel", post(advanced::cancel_task))
        .route("/_aliases", post(handlers::post_aliases).get(handlers::get_aliases_all))
        .route("/_alias", get(handlers::get_aliases_all))
        .route("/_mapping", get(handlers::get_mapping_all))
        .route("/_settings", get(handlers::get_settings_all))
        // Stored Scripts
        .route(
            "/_scripts/{id}",
            put(advanced::put_script)
                .post(advanced::put_script)
                .get(advanced::get_script)
                .delete(advanced::delete_script),
        )
        // Data Streams
        .route("/_data_stream", get(advanced::get_data_streams_all))
        .route(
            "/_data_stream/{name}",
            put(advanced::put_data_stream)
                .get(advanced::get_data_stream)
                .delete(advanced::delete_data_stream),
        )
        .route("/_data_stream/{name}/_rollover", post(advanced::rollover_data_stream))
        // Component Templates, Index Templates & Legacy Templates
        .route("/_component_template", get(advanced::get_component_templates_all))
        .route(
            "/_component_template/{name}",
            put(advanced::put_component_template)
                .post(advanced::put_component_template)
                .get(advanced::get_component_template)
                .delete(advanced::delete_component_template),
        )
        .route("/_index_template", get(advanced::get_index_templates_all))
        .route(
            "/_index_template/{name}",
            put(advanced::put_index_template)
                .post(advanced::put_index_template)
                .get(advanced::get_index_template)
                .delete(advanced::delete_index_template),
        )
        .route("/_template", get(advanced::get_legacy_templates_all))
        .route(
            "/_template/{name}",
            put(advanced::put_index_template)
                .post(advanced::put_index_template)
                .get(advanced::get_legacy_template)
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
        // ILM Lifecycle Policies & Operations
        .route("/_ilm/status", get(advanced::ilm_status))
        .route("/_ilm/start", post(advanced::ilm_start))
        .route("/_ilm/stop", post(advanced::ilm_stop))
        .route("/_ilm/explain", get(advanced::ilm_explain_all))
        .route("/_ilm/move/{index}", post(advanced::ilm_move))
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
                .get(advanced::get_snapshot_repo_single)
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
        // Security RBAC, DLS/FLS, Password Change, Role Mappings, API Keys & Audit Log
        .route("/_security/_authenticate", get(advanced::security_authenticate))
        .route("/_security/_audit", get(advanced::get_security_audit))
        .route("/_security/user", get(advanced::get_security_users))
        .route(
            "/_security/user/{name}",
            put(advanced::put_security_user)
                .post(advanced::put_security_user)
                .get(advanced::get_security_user_single)
                .delete(advanced::delete_security_user),
        )
        .route(
            "/_security/user/{name}/_password",
            put(advanced::change_security_password).post(advanced::change_security_password),
        )
        .route("/_security/role", get(advanced::get_security_roles))
        .route(
            "/_security/role/{name}",
            put(advanced::put_security_role)
                .post(advanced::put_security_role)
                .get(advanced::get_security_role_single)
                .delete(advanced::delete_security_role),
        )
        .route("/_security/role_mapping", get(advanced::get_role_mappings))
        .route(
            "/_security/role_mapping/{name}",
            put(advanced::put_role_mapping)
                .post(advanced::put_role_mapping)
                .get(advanced::get_role_mapping_single)
                .delete(advanced::delete_role_mapping),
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
        .route("/{index}/_open", post(handlers::open_index))
        .route("/{index}/_close", post(handlers::close_index))
        .route(
            "/{index}/_clone/{target}",
            put(handlers::clone_index).post(handlers::clone_index),
        )
        .route(
            "/{index}/_shrink/{target}",
            put(handlers::shrink_index).post(handlers::shrink_index),
        )
        .route(
            "/{index}/_split/{target}",
            put(handlers::split_index).post(handlers::split_index),
        )
        .route("/{index}/_stats", get(handlers::index_stats_pattern))
        .route("/{index}/_stats/{metrics}", get(handlers::index_stats_pattern_metrics))
        .route("/{index}/_segments", get(handlers::segments_pattern))
        .route("/{index}/_recovery", get(handlers::recovery_pattern))
        .route(
            "/{index}/_field_caps",
            get(handlers::field_caps_pattern).post(handlers::field_caps_pattern),
        )
        .route("/{index}/_cache/clear", post(handlers::cache_clear_pattern))
        .route("/{index}/_ilm/explain", get(advanced::ilm_explain_index))
        .route("/{index}/_ilm/retry", post(advanced::ilm_retry))
        .route(
            "/{index}/_validate/query",
            get(handlers::validate_query_index).post(handlers::validate_query_index),
        )
        .route(
            "/{index}/_analyze",
            get(handlers::analyze_index).post(handlers::analyze_index),
        )
        .route(
            "/{index}/_explain/{id}",
            get(handlers::explain_doc).post(handlers::explain_doc),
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
        .route(
            "/{index}/_alias/{name}",
            put(handlers::put_alias_index)
                .post(handlers::put_alias_index)
                .get(handlers::get_alias_index_name)
                .delete(handlers::delete_alias_index),
        )
        .route(
            "/{index}/_aliases/{name}",
            put(handlers::put_alias_index)
                .post(handlers::put_alias_index)
                .get(handlers::get_alias_index_name)
                .delete(handlers::delete_alias_index),
        )
        .route("/{index}/_rollover", post(advanced::rollover_alias))
        .route(
            "/{index}/_rollover/{new_index}",
            post(advanced::rollover_alias_explicit),
        )
        .route("/{index}/_pit", post(advanced::create_pit))
        .route("/{index}/_bulk", post(bulk::bulk_index).put(bulk::bulk_index))
        .route("/{index}/_search", get(handlers::search_index).post(handlers::search_index))
        .route("/{index}/_async_search", post(advanced::async_search_index))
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
        // ES 7.x Legacy Typed Document Compatibility (static `_` routes above always take precedence)
        .route("/{index}/{doc_type}", post(handlers::legacy_post_doc))
        .route(
            "/{index}/{doc_type}/{id}",
            put(handlers::legacy_put_doc)
                .post(handlers::legacy_put_doc)
                .get(handlers::legacy_get_doc)
                .head(handlers::legacy_head_doc)
                .delete(handlers::legacy_delete_doc),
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

    #[tokio::test]
    async fn test_full_es8_rest_compat_data_streams_templates_ops_and_dls_fls() {
        use base64::Engine;
        let dir = tempdir().unwrap();
        let mut cfg = NodeConfig::default();
        cfg.data_dir = dir.path().to_path_buf();
        cfg.transport_port = 29402;
        cfg.security_enabled = true;
        cfg.bootstrap_password = Some("adminpass".into());
        let engine = Arc::new(StorageEngine::open(cfg).unwrap());
        let coord = ClusterCoordinator::start(engine).await.unwrap();
        let security =
            Arc::new(SecurityManager::open(dir.path(), true, Some("adminpass")).unwrap());
        let telemetry = Arc::new(Telemetry::new(100));
        let state = AppState::new(coord, security, telemetry);
        let app = es_router(state.clone()).with_state(state);

        let admin_auth = format!(
            "Basic {}",
            base64::engine::general_purpose::STANDARD.encode("elastic:adminpass")
        );

        let send = |method: Method, uri: &str, auth: &str, body_opt: Option<Value>| {
            let app_c = app.clone();
            let auth_s = auth.to_string();
            let uri_s = uri.to_string();
            async move {
                let b = match body_opt {
                    Some(v) => Body::from(serde_json::to_vec(&v).unwrap()),
                    None => Body::empty(),
                };
                let resp = app_c
                    .oneshot(
                        Request::builder()
                            .method(method)
                            .uri(uri_s)
                            .header("authorization", auth_s)
                            .header("content-type", "application/json")
                            .body(b)
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                let st = resp.status();
                let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
                    .await
                    .unwrap();
                let val: Value = serde_json::from_slice(&bytes)
                    .unwrap_or_else(|_| json!({ "raw": String::from_utf8_lossy(&bytes) }));
                (st, val)
            }
        };

        // 1. Component Template + Index Template (composed_of + data_stream) + Data Stream rollover
        let (st, _) = send(
            Method::PUT,
            "/_component_template/base_logs",
            &admin_auth,
            Some(json!({
                "template": {
                    "mappings": {
                        "properties": {
                            "tenant": { "type": "keyword" },
                            "secret": { "type": "keyword" },
                            "msg": { "type": "text" }
                        }
                    }
                }
            })),
        )
        .await;
        assert_eq!(st, 200);

        let (st, _) = send(
            Method::PUT,
            "/_index_template/logs_tpl",
            &admin_auth,
            Some(json!({
                "index_patterns": ["logs-*"],
                "composed_of": ["base_logs"],
                "data_stream": {}
            })),
        )
        .await;
        assert_eq!(st, 200);

        let (st, _) = send(Method::PUT, "/_data_stream/logs-app", &admin_auth, None).await;
        assert_eq!(st, 200);

        let (st, _) = send(
            Method::POST,
            "/logs-app/_doc?refresh=true",
            &admin_auth,
            Some(json!({ "@timestamp": "2026-12-12T10:00:00Z", "tenant": "acme", "secret": "s1", "msg": "hello" })),
        )
        .await;
        assert_eq!(st, 201);

        let (st, rr) = send(
            Method::POST,
            "/logs-app/_rollover",
            &admin_auth,
            None,
        )
        .await;
        assert_eq!(st, 200);
        assert_eq!(rr["rolled_over"], true);

        let (st, _) = send(
            Method::POST,
            "/logs-app/_doc?refresh=true",
            &admin_auth,
            Some(json!({ "@timestamp": "2026-12-12T11:00:00Z", "tenant": "beta", "secret": "s2", "msg": "world" })),
        )
        .await;
        assert_eq!(st, 201);

        // Search across Data Stream sees both backing indices + global ?filter_path= works!
        let (st, ds_s) = send(
            Method::POST,
            "/logs-app/_search?filter_path=hits.total.value,hits.hits._source.tenant",
            &admin_auth,
            Some(json!({ "query": { "match_all": {} } })),
        )
        .await;
        assert_eq!(st, 200);
        assert_eq!(ds_s["hits"]["total"]["value"], 2);
        assert!(ds_s.get("took").is_none());

        // 2. HTTP-level DLS + FLS enforcement + Role Mapping + Password Change + Audit Log
        let (st, _) = send(
            Method::PUT,
            "/_security/role/acme_reader",
            &admin_auth,
            Some(json!({
                "cluster": ["monitor"],
                "indices": [{
                    "names": ["logs-*", ".ds-logs-*"],
                    "privileges": ["read"],
                    "query": { "term": { "tenant": "acme" } },
                    "field_security": { "grant": ["*"], "except": ["secret"] }
                }]
            })),
        )
        .await;
        assert_eq!(st, 200);

        let (st, _) = send(
            Method::PUT,
            "/_security/user/acme_user",
            &admin_auth,
            Some(json!({ "password": "old", "roles": [] })),
        )
        .await;
        assert_eq!(st, 200);
        let (st, _) = send(
            Method::PUT,
            "/_security/user/acme_user/_password",
            &admin_auth,
            Some(json!({ "password": "new" })),
        )
        .await;
        assert_eq!(st, 200);
        let (st, _) = send(
            Method::PUT,
            "/_security/role_mapping/acme_map",
            &admin_auth,
            Some(json!({ "roles": ["acme_reader"], "rules": { "field": { "username": "acme_*" } } })),
        )
        .await;
        assert_eq!(st, 200);

        let acme_auth = format!(
            "Basic {}",
            base64::engine::general_purpose::STANDARD.encode("acme_user:new")
        );
        let (st, dls_resp) = send(
            Method::POST,
            "/logs-app/_search",
            &acme_auth,
            Some(json!({ "query": { "match_all": {} } })),
        )
        .await;
        assert_eq!(st, 200);
        assert_eq!(dls_resp["hits"]["total"]["value"], 1);
        assert_eq!(dls_resp["hits"]["hits"][0]["_source"]["tenant"], "acme");
        assert!(dls_resp["hits"]["hits"][0]["_source"].get("secret").is_none());

        let (st, audit) = send(Method::GET, "/_security/_audit", &admin_auth, None).await;
        assert_eq!(st, 200);
        assert!(!audit["events"].as_array().unwrap().is_empty());

        // 3. Stored Scripts + /_analyze + Index Lifecycle (_close/_open/_clone/_stats/_segments/_field_caps/_explain/_validate/query)
        let (st, _) = send(
            Method::PUT,
            "/_scripts/add_one",
            &admin_auth,
            Some(json!({ "script": { "lang": "painless", "source": "ctx._source.count += params.n" } })),
        )
        .await;
        assert_eq!(st, 200);

        let (st, _) = send(
            Method::PUT,
            "/ops_idx",
            &admin_auth,
            Some(json!({
                "settings": {
                    "analysis": {
                        "filter": { "my_syn": { "type": "synonym", "synonyms": ["fast, rapid"] } },
                        "analyzer": { "my_an": { "tokenizer": "standard", "filter": ["lowercase", "my_syn"] } }
                    }
                }
            })),
        )
        .await;
        assert_eq!(st, 200);

        let (st, an_res) = send(
            Method::POST,
            "/ops_idx/_analyze",
            &admin_auth,
            Some(json!({ "analyzer": "my_an", "text": "Fast" })),
        )
        .await;
        assert_eq!(st, 200);
        assert!(an_res["tokens"].as_array().unwrap().len() >= 2);

        // ES 7.x legacy typed document path + stored script update
        let (st, _) = send(
            Method::PUT,
            "/ops_idx/article/d1?refresh=true",
            &admin_auth,
            Some(json!({ "title": "hello", "count": 1 })),
        )
        .await;
        assert_eq!(st, 201);
        let (st, _) = send(
            Method::POST,
            "/ops_idx/_update/d1?refresh=true",
            &admin_auth,
            Some(json!({ "script": { "id": "add_one", "params": { "n": 4 } } })),
        )
        .await;
        assert_eq!(st, 200);
        let (st, g1) = send(Method::GET, "/ops_idx/article/d1", &admin_auth, None).await;
        assert_eq!(st, 200);
        assert_eq!(g1["_source"]["count"], 5);

        // _explain & _validate/query
        let (st, exp) = send(
            Method::POST,
            "/ops_idx/_explain/d1",
            &admin_auth,
            Some(json!({ "query": { "match": { "title": "hello" } } })),
        )
        .await;
        assert_eq!(st, 200);
        assert_eq!(exp["matched"], true);

        let (st, val_q) = send(
            Method::POST,
            "/ops_idx/_validate/query",
            &admin_auth,
            Some(json!({ "query": { "term": { "count": 5 } } })),
        )
        .await;
        assert_eq!(st, 200);
        assert_eq!(val_q["valid"], true);

        // _close blocks reads, _open restores, _clone copies docs
        let (st, _) = send(Method::POST, "/ops_idx/_close", &admin_auth, None).await;
        assert_eq!(st, 200);
        let (st, _) = send(Method::POST, "/ops_idx/_search", &admin_auth, Some(json!({}))).await;
        assert_eq!(st, 400);
        let (st, _) = send(Method::POST, "/ops_idx/_open", &admin_auth, None).await;
        assert_eq!(st, 200);
        let (st, cl) = send(Method::POST, "/ops_idx/_clone/ops_clone", &admin_auth, None).await;
        assert_eq!(st, 200);
        assert_eq!(cl["copied_docs"], 1);

        // _stats, _segments, _recovery, _field_caps, _resolve/index, _cat/* with ?h= & ?s=, _async_search, _cluster/settings, _ilm/stop/start
        for ep in [
            "/ops_idx/_stats",
            "/ops_idx/_segments",
            "/ops_idx/_recovery",
            "/ops_idx/_field_caps?fields=*",
            "/_resolve/index/ops*",
            "/_cat/indices?format=json&h=index,docs.count&s=index:asc",
            "/_cat/allocation?format=json",
            "/_cat/segments?format=json",
            "/_cat/recovery?format=json",
            "/_cat/templates?format=json",
            "/_cat/tasks?format=json",
            "/_cat/master?format=json",
            "/_cat/thread_pool?format=json",
            "/_cat/fielddata?format=json",
            "/_cluster/settings?include_defaults=true",
            "/_tasks",
            "/_ilm/explain",
        ] {
            let (st, _) = send(Method::GET, ep, &admin_auth, None).await;
            assert_eq!(st, 200, "endpoint {ep} failed with {st}");
        }

        let (st, as_res) = send(
            Method::POST,
            "/ops_idx/_async_search?wait_for_completion_timeout=2s",
            &admin_auth,
            Some(json!({ "query": { "match_all": {} } })),
        )
        .await;
        assert_eq!(st, 200);
        assert_eq!(as_res["is_running"], false);
        assert_eq!(as_res["response"]["hits"]["total"]["value"], 1);
    }

    #[tokio::test]
    async fn test_rbac_prevents_global_cross_index_escalation_and_session_hijack() {
        use base64::Engine;
        let dir = tempdir().unwrap();
        let cfg = NodeConfig {
            data_dir: dir.path().to_path_buf(),
            transport_port: 29403,
            security_enabled: true,
            bootstrap_password: Some("adminpass".into()),
            ..Default::default()
        };
        let engine = Arc::new(StorageEngine::open(cfg).unwrap());
        let coord = ClusterCoordinator::start(engine).await.unwrap();
        let security =
            Arc::new(SecurityManager::open(dir.path(), true, Some("adminpass")).unwrap());
        let telemetry = Arc::new(Telemetry::new(100));
        let state = AppState::new(coord, security, telemetry);
        let app = es_router(state.clone()).with_state(state);

        let admin_auth = format!(
            "Basic {}",
            base64::engine::general_purpose::STANDARD.encode("elastic:adminpass")
        );

        let send_raw = |method: Method, uri: &str, auth: &str, body_bytes: Vec<u8>, ct: &str| {
            let app_c = app.clone();
            let auth_s = auth.to_string();
            let uri_s = uri.to_string();
            let ct_s = ct.to_string();
            async move {
                let resp = app_c
                    .oneshot(
                        Request::builder()
                            .method(method)
                            .uri(uri_s)
                            .header("authorization", auth_s)
                            .header("content-type", ct_s)
                            .body(Body::from(body_bytes))
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                let st = resp.status();
                let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
                    .await
                    .unwrap();
                let val: Value = serde_json::from_slice(&bytes)
                    .unwrap_or_else(|_| json!({ "raw": String::from_utf8_lossy(&bytes) }));
                (st, val)
            }
        };
        let send = |method: Method, uri: &str, auth: &str, body_opt: Option<Value>| {
            let bytes = body_opt
                .map(|v| serde_json::to_vec(&v).unwrap())
                .unwrap_or_default();
            send_raw(method, uri, auth, bytes, "application/json")
        };

        assert_eq!(
            send(
                Method::PUT,
                "/logs-1/_doc/1?refresh=true",
                &admin_auth,
                Some(json!({ "msg": "public log" }))
            )
            .await
            .0,
            201
        );
        assert_eq!(
            send(
                Method::PUT,
                "/secret_idx/_doc/s1?refresh=true",
                &admin_auth,
                Some(json!({ "msg": "top secret" }))
            )
            .await
            .0,
            201
        );
        assert_eq!(
            send(
                Method::POST,
                "/_aliases",
                &admin_auth,
                Some(json!({ "actions": [{ "add": { "index": "secret_idx", "alias": "logs-secret-alias" } }] }))
            )
            .await
            .0,
            200
        );

        assert_eq!(
            send(
                Method::PUT,
                "/_security/role/logs_ro",
                &admin_auth,
                Some(json!({
                    "cluster": ["monitor"],
                    "indices": [{ "names": ["logs-*"], "privileges": ["read"] }]
                }))
            )
            .await
            .0,
            200
        );
        assert_eq!(
            send(
                Method::PUT,
                "/_security/user/logs_user",
                &admin_auth,
                Some(json!({ "password": "pw", "roles": ["logs_ro"] }))
            )
            .await
            .0,
            200
        );
        assert_eq!(
            send(
                Method::PUT,
                "/_security/role/cluster_mgr",
                &admin_auth,
                Some(json!({
                    "cluster": ["manage"],
                    "indices": [{ "names": ["logs-*"], "privileges": ["read"] }]
                }))
            )
            .await
            .0,
            200
        );
        assert_eq!(
            send(
                Method::PUT,
                "/_security/user/mgr_user",
                &admin_auth,
                Some(json!({ "password": "pw", "roles": ["cluster_mgr"] }))
            )
            .await
            .0,
            200
        );

        let logs_auth = format!(
            "Basic {}",
            base64::engine::general_purpose::STANDARD.encode("logs_user:pw")
        );
        let mgr_auth = format!(
            "Basic {}",
            base64::engine::general_purpose::STANDARD.encode("mgr_user:pw")
        );

        let bulk_secret = b"{\"index\":{\"_index\":\"secret_idx\",\"_id\":\"pwn\"}}\n{\"msg\":\"hacked\"}\n".to_vec();
        assert_eq!(
            send_raw(Method::POST, "/_bulk?refresh=true", &logs_auth, bulk_secret.clone(), "application/x-ndjson").await.0,
            403
        );
        assert_eq!(
            send_raw(Method::POST, "/logs-1/_bulk?refresh=true", &logs_auth, bulk_secret, "application/x-ndjson").await.0,
            403
        );

        assert_eq!(
            send(Method::POST, "/logs-1,secret_idx/_search", &logs_auth, Some(json!({}))).await.0,
            403
        );
        assert_eq!(
            send(Method::DELETE, "/logs-1,secret_idx", &logs_auth, None).await.0,
            403
        );

        assert_eq!(
            send(Method::POST, "/logs-secret-alias/_search", &logs_auth, Some(json!({}))).await.0,
            403
        );

        let (st, all_s) = send(Method::POST, "/_search", &logs_auth, Some(json!({}))).await;
        assert_eq!(st, 200);
        let hit_indices: Vec<&str> = all_s["hits"]["hits"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|h| h["_index"].as_str())
            .collect();
        assert!(hit_indices.contains(&"logs-1"));
        assert!(!hit_indices.contains(&"secret_idx"));

        assert_eq!(
            send(
                Method::POST,
                "/_mget",
                &logs_auth,
                Some(json!({ "docs": [{ "_index": "secret_idx", "_id": "s1" }] }))
            )
            .await
            .0,
            403
        );
        let msearch_body = b"{\"index\":\"secret_idx\"}\n{\"query\":{\"match_all\":{}}}\n".to_vec();
        assert_eq!(
            send_raw(Method::POST, "/_msearch", &logs_auth, msearch_body, "application/x-ndjson").await.0,
            403
        );

        for (method, path, body) in [
            (Method::POST, "/_aliases", Some(json!({ "actions": [] }))),
            (Method::PUT, "/_cluster/settings", Some(json!({ "transient": {} }))),
            (Method::PUT, "/_ingest/pipeline/pwn", Some(json!({ "processors": [] }))),
            (Method::PUT, "/_scripts/pwn", Some(json!({ "script": { "source": "1" } }))),
            (
                Method::POST,
                "/_reindex",
                Some(json!({ "source": { "index": "secret_idx" }, "dest": { "index": "logs-leak" } })),
            ),
            (Method::GET, "/*/_mapping", None),
            (Method::GET, "/*/_settings", None),
            (Method::GET, "/*/_stats", None),
        ] {
            assert_eq!(
                send(method, path, &logs_auth, body).await.0,
                403,
                "expected 403 for monitor user on {path}"
            );
        }

        assert_eq!(
            send(
                Method::POST,
                "/_security/api_key",
                &mgr_auth,
                Some(json!({ "name": "escalate", "roles": ["superuser"] }))
            )
            .await
            .0,
            403
        );
        assert_eq!(
            send(
                Method::PUT,
                "/_security/user/evil_admin",
                &mgr_auth,
                Some(json!({ "password": "pw", "roles": ["superuser"] }))
            )
            .await
            .0,
            403
        );

        let (st, pit_v) = send(Method::POST, "/secret_idx/_pit?keep_alive=1m", &admin_auth, None).await;
        assert_eq!(st, 200);
        let pit_id = pit_v["id"].as_str().unwrap().to_string();
        assert_eq!(
            send(
                Method::POST,
                "/_search",
                &logs_auth,
                Some(json!({ "pit": { "id": pit_id } }))
            )
            .await
            .0,
            403
        );

        let (st, sc_v) = send(
            Method::POST,
            "/secret_idx/_search?scroll=1m",
            &admin_auth,
            Some(json!({ "size": 1 })),
        )
        .await;
        assert_eq!(st, 200);
        let scroll_id = sc_v["_scroll_id"].as_str().unwrap().to_string();
        assert_eq!(
            send(
                Method::POST,
                "/_search/scroll",
                &logs_auth,
                Some(json!({ "scroll": "1m", "scroll_id": scroll_id }))
            )
            .await
            .0,
            403
        );

        let (st, as_v) = send(
            Method::POST,
            "/secret_idx/_async_search?wait_for_completion_timeout=2s",
            &admin_auth,
            Some(json!({})),
        )
        .await;
        assert_eq!(st, 200);
        let as_id = as_v["id"].as_str().unwrap().to_string();
        assert_eq!(
            send(Method::GET, &format!("/_async_search/{as_id}"), &logs_auth, None)
                .await
                .0,
            403
        );
    }

    #[tokio::test]
    async fn test_dls_fls_cannot_be_bypassed_via_aggs_suggest_scripts_nested_or_head_explain() {
        use base64::Engine;
        let dir = tempdir().unwrap();
        let cfg = NodeConfig {
            data_dir: dir.path().to_path_buf(),
            transport_port: 29404,
            security_enabled: true,
            bootstrap_password: Some("adminpass".into()),
            ..Default::default()
        };
        let engine = Arc::new(StorageEngine::open(cfg).unwrap());
        let coord = ClusterCoordinator::start(engine).await.unwrap();
        let security =
            Arc::new(SecurityManager::open(dir.path(), true, Some("adminpass")).unwrap());
        let telemetry = Arc::new(Telemetry::new(100));
        let state = AppState::new(coord, security, telemetry);
        let app = es_router(state.clone()).with_state(state);

        let admin_auth = format!(
            "Basic {}",
            base64::engine::general_purpose::STANDARD.encode("elastic:adminpass")
        );
        let send = |method: Method, uri: &str, auth: &str, body_opt: Option<Value>| {
            let app_c = app.clone();
            let auth_s = auth.to_string();
            let uri_s = uri.to_string();
            async move {
                let b = match body_opt {
                    Some(v) => Body::from(serde_json::to_vec(&v).unwrap()),
                    None => Body::empty(),
                };
                let resp = app_c
                    .oneshot(
                        Request::builder()
                            .method(method)
                            .uri(uri_s)
                            .header("authorization", auth_s)
                            .header("content-type", "application/json")
                            .body(b)
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                let st = resp.status();
                let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
                    .await
                    .unwrap();
                let val: Value = serde_json::from_slice(&bytes)
                    .unwrap_or_else(|_| json!({ "raw": String::from_utf8_lossy(&bytes) }));
                (st, val)
            }
        };

        // Create orders-1 with nested user.ssn and public-1 (unrestricted for tenant_user)
        assert_eq!(
            send(
                Method::PUT,
                "/orders-1/_doc/o1?refresh=true",
                &admin_auth,
                Some(json!({
                    "tenant": "acme",
                    "secret": "acme-top-secret",
                    "msg": "acme order",
                    "user": { "name": "alice", "ssn": "111-22-3333" }
                }))
            )
            .await
            .0,
            201
        );
        assert_eq!(
            send(
                Method::PUT,
                "/orders-1/_doc/o2?refresh=true",
                &admin_auth,
                Some(json!({
                    "tenant": "beta",
                    "secret": "beta-top-secret",
                    "msg": "beta order",
                    "user": { "name": "bob", "ssn": "999-88-7777" }
                }))
            )
            .await
            .0,
            201
        );
        assert_eq!(
            send(
                Method::PUT,
                "/public-1/_doc/p1?refresh=true",
                &admin_auth,
                Some(json!({ "msg": "public notice" }))
            )
            .await
            .0,
            201
        );

        // Role has unrestricted access to public-*, and DLS (terms query) + FLS (secret + user.ssn) on orders-*
        assert_eq!(
            send(
                Method::PUT,
                "/_security/role/tenant_role",
                &admin_auth,
                Some(json!({
                    "cluster": ["monitor"],
                    "indices": [
                        {
                            "names": ["public-*"],
                            "privileges": ["read"]
                        },
                        {
                            "names": ["orders-*"],
                            "privileges": ["read"],
                            "query": { "terms": { "tenant": ["acme"] } },
                            "field_security": { "grant": ["*"], "except": ["secret", "user.ssn"] }
                        }
                    ]
                }))
            )
            .await
            .0,
            200
        );
        assert_eq!(
            send(
                Method::PUT,
                "/_security/user/tenant_user",
                &admin_auth,
                Some(json!({ "password": "pw", "roles": ["tenant_role"] }))
            )
            .await
            .0,
            200
        );
        let t_auth = format!(
            "Basic {}",
            base64::engine::general_purpose::STANDARD.encode("tenant_user:pw")
        );

        // 1. Global agg + top_hits must NOT bypass DLS or FLS
        let (st, v) = send(
            Method::POST,
            "/orders-1/_search",
            &t_auth,
            Some(json!({
                "size": 0,
                "aggs": {
                    "g": {
                        "global": {},
                        "aggs": {
                            "th": { "top_hits": { "size": 10 } }
                        }
                    }
                }
            })),
        )
        .await;
        assert_eq!(st, 200);
        assert_eq!(v["aggregations"]["g"]["doc_count"], 1);
        let th_hits = v["aggregations"]["g"]["th"]["hits"]["hits"]
            .as_array()
            .unwrap();
        assert_eq!(th_hits.len(), 1);
        assert_eq!(th_hits[0]["_source"]["tenant"], "acme");
        assert!(th_hits[0]["_source"].get("secret").is_none());
        assert!(th_hits[0]["_source"]["user"].get("ssn").is_none());

        // 2. Terms agg on FLS-excluded field `secret` must return empty buckets
        let (st, v) = send(
            Method::POST,
            "/orders-1/_search",
            &t_auth,
            Some(json!({
                "size": 0,
                "aggs": { "leak": { "terms": { "field": "secret" } } }
            })),
        )
        .await;
        assert_eq!(st, 200);
        assert!(v["aggregations"]["leak"]["buckets"].as_array().unwrap().is_empty());

        // 3. script_fields + highlight + nested FLS (`user.ssn`) must NOT leak forbidden fields
        let (st, v) = send(
            Method::POST,
            "/orders-1/_search",
            &t_auth,
            Some(json!({
                "query": { "match_all": {} },
                "script_fields": {
                    "leaked_secret": { "script": { "source": "doc['secret'].value" } }
                },
                "highlight": {
                    "fields": { "secret": { "no_match_size": 100 } }
                }
            })),
        )
        .await;
        assert_eq!(st, 200);
        let hit = &v["hits"]["hits"][0];
        assert!(hit["_source"].get("secret").is_none());
        assert_eq!(hit["_source"]["user"]["name"], "alice");
        assert!(hit["_source"]["user"].get("ssn").is_none());
        assert!(hit.get("fields").and_then(|f| f.get("leaked_secret")).is_none());
        assert!(hit.get("highlight").and_then(|h| h.get("secret")).is_none());

        // 4. GET / HEAD / _explain on DLS-hidden doc o2 (with `terms` DLS) must hide existence
        assert_eq!(send(Method::GET, "/orders-1/_doc/o2", &t_auth, None).await.0, 404);
        assert_eq!(send(Method::HEAD, "/orders-1/_doc/o2", &t_auth, None).await.0, 404);
        let (st, exp) = send(
            Method::POST,
            "/orders-1/_explain/o2",
            &t_auth,
            Some(json!({ "query": { "match_all": {} } })),
        )
        .await;
        assert_eq!(st, 200);
        assert_eq!(exp["matched"], false);

        // 5. Global /_search across public-1 (unrestricted) + orders-1 (DLS+FLS) must still enforce orders-1 DLS+FLS
        let (st, all_v) = send(
            Method::POST,
            "/_search",
            &t_auth,
            Some(json!({ "query": { "match_all": {} } })),
        )
        .await;
        assert_eq!(st, 200);
        let all_hits = all_v["hits"]["hits"].as_array().unwrap();
        assert_eq!(all_hits.len(), 2); // p1 + o1 (NOT o2!)
        for h in all_hits {
            if h["_index"] == "orders-1" {
                assert_eq!(h["_id"], "o1");
                assert!(h["_source"].get("secret").is_none());
                assert!(h["_source"]["user"].get("ssn").is_none());
            }
        }

        // 6. Multi-index PIT over unrestricted public-1 + restricted orders-1 must still enforce DLS/FLS on orders-1
        let (st, pit_v) = send(
            Method::POST,
            "/public-1,orders-1/_pit?keep_alive=1m",
            &t_auth,
            None,
        )
        .await;
        assert_eq!(st, 200);
        let pit_id = pit_v["id"].as_str().unwrap().to_string();
        let (st, pit_res) = send(
            Method::POST,
            "/_search",
            &t_auth,
            Some(json!({ "pit": { "id": pit_id }, "query": { "match_all": {} } })),
        )
        .await;
        assert_eq!(st, 200);
        assert_eq!(pit_res["pit_id"], pit_id);
        let pit_hits = pit_res["hits"]["hits"].as_array().unwrap();
        assert_eq!(pit_hits.len(), 2, "multi-index PIT leaked DLS-restricted doc: {pit_res}");
        for h in pit_hits {
            if h["_index"] == "orders-1" {
                assert_eq!(h["_id"], "o1");
                assert!(h["_source"].get("secret").is_none());
                assert!(h["_source"]["user"].get("ssn").is_none());
            }
        }
    }

    #[tokio::test]
    async fn test_rest_protocol_bulk_mget_msearch_aliases_single_gets_and_malformed_json() {
        let dir = tempdir().unwrap();
        let mut cfg = NodeConfig::default();
        cfg.data_dir = dir.path().to_path_buf();
        cfg.transport_port = 29421;
        let engine = Arc::new(StorageEngine::open(cfg).unwrap());
        let coord = ClusterCoordinator::start(engine).await.unwrap();
        let security = Arc::new(SecurityManager::open(dir.path(), false, None).unwrap());
        let telemetry = Arc::new(Telemetry::new(100));
        let state = AppState::new(coord, security, telemetry);
        let app = es_router(state.clone()).with_state(state);

        let send_raw = |method: Method, uri: &str, body: &str| {
            let app = app.clone();
            let uri = uri.to_string();
            let body = body.to_string();
            async move {
                let req = Request::builder()
                    .method(method)
                    .uri(&uri)
                    .header("content-type", "application/json")
                    .body(Body::from(body))
                    .unwrap();
                let resp = app.oneshot(req).await.unwrap();
                let status = resp.status().as_u16();
                let bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
                    .await
                    .unwrap();
                let val: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
                (status, val)
            }
        };

        // 1. _bulk per-item invalid update must not abort valid items and error must carry _id
        let bulk_ndjson = concat!(
            "{\"index\":{\"_index\":\"idx_a\",\"_id\":\"1\"}}\n",
            "{\"title\":\"ok-one\"}\n",
            "{\"update\":{\"_index\":\"idx_a\",\"_id\":\"bad-upd\"}}\n",
            "{not-valid-json}\n",
            "{\"index\":{\"_index\":\"idx_a\",\"_id\":\"2\"}}\n",
            "{\"title\":\"ok-two\"}\n",
        );
        let (st, bv) = send_raw(Method::POST, "/_bulk?refresh=true", bulk_ndjson).await;
        assert_eq!(st, 200);
        assert_eq!(bv["errors"], true);
        let items = bv["items"].as_array().unwrap();
        assert_eq!(items.len(), 3);
        assert_eq!(items[0]["index"]["status"], 201);
        assert_eq!(items[1]["update"]["_id"], "bad-upd");
        assert!(items[1]["update"].get("error").is_some());
        assert_eq!(items[2]["index"]["status"], 201);

        // 2. PUT/GET/DELETE /{index}/_alias/{name}
        assert_eq!(send_raw(Method::PUT, "/idx_a/_alias/my_alias", "").await.0, 200);
        let (st, av) = send_raw(Method::GET, "/idx_a/_alias/my_alias", "").await;
        assert_eq!(st, 200);
        assert!(av["idx_a"]["aliases"].get("my_alias").is_some());
        assert_eq!(send_raw(Method::DELETE, "/idx_a/_alias/my_alias", "").await.0, 200);

        // 3. _msearch supports array index header and rejects malformed header / missing body
        assert_eq!(
            send_raw(Method::PUT, "/idx_b/_doc/b1?refresh=true", r#"{"title":"from-b"}"#)
                .await
                .0,
            201
        );
        let msearch_ok = "{\"index\":[\"idx_a\",\"idx_b\"]}\n{\"query\":{\"match_all\":{}}}\n";
        let (st, mv) = send_raw(Method::POST, "/_msearch", msearch_ok).await;
        assert_eq!(st, 200);
        assert_eq!(mv["responses"][0]["hits"]["total"]["value"], 3);
        assert_eq!(
            send_raw(Method::POST, "/_msearch", "{bad-header}\n{}\n").await.0,
            400
        );
        assert_eq!(
            send_raw(Method::POST, "/_msearch", "{\"index\":\"idx_a\"}\n").await.0,
            400
        );

        // 4. _mget propagates closed index error instead of masking as found:false
        assert_eq!(send_raw(Method::POST, "/idx_b/_close", "").await.0, 200);
        let (st, mg) = send_raw(
            Method::POST,
            "/_mget",
            r#"{"docs":[{"_index":"idx_b","_id":"b1"}]}"#,
        )
        .await;
        assert_eq!(st, 200);
        assert!(
            mg["docs"][0].get("error").is_some(),
            "closed index in _mget must surface per-doc error, got: {mg}"
        );

        // 5. Legacy ES 7.x routes must reject index starting with '_' as 404 (not creating/reading '_cluster')
        let (st, lv) = send_raw(Method::POST, "/_cluster/nonexistent/foo", r#"{"x":1}"#).await;
        assert_eq!(st, 404, "unexpected legacy route match: {lv}");

        // 6. Single-resource GETs filter to requested resource and 404 when missing
        let repo_dir1 = dir.path().join("snap_r1");
        let repo_dir2 = dir.path().join("snap_r2");
        assert_eq!(
            send_raw(
                Method::PUT,
                "/_snapshot/r1",
                &json!({"type":"fs","settings":{"location":repo_dir1}}).to_string()
            )
            .await
            .0,
            200
        );
        assert_eq!(
            send_raw(
                Method::PUT,
                "/_snapshot/r2",
                &json!({"type":"fs","settings":{"location":repo_dir2}}).to_string()
            )
            .await
            .0,
            200
        );
        let (st, sv) = send_raw(Method::GET, "/_snapshot/r1", "").await;
        assert_eq!(st, 200);
        assert!(sv.get("r1").is_some() && sv.get("r2").is_none());
        assert_eq!(send_raw(Method::GET, "/_snapshot/missing_repo", "").await.0, 404);

        assert_eq!(
            send_raw(Method::PUT, "/_security/role/r_one", r#"{"cluster":["monitor"]}"#)
                .await
                .0,
            200
        );
        assert_eq!(
            send_raw(Method::PUT, "/_security/role/r_two", r#"{"cluster":["monitor"]}"#)
                .await
                .0,
            200
        );
        let (st, rv) = send_raw(Method::GET, "/_security/role/r_one", "").await;
        assert_eq!(st, 200);
        assert!(rv.get("r_one").is_some() && rv.get("r_two").is_none());
        assert_eq!(send_raw(Method::GET, "/_security/role/missing_role", "").await.0, 404);

        assert_eq!(
            send_raw(Method::PUT, "/_security/user/u_one", r#"{"password":"pw","roles":["r_one"]}"#)
                .await
                .0,
            200
        );
        let (st, uv) = send_raw(Method::GET, "/_security/user/u_one", "").await;
        assert_eq!(st, 200);
        assert!(uv.get("u_one").is_some() && uv.as_object().unwrap().len() == 1);
        assert_eq!(send_raw(Method::GET, "/_security/user/missing_user", "").await.0, 404);

        assert_eq!(
            send_raw(
                Method::PUT,
                "/_security/role_mapping/rm_one",
                r#"{"enabled":true,"roles":["r_one"],"rules":{"field":{"username":"u_one"}}}"#
            )
            .await
            .0,
            200
        );
        let (st, rmv) = send_raw(Method::GET, "/_security/role_mapping/rm_one", "").await;
        assert_eq!(st, 200);
        assert!(rmv.get("rm_one").is_some() && rmv.as_object().unwrap().len() == 1);
        assert_eq!(
            send_raw(Method::GET, "/_security/role_mapping/missing_rm", "").await.0,
            404
        );

        // 7. Malformed JSON rejected on snapshot/role/shrink/split
        assert_eq!(send_raw(Method::PUT, "/_snapshot/r1/s1", "{bad-json").await.0, 400);
        assert_eq!(
            send_raw(Method::POST, "/_snapshot/r1/s1/_restore", "{bad-json").await.0,
            400
        );
        assert_eq!(
            send_raw(Method::PUT, "/_security/role/bad_idx", r#"{"indices":"not-an-array"}"#)
                .await
                .0,
            400
        );
        assert_eq!(send_raw(Method::POST, "/idx_a/_shrink/idx_s", "{bad-json").await.0, 400);
        assert_eq!(send_raw(Method::POST, "/idx_a/_split/idx_p", "{bad-json").await.0, 400);

        // 8. filter_path decodes %2D (-) percent-encoding
        let (st, fv) = send_raw(
            Method::GET,
            "/idx_a/_search?filter_path=%2Dtook",
            "",
        )
        .await;
        assert_eq!(st, 200);
        assert!(fv.get("took").is_none(), "percent-encoded -took must exclude took: {fv}");

        // 9. Scriptless _update_by_query re-indexes matched docs
        let (st, ubq) = send_raw(
            Method::POST,
            "/idx_a/_update_by_query?refresh=true",
            r#"{"query":{"ids":{"values":["1"]}}}"#,
        )
        .await;
        assert_eq!(st, 200);
        assert_eq!(ubq["updated"], 1);
    }
}
