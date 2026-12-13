use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use rs_cluster::ClusterCoordinator;
use rs_common::{RsError, SimdCapabilities};
use rs_security::{ActionPrivilege, AuthenticatedPrincipal, SecurityManager};
use rs_storage::{IndexHandle, StorageEngine};
use rs_telemetry::Telemetry;
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::sync::Arc;

#[derive(Clone)]
pub struct AppState {
    pub coord: Arc<ClusterCoordinator>,
    pub engine: Arc<StorageEngine>,
    pub security: Arc<SecurityManager>,
    pub telemetry: Arc<Telemetry>,
    pub simd: SimdCapabilities,
}

impl AppState {
    pub fn new(
        coord: Arc<ClusterCoordinator>,
        security: Arc<SecurityManager>,
        telemetry: Arc<Telemetry>,
    ) -> Self {
        let engine = coord.engine.clone();
        Self {
            coord,
            engine,
            security,
            telemetry,
            simd: SimdCapabilities::detect(),
        }
    }

    pub(crate) fn is_concrete_index_authorized(
        &self,
        principal: &AuthenticatedPrincipal,
        concrete_index: &str,
        action: ActionPrivilege,
    ) -> bool {
        if self
            .security
            .authorize_single_index(principal, concrete_index, action)
        {
            return true;
        }
        if let Some(ds_name) = self.engine.data_stream_for_backing_index(concrete_index) {
            if self
                .security
                .authorize_single_index(principal, &ds_name, action)
            {
                return true;
            }
        }
        false
    }

    /// Enforces RBAC authorization on a target index/alias/data-stream/comma-list by resolving
    /// backing indices so aliases or comma-separated multi-index paths cannot bypass index privileges.
    pub fn ensure_index_action(
        &self,
        principal: Option<&AuthenticatedPrincipal>,
        target: &str,
        action: ActionPrivilege,
    ) -> Result<(), RsError> {
        if !self.security.enabled {
            return Ok(());
        }
        let Some(p) = principal else {
            return Err(RsError::SecurityException(
                "missing authentication credentials".into(),
            ));
        };
        if self.security.is_superuser(p) {
            return Ok(());
        }
        let parts: Vec<&str> = target
            .split(',')
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .collect();
        if parts.is_empty() {
            return Err(RsError::SecurityException(format!(
                "action [{action:?}] is unauthorized for user [{}]",
                p.username
            )));
        }

        for part in parts {
            // 1. Data Stream target: authorized if stream name or all backing indices are allowed.
            let matching_ds = self.engine.get_data_streams(Some(part));
            if !part.contains('*') && !part.contains('?') && matching_ds.len() == 1 && matching_ds[0].name == part {
                let ds = &matching_ds[0];
                let allowed = self.security.authorize_single_index(p, &ds.name, action)
                    || (!ds.indices.is_empty()
                        && ds
                            .indices
                            .iter()
                            .all(|b| self.security.authorize_single_index(p, b, action)));
                if !allowed {
                    return Err(RsError::SecurityException(format!(
                        "action [{action:?}] on data stream [{}] is unauthorized for user [{}]",
                        ds.name, p.username
                    )));
                }
                continue;
            }

            // 2. Existing concrete indices / aliases / wildcards: verify every resolved concrete index.
            if let Ok(resolved) = self.engine.resolve_indices_including_closed(part) {
                if !resolved.is_empty() {
                    for h in &resolved {
                        if !self.is_concrete_index_authorized(p, &h.name, action) {
                            return Err(RsError::SecurityException(format!(
                                "action [{action:?}] on index [{}] is unauthorized for user [{}]",
                                h.name, p.username
                            )));
                        }
                    }
                    continue;
                }
            }

            // 3. Target does not exist yet (e.g. create/bulk auto-create): check literal target name.
            if !self.security.authorize_single_index(p, part, action) {
                return Err(RsError::SecurityException(format!(
                    "action [{action:?}] on target [{part}] is unauthorized for user [{}]",
                    p.username
                )));
            }
        }
        Ok(())
    }

    /// Resolves readable open indices for a search/count pattern under RBAC:
    /// - Implicit global wildcards (`_all`, `*`) are filtered to indices the principal may read.
    /// - Explicit index/alias names (including inside comma lists like `logs-1,secret_idx`)
    ///   fail with 403 `security_exception` if any resolved backing index is unauthorized.
    pub fn resolve_authorized_read_pattern(
        &self,
        principal: Option<&AuthenticatedPrincipal>,
        pattern: &str,
    ) -> Result<Vec<Arc<IndexHandle>>, RsError> {
        if !self.security.enabled {
            return self.engine.resolve_indices(pattern);
        }
        let Some(p) = principal else {
            return Err(RsError::SecurityException(
                "missing authentication credentials".into(),
            ));
        };
        if self.security.is_superuser(p) {
            return self.engine.resolve_indices(pattern);
        }

        if pattern.trim().is_empty() || pattern == "_all" || pattern == "*" {
            let all_open = self.engine.resolve_indices("_all")?;
            return Ok(all_open
                .into_iter()
                .filter(|h| self.is_concrete_index_authorized(p, &h.name, ActionPrivilege::Read))
                .collect());
        }

        let mut seen = BTreeSet::new();
        let mut out = Vec::new();
        for part in pattern.split(',').map(|s| s.trim()).filter(|s| !s.is_empty()) {
            if part == "_all" || part == "*" || part.contains('*') || part.contains('?') {
                let matched = self.engine.resolve_indices(part)?;
                let mut part_allowed = Vec::new();
                for h in matched {
                    if self.is_concrete_index_authorized(p, &h.name, ActionPrivilege::Read) {
                        part_allowed.push(h);
                    }
                }
                if part_allowed.is_empty()
                    && !self
                        .security
                        .authorize_single_index(p, part, ActionPrivilege::Read)
                {
                    return Err(RsError::SecurityException(format!(
                        "action [Read] on pattern [{part}] is unauthorized for user [{}]",
                        p.username
                    )));
                }
                for h in part_allowed {
                    if seen.insert(h.name.clone()) {
                        out.push(h);
                    }
                }
            } else {
                self.ensure_index_action(Some(p), part, ActionPrivilege::Read)?;
                for h in self.engine.resolve_indices(part)? {
                    if seen.insert(h.name.clone()) {
                        out.push(h);
                    }
                }
            }
        }
        Ok(out)
    }
}

/// Wrapper that serializes any `RsError` into an ES 8.x compliant HTTP error response.
pub struct ApiError(pub RsError);

impl From<RsError> for ApiError {
    fn from(err: RsError) -> Self {
        Self(err)
    }
}

impl From<serde_json::Error> for ApiError {
    fn from(err: serde_json::Error) -> Self {
        Self(RsError::Json(err))
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let status =
            StatusCode::from_u16(self.0.status_code()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        let body = serde_json::to_vec(&self.0.to_es_json()).unwrap_or_default();
        let mut resp = (status, body).into_response();
        resp.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json; charset=utf-8"),
        );
        resp
    }
}

pub fn es_security_error(status: StatusCode, reason: &str) -> Response {
    let body = serde_json::to_vec(&json!({
        "error": {
            "root_cause": [{ "type": "security_exception", "reason": reason }],
            "type": "security_exception",
            "reason": reason
        },
        "status": status.as_u16()
    }))
    .unwrap_or_default();
    let mut resp = (status, body).into_response();
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json; charset=utf-8"),
    );
    if status == StatusCode::UNAUTHORIZED {
        resp.headers_mut().insert(
            header::WWW_AUTHENTICATE,
            HeaderValue::from_static("Basic realm=\"rustsearch\" charset=\"UTF-8\""),
        );
    }
    resp
}

pub fn es_json(status: StatusCode, val: Value) -> Response {
    let body = serde_json::to_vec(&val).unwrap_or_default();
    let mut resp = (status, body).into_response();
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json; charset=utf-8"),
    );
    resp
}

pub fn es_ok(val: Value) -> Response {
    es_json(StatusCode::OK, val)
}

pub fn parse_refresh_param(refresh: Option<&str>) -> bool {
    matches!(refresh, Some("true") | Some("wait_for") | Some(""))
}

#[cfg(test)]
#[path = "state_tests.rs"]
mod state_tests;
