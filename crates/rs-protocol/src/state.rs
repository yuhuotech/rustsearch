use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use rs_cluster::ClusterCoordinator;
use rs_common::{RsError, SimdCapabilities};
use rs_security::SecurityManager;
use rs_storage::StorageEngine;
use rs_telemetry::Telemetry;
use serde_json::{Value, json};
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
