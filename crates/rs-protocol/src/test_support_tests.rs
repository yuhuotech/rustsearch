use crate::{AppState, es_router};
use axum::Router;
use axum::body::Body;
use axum::http::{HeaderMap, Method, Request, StatusCode};
use base64::Engine;
use rs_cluster::ClusterCoordinator;
use rs_common::NodeConfig;
use rs_security::SecurityManager;
use rs_storage::StorageEngine;
use rs_telemetry::Telemetry;
use serde_json::{Value, json};
use std::sync::Arc;
use std::sync::atomic::{AtomicU16, Ordering};
use std::time::Duration;
use tempfile::{TempDir, tempdir};
use tower::ServiceExt;

static NEXT_TEST_PORT: AtomicU16 = AtomicU16::new(32100);

pub fn alloc_test_port() -> u16 {
    NEXT_TEST_PORT.fetch_add(1, Ordering::Relaxed)
}

pub fn basic_auth(user: &str, pass: &str) -> String {
    format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode(format!("{user}:{pass}"))
    )
}

pub struct TestHarness {
    pub dir: TempDir,
    pub state: AppState,
    pub app: Router,
}

impl TestHarness {
    pub async fn new() -> Self {
        Self::new_inner(false, None).await
    }

    pub async fn new_with_security(bootstrap_password: &str) -> Self {
        Self::new_inner(true, Some(bootstrap_password)).await
    }

    async fn new_inner(security_enabled: bool, bootstrap_password: Option<&str>) -> Self {
        let dir = tempdir().unwrap();
        let port = alloc_test_port();
        let cfg = NodeConfig {
            data_dir: dir.path().to_path_buf(),
            transport_port: port,
            http_port: port + 1000,
            security_enabled,
            bootstrap_password: bootstrap_password.map(|s| s.to_string()),
            ..Default::default()
        };
        let engine = Arc::new(StorageEngine::open(cfg).unwrap());
        let coord = ClusterCoordinator::start(engine).await.unwrap();
        let security = Arc::new(
            SecurityManager::open(dir.path(), security_enabled, bootstrap_password).unwrap(),
        );
        let telemetry = Arc::new(Telemetry::new(100));
        let state = AppState::new(coord, security, telemetry);
        let app = es_router(state.clone()).with_state(state.clone());
        Self { dir, state, app }
    }

    pub async fn send_raw(
        &self,
        method: Method,
        uri: &str,
        auth: Option<&str>,
        body: Vec<u8>,
        content_type: &str,
        extra_headers: &[(&str, &str)],
    ) -> (StatusCode, HeaderMap, Vec<u8>) {
        let mut builder = Request::builder()
            .method(method)
            .uri(uri)
            .header("content-type", content_type);
        if let Some(a) = auth {
            builder = builder.header("authorization", a);
        }
        for &(k, v) in extra_headers {
            builder = builder.header(k, v);
        }
        let req = builder.body(Body::from(body)).unwrap();
        let resp = self.app.clone().oneshot(req).await.unwrap();
        let status = resp.status();
        let headers = resp.headers().clone();
        let bytes = axum::body::to_bytes(resp.into_body(), 16 * 1024 * 1024)
            .await
            .unwrap()
            .to_vec();
        (status, headers, bytes)
    }

    pub async fn send(&self, method: Method, uri: &str, body: Option<Value>) -> (StatusCode, Value) {
        let bytes = body
            .map(|v| serde_json::to_vec(&v).unwrap())
            .unwrap_or_default();
        let (st, _, raw) = self
            .send_raw(method, uri, None, bytes, "application/json", &[])
            .await;
        let val = serde_json::from_slice(&raw)
            .unwrap_or_else(|_| json!({ "raw": String::from_utf8_lossy(&raw) }));
        (st, val)
    }

    pub async fn send_str(
        &self,
        method: Method,
        uri: &str,
        body: &str,
        content_type: &str,
    ) -> (StatusCode, Value) {
        let (st, _, raw) = self
            .send_raw(
                method,
                uri,
                None,
                body.as_bytes().to_vec(),
                content_type,
                &[],
            )
            .await;
        let val = serde_json::from_slice(&raw)
            .unwrap_or_else(|_| json!({ "raw": String::from_utf8_lossy(&raw) }));
        (st, val)
    }

    pub async fn send_auth(
        &self,
        method: Method,
        uri: &str,
        auth: &str,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        let bytes = body
            .map(|v| serde_json::to_vec(&v).unwrap())
            .unwrap_or_default();
        let (st, _, raw) = self
            .send_raw(method, uri, Some(auth), bytes, "application/json", &[])
            .await;
        let val = serde_json::from_slice(&raw)
            .unwrap_or_else(|_| json!({ "raw": String::from_utf8_lossy(&raw) }));
        (st, val)
    }

    pub async fn send_text(&self, method: Method, uri: &str) -> (StatusCode, HeaderMap, String) {
        let (st, headers, raw) = self
            .send_raw(method, uri, None, Vec::new(), "application/json", &[])
            .await;
        (st, headers, String::from_utf8_lossy(&raw).into_owned())
    }

    pub async fn wait_task_completed(&self, task_id: &str, auth: Option<&str>) -> Value {
        let uri = format!("/_tasks/{task_id}");
        for _ in 0..100 {
            let (st, val) = match auth {
                Some(a) => self.send_auth(Method::GET, &uri, a, None).await,
                None => self.send(Method::GET, &uri, None).await,
            };
            if st == StatusCode::OK && val["completed"] == true {
                return val;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("task [{task_id}] did not complete in time");
    }
}
