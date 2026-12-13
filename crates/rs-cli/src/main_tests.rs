use super::*;
use std::collections::HashMap;
use std::sync::{LazyLock, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::RwLock;

static ENV_LOCK: LazyLock<RwLock<()>> = LazyLock::new(|| RwLock::new(()));

struct EnvGuard {
    saved: Vec<(String, Option<String>)>,
}

impl EnvGuard {
    fn new() -> Self {
        Self { saved: Vec::new() }
    }

    fn set(&mut self, key: &str, val: Option<&str>) {
        if !self.saved.iter().any(|(k, _)| k == key) {
            self.saved.push((key.to_string(), std::env::var(key).ok()));
        }
        // SAFETY: callers hold ENV_LOCK.write() so no other test reads/writes env concurrently.
        unsafe {
            match val {
                Some(v) => std::env::set_var(key, v),
                None => std::env::remove_var(key),
            }
        }
    }
}

impl Drop for EnvGuard {
    fn drop(&mut self) {
        for (k, orig) in self.saved.iter().rev() {
            // SAFETY: still executed while ENV_LOCK.write() guard is alive in caller scope.
            unsafe {
                match orig {
                    Some(v) => std::env::set_var(k, v),
                    None => std::env::remove_var(k),
                }
            }
        }
    }
}

#[derive(Debug, Clone)]
struct StubRequest {
    method: String,
    target: String,
    headers: HashMap<String, String>,
    body: Vec<u8>,
}

impl StubRequest {
    fn header(&self, key: &str) -> Option<&str> {
        self.headers.get(&key.to_ascii_lowercase()).map(String::as_str)
    }

    fn body_str(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }

    fn body_json(&self) -> Value {
        serde_json::from_slice(&self.body).expect("request body should be valid JSON")
    }
}

struct StubResponse {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl StubResponse {
    fn json(status: u16, value: Value) -> Self {
        Self {
            status,
            headers: vec![("Content-Type".into(), "application/json".into())],
            body: serde_json::to_vec(&value).unwrap(),
        }
    }

    fn raw(status: u16, headers: Vec<(&str, &str)>, body: impl Into<Vec<u8>>) -> Self {
        Self {
            status,
            headers: headers
                .into_iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
            body: body.into(),
        }
    }
}

fn reason_phrase(status: u16) -> &'static str {
    match status {
        200 => "OK",
        201 => "Created",
        400 => "Bad Request",
        401 => "Unauthorized",
        404 => "Not Found",
        500 => "Internal Server Error",
        503 => "Service Unavailable",
        _ => "Status",
    }
}

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

async fn read_http_request(stream: &mut TcpStream) -> Option<StubRequest> {
    let mut buf = Vec::with_capacity(4096);
    let mut tmp = [0u8; 4096];

    let header_end = loop {
        if let Some(pos) = find_subslice(&buf, b"\r\n\r\n") {
            break pos + 4;
        }
        let n = stream.read(&mut tmp).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&tmp[..n]);
    };

    let header_str = String::from_utf8_lossy(&buf[..header_end - 4]);
    let mut lines = header_str.split("\r\n");
    let req_line = lines.next()?;
    let mut parts = req_line.split_whitespace();
    let method = parts.next()?.to_string();
    let target = parts.next()?.to_string();

    let mut headers = HashMap::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
        }
    }

    let is_chunked = headers
        .get("transfer-encoding")
        .is_some_and(|v| v.to_ascii_lowercase().contains("chunked"));

    let body = if is_chunked {
        let mut raw = buf[header_end..].to_vec();
        let mut decoded = Vec::new();
        let mut offset = 0usize;
        loop {
            while find_subslice(&raw[offset..], b"\r\n").is_none() {
                let n = stream.read(&mut tmp).await.ok()?;
                if n == 0 {
                    break;
                }
                raw.extend_from_slice(&tmp[..n]);
            }
            let line_rel = find_subslice(&raw[offset..], b"\r\n")?;
            let size_hex = String::from_utf8_lossy(&raw[offset..offset + line_rel]);
            let chunk_size = usize::from_str_radix(size_hex.trim(), 16).ok()?;
            offset += line_rel + 2;
            if chunk_size == 0 {
                break;
            }
            while raw.len() < offset + chunk_size + 2 {
                let n = stream.read(&mut tmp).await.ok()?;
                if n == 0 {
                    break;
                }
                raw.extend_from_slice(&tmp[..n]);
            }
            decoded.extend_from_slice(&raw[offset..offset + chunk_size]);
            offset += chunk_size + 2;
        }
        decoded
    } else if let Some(cl) = headers.get("content-length").and_then(|v| v.parse::<usize>().ok()) {
        while buf.len() < header_end + cl {
            let n = stream.read(&mut tmp).await.ok()?;
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&tmp[..n]);
        }
        buf[header_end..(header_end + cl).min(buf.len())].to_vec()
    } else {
        Vec::new()
    };

    Some(StubRequest {
        method,
        target,
        headers,
        body,
    })
}

struct StubServer {
    url: String,
    handle: tokio::task::JoinHandle<()>,
}

impl StubServer {
    async fn start<F>(handler: F) -> Self
    where
        F: Fn(StubRequest) -> StubResponse + Send + Sync + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handler = Arc::new(handler);
        let handle = tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let h = handler.clone();
                tokio::spawn(async move {
                    let Some(req) = read_http_request(&mut stream).await else {
                        return;
                    };
                    let resp = h(req);
                    let mut out = format!(
                        "HTTP/1.1 {} {}\r\nContent-Length: {}\r\nConnection: close\r\n",
                        resp.status,
                        reason_phrase(resp.status),
                        resp.body.len()
                    )
                    .into_bytes();
                    for (k, v) in resp.headers {
                        out.extend_from_slice(format!("{k}: {v}\r\n").as_bytes());
                    }
                    out.extend_from_slice(b"\r\n");
                    out.extend_from_slice(&resp.body);
                    let _ = stream.write_all(&out).await;
                    let _ = stream.flush().await;
                    let _ = stream.shutdown().await;
                });
            }
        });
        Self {
            url: format!("http://{addr}"),
            handle,
        }
    }
}

impl Drop for StubServer {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

#[test]
fn test_rsctl_ndjson_escaping_path_encoding_bench_validation_and_bulk_errors() {
    // 1. NDJSON metadata escaping prevents JSON/NDJSON injection
    let meta = format_bulk_index_meta_line("my-idx", "a\"b\\c\nd").unwrap();
    assert_eq!(meta.matches('\n').count(), 1);
    let parsed: Value = serde_json::from_str(meta.trim()).unwrap();
    assert_eq!(parsed["index"]["_index"], "my-idx");
    assert_eq!(parsed["index"]["_id"], "a\"b\\c\nd");

    // 2. Path segment encoding handles reserved URI characters
    assert_eq!(encode_path_segment("a/b?c#d e%f"), "a%2Fb%3Fc%23d%20e%25f");
    assert_eq!(encode_path_segment("logs-2026_01.0"), "logs-2026_01.0");

    // 3. Bench parameter validation & safe percentile computation
    assert!(validate_bench_params(0, 1).is_err());
    assert!(validate_bench_params(10, 0).is_err());
    assert!(validate_bench_params(10, 1).is_ok());
    assert!(compute_latency_percentiles(&mut []).is_none());
    let mut lats = [5.0, f64::NAN, 1.0, 10.0];
    assert!(compute_latency_percentiles(&mut lats).is_some());

    // 4. Bulk error inspection catches HTTP 200 responses with item errors
    assert!(check_bulk_response_for_errors(&json!({"errors": false, "items": []})).is_ok());
    let err = check_bulk_response_for_errors(&json!({
        "errors": true,
        "items": [{"index": {"status": 400, "error": {"type": "mapper_parsing_exception"}}}]
    }))
    .unwrap_err();
    assert!(err.to_string().contains("mapper_parsing_exception"));

    // Fallback error message when `errors: true` has no structured item error
    let unknown_err = check_bulk_response_for_errors(&json!({
        "errors": true,
        "items": [{"index": {"status": 201}}]
    }))
    .unwrap_err();
    assert!(unknown_err.to_string().contains("unknown bulk item error"));
}

#[test]
fn test_cli_parse_subcommands_and_defaults() {
    let cli = Cli::try_parse_from(["rsctl", "health"]).unwrap();
    assert_eq!(cli.url, "http://127.0.0.1:9200");
    assert!(cli.auth.is_none());
    assert!(!cli.insecure);
    assert!(matches!(cli.cmd, Command::Health));

    let cli = Cli::try_parse_from([
        "rsctl",
        "--url",
        "https://es.local:9200",
        "--auth",
        "ApiKey abc",
        "--insecure",
        "bench",
        "--index",
        "logs",
        "--docs",
        "20",
        "--batch",
        "5",
        "--shards",
        "2",
        "--concurrency",
        "3",
        "--queries",
        "4",
    ])
    .unwrap();
    assert_eq!(cli.url, "https://es.local:9200");
    assert_eq!(cli.auth.as_deref(), Some("ApiKey abc"));
    assert!(cli.insecure);
    match cli.cmd {
        Command::Bench {
            index,
            docs,
            batch,
            shards,
            concurrency,
            queries,
        } => {
            assert_eq!(index, "logs");
            assert_eq!(docs, 20);
            assert_eq!(batch, 5);
            assert_eq!(shards, 2);
            assert_eq!(concurrency, 3);
            assert_eq!(queries, 4);
        }
        other => panic!("unexpected command: {other:?}"),
    }

    let cli = Cli::try_parse_from([
        "rsctl",
        "migrate",
        "--source",
        "http://src:9200",
        "--target",
        "http://dst:9200",
        "--index",
        "orders",
    ])
    .unwrap();
    match cli.cmd {
        Command::Migrate {
            source,
            target,
            index,
            target_index,
            source_auth,
            target_auth,
            batch,
            verify,
        } => {
            assert_eq!(source, "http://src:9200");
            assert_eq!(target, "http://dst:9200");
            assert_eq!(index, "orders");
            assert!(target_index.is_none());
            assert!(source_auth.is_none());
            assert!(target_auth.is_none());
            assert_eq!(batch, 2_000);
            assert!(verify);
        }
        other => panic!("unexpected command: {other:?}"),
    }
}

#[tokio::test]
async fn test_resolve_auth_precedence_and_env_fallback() {
    let _lock = ENV_LOCK.write().await;
    let mut env = EnvGuard::new();
    let key = "RSCTL_UNIT_TEST_AUTH_KEY";

    // CLI value takes precedence over env var
    env.set(key, Some("Basic from_env"));
    assert_eq!(
        resolve_auth(Some("ApiKey from_cli".to_string()), key),
        Some("ApiKey from_cli".to_string())
    );

    // Env fallback trims surrounding whitespace
    env.set(key, Some("  Bearer token-123 \t\n "));
    assert_eq!(resolve_auth(None, key), Some("Bearer token-123".to_string()));

    // Empty env var is ignored
    env.set(key, Some(""));
    assert_eq!(resolve_auth(None, key), None);

    // Whitespace-only env var is ignored
    env.set(key, Some("   \t\r\n  "));
    assert_eq!(resolve_auth(None, key), None);

    // Unset env var returns None
    env.set(key, None);
    assert_eq!(resolve_auth(None, key), None);
}

#[tokio::test]
async fn test_ensure_json_ok_success_http_error_and_invalid_json() {
    let _lock = ENV_LOCK.read().await;
    let server = StubServer::start(|req| match req.target.as_str() {
        "/ok" => StubResponse::json(200, json!({"status": "green", "nodes": 3})),
        "/fail" => StubResponse::raw(502, vec![("Content-Type", "text/plain")], "bad upstream"),
        "/bad-json" => StubResponse::raw(
            200,
            vec![("Content-Type", "application/json")],
            "{not valid json",
        ),
        _ => StubResponse::raw(404, vec![], "not found"),
    })
    .await;

    let client = reqwest::Client::new();

    // 200 JSON succeeds
    let resp = client.get(format!("{}/ok", server.url)).send().await.unwrap();
    let val = ensure_json_ok(resp, "GET /ok").await.unwrap();
    assert_eq!(val["status"], "green");
    assert_eq!(val["nodes"], 3);

    // Non-2xx returns error with context, status code, and body text
    let resp = client
        .get(format!("{}/fail", server.url))
        .send()
        .await
        .unwrap();
    let err = ensure_json_ok(resp, "GET /fail").await.unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("GET /fail failed with HTTP 502"), "got: {msg}");
    assert!(msg.contains("bad upstream"), "got: {msg}");

    // 200 with invalid JSON fails to deserialize
    let resp = client
        .get(format!("{}/bad-json", server.url))
        .send()
        .await
        .unwrap();
    assert!(ensure_json_ok(resp, "GET /bad-json").await.is_err());
}

#[tokio::test]
async fn test_health_with_auth_and_protocol_headers() {
    let _lock = ENV_LOCK.read().await;
    let recorded = Arc::new(Mutex::new(Vec::<StubRequest>::new()));
    let rec_clone = recorded.clone();

    let server = StubServer::start(move |req| {
        rec_clone.lock().unwrap().push(req.clone());
        match (req.method.as_str(), req.target.as_str()) {
            ("GET", "/") => StubResponse::raw(
                200,
                vec![
                    ("X-Elastic-Product", "Elasticsearch"),
                    (
                        "Content-Type",
                        "application/vnd.elasticsearch+json; compatible-with=8",
                    ),
                ],
                serde_json::to_vec(&json!({"name": "node-1", "version": {"number": "8.15.0"}}))
                    .unwrap(),
            ),
            ("GET", "/_cluster/health") => {
                StubResponse::json(200, json!({"cluster_name": "rustsearch", "status": "green"}))
            }
            _ => StubResponse::raw(404, vec![], "unexpected"),
        }
    })
    .await;

    let cli = Cli {
        url: format!("{}/", server.url),
        auth: Some("ApiKey health-token".to_string()),
        insecure: false,
        cmd: Command::Health,
    };
    run_cli(cli).await.unwrap();

    let reqs = recorded.lock().unwrap();
    assert_eq!(reqs.len(), 2);
    assert_eq!(reqs[0].method, "GET");
    assert_eq!(reqs[0].target, "/");
    assert_eq!(
        reqs[0].header("accept"),
        Some("application/vnd.elasticsearch+json; compatible-with=8")
    );
    assert_eq!(reqs[0].header("authorization"), Some("ApiKey health-token"));

    assert_eq!(reqs[1].method, "GET");
    assert_eq!(reqs[1].target, "/_cluster/health");
    assert_eq!(reqs[1].header("authorization"), Some("ApiKey health-token"));
}

#[tokio::test]
async fn test_health_without_auth_and_missing_headers() {
    let _lock = ENV_LOCK.read().await;
    let recorded = Arc::new(Mutex::new(Vec::<StubRequest>::new()));
    let rec_clone = recorded.clone();

    let server = StubServer::start(move |req| {
        rec_clone.lock().unwrap().push(req.clone());
        match req.target.as_str() {
            "/" => StubResponse::raw(200, vec![], br#"{"name":"node-no-headers"}"#.to_vec()),
            "/_cluster/health" => StubResponse::json(200, json!({"status": "yellow"})),
            _ => StubResponse::raw(404, vec![], "unexpected"),
        }
    })
    .await;

    let cli = Cli {
        url: server.url.clone(),
        auth: None,
        insecure: false,
        cmd: Command::Health,
    };
    run_cli(cli).await.unwrap();

    let reqs = recorded.lock().unwrap();
    assert_eq!(reqs.len(), 2);
    assert!(reqs[0].header("authorization").is_none());
    assert!(reqs[1].header("authorization").is_none());
}

#[tokio::test]
async fn test_health_root_failure_and_cluster_health_failure() {
    let _lock = ENV_LOCK.read().await;

    // 1. GET / fails with 500
    let server_root_err = StubServer::start(|_| {
        StubResponse::raw(500, vec![("Content-Type", "text/plain")], "root down")
    })
    .await;
    let err = run_cli(Cli {
        url: server_root_err.url.clone(),
        auth: None,
        insecure: false,
        cmd: Command::Health,
    })
    .await
    .unwrap_err();
    assert!(err.to_string().contains("GET / failed with HTTP 500"));

    // 2. GET / succeeds, GET /_cluster/health fails with 503
    let server_health_err = StubServer::start(|req| match req.target.as_str() {
        "/" => StubResponse::json(200, json!({"name": "node-1"})),
        "/_cluster/health" => {
            StubResponse::raw(503, vec![("Content-Type", "text/plain")], "red cluster")
        }
        _ => StubResponse::raw(404, vec![], ""),
    })
    .await;
    let err = run_cli(Cli {
        url: server_health_err.url.clone(),
        auth: None,
        insecure: false,
        cmd: Command::Health,
    })
    .await
    .unwrap_err();
    assert!(
        err.to_string()
            .contains("GET /_cluster/health failed with HTTP 503")
    );
}

#[tokio::test]
async fn test_bench_rejects_invalid_params() {
    let _lock = ENV_LOCK.read().await;

    let err = run_cli(Cli {
        url: "http://127.0.0.1:1".to_string(),
        auth: None,
        insecure: false,
        cmd: Command::Bench {
            index: "bench".to_string(),
            docs: 10,
            batch: 0,
            shards: 1,
            concurrency: 1,
            queries: 1,
        },
    })
    .await
    .unwrap_err();
    assert!(err.to_string().contains("--batch must be >= 1"));

    let err = run_cli(Cli {
        url: "http://127.0.0.1:1".to_string(),
        auth: None,
        insecure: false,
        cmd: Command::Bench {
            index: "bench".to_string(),
            docs: 10,
            batch: 5,
            shards: 0,
            concurrency: 1,
            queries: 1,
        },
    })
    .await
    .unwrap_err();
    assert!(err.to_string().contains("--shards must be >= 1"));
}

#[tokio::test]
async fn test_bench_concurrent_ingest_and_workloads_with_auth() {
    let _lock = ENV_LOCK.read().await;

    #[derive(Default)]
    struct BenchState {
        deleted: bool,
        created_shards: Option<u64>,
        ingested_ids: Vec<String>,
        saw_status_200: bool,
        saw_status_500: bool,
        refreshed: bool,
        search_calls: usize,
        auth_headers: Vec<Option<String>>,
    }

    let state = Arc::new(Mutex::new(BenchState::default()));
    let st_clone = state.clone();

    let server = StubServer::start(move |req| {
        let mut st = st_clone.lock().unwrap();
        st.auth_headers
            .push(req.header("authorization").map(ToString::to_string));

        match (req.method.as_str(), req.target.as_str()) {
            ("DELETE", "/bench-logs") => {
                st.deleted = true;
                StubResponse::json(200, json!({"acknowledged": true}))
            }
            ("PUT", "/bench-logs") => {
                let body = req.body_json();
                st.created_shards = body["settings"]["number_of_shards"].as_u64();
                StubResponse::json(200, json!({"acknowledged": true}))
            }
            ("POST", "/_bulk") => {
                assert_eq!(
                    req.header("content-type"),
                    Some("application/x-ndjson")
                );
                let text = req.body_str();
                let mut lines = text.lines();
                while let (Some(meta_line), Some(doc_line)) = (lines.next(), lines.next()) {
                    let meta: Value = serde_json::from_str(meta_line).unwrap();
                    let doc: Value = serde_json::from_str(doc_line).unwrap();
                    st.ingested_ids
                        .push(meta["index"]["_id"].as_str().unwrap().to_string());
                    match doc["status"].as_i64() {
                        Some(200) => st.saw_status_200 = true,
                        Some(500) => st.saw_status_500 = true,
                        other => panic!("unexpected bench doc status: {other:?}"),
                    }
                }
                StubResponse::json(200, json!({"errors": false, "items": []}))
            }
            ("POST", "/bench-logs/_refresh") => {
                st.refreshed = true;
                StubResponse::json(200, json!({"_shards": {"total": 2, "successful": 2}}))
            }
            ("POST", "/bench-logs/_search") => {
                st.search_calls += 1;
                StubResponse::json(200, json!({"hits": {"total": {"value": 50}, "hits": []}}))
            }
            (m, t) => StubResponse::raw(404, vec![], format!("unexpected {m} {t}")),
        }
    })
    .await;

    run_cli(Cli {
        url: server.url.clone(),
        auth: Some("Basic bench-secret".to_string()),
        insecure: false,
        cmd: Command::Bench {
            index: "bench-logs".to_string(),
            docs: 50,
            batch: 10,
            shards: 2,
            concurrency: 2,
            queries: 2,
        },
    })
    .await
    .unwrap();

    let st = state.lock().unwrap();
    assert!(st.deleted);
    assert_eq!(st.created_shards, Some(2));
    assert_eq!(st.ingested_ids.len(), 50);
    assert!(st.saw_status_200);
    assert!(st.saw_status_500);
    assert!(st.refreshed);
    // 3 workloads * 2 queries each
    assert_eq!(st.search_calls, 6);
    assert!(
        st.auth_headers
            .iter()
            .all(|h| h.as_deref() == Some("Basic bench-secret"))
    );
}

#[tokio::test]
async fn test_bench_queries_zero_and_excess_concurrency_without_auth() {
    let _lock = ENV_LOCK.read().await;
    let search_calls = Arc::new(Mutex::new(0usize));
    let bulk_docs = Arc::new(Mutex::new(0usize));
    let sc = search_calls.clone();
    let bd = bulk_docs.clone();

    let server = StubServer::start(move |req| {
        assert!(req.header("authorization").is_none());
        match (req.method.as_str(), req.target.as_str()) {
            ("DELETE", "/bench%20idx") => StubResponse::raw(404, vec![], "not found"),
            ("PUT", "/bench%20idx") => StubResponse::json(200, json!({"acknowledged": true})),
            ("POST", "/_bulk") => {
                let count = req.body_str().lines().count() / 2;
                *bd.lock().unwrap() += count;
                StubResponse::json(200, json!({"errors": false, "items": []}))
            }
            ("POST", "/bench%20idx/_refresh") => StubResponse::json(200, json!({"_shards": {}})),
            ("POST", "/bench%20idx/_search") => {
                *sc.lock().unwrap() += 1;
                StubResponse::json(200, json!({"hits": {"total": {"value": 0}}}))
            }
            (m, t) => StubResponse::raw(404, vec![], format!("unexpected {m} {t}")),
        }
    })
    .await;

    // docs=2 with concurrency=4 triggers `start_id >= end_id` continue branch,
    // and queries=0 triggers early return before workloads.
    run_cli(Cli {
        url: server.url.clone(),
        auth: None,
        insecure: true,
        cmd: Command::Bench {
            index: "bench idx".to_string(),
            docs: 2,
            batch: 10,
            shards: 1,
            concurrency: 4,
            queries: 0,
        },
    })
    .await
    .unwrap();

    assert_eq!(*bulk_docs.lock().unwrap(), 2);
    assert_eq!(*search_calls.lock().unwrap(), 0);
}

#[tokio::test]
async fn test_bench_create_index_failure() {
    let _lock = ENV_LOCK.read().await;
    let server = StubServer::start(|req| match (req.method.as_str(), req.target.as_str()) {
        ("DELETE", "/fail-idx") => StubResponse::json(200, json!({"acknowledged": true})),
        ("PUT", "/fail-idx") => StubResponse::raw(500, vec![], "disk full"),
        _ => StubResponse::raw(404, vec![], ""),
    })
    .await;

    let err = run_cli(Cli {
        url: server.url.clone(),
        auth: None,
        insecure: false,
        cmd: Command::Bench {
            index: "fail-idx".to_string(),
            docs: 5,
            batch: 5,
            shards: 1,
            concurrency: 1,
            queries: 1,
        },
    })
    .await
    .unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("create index failed"), "got: {msg}");
    assert!(msg.contains("disk full"), "got: {msg}");
}

#[tokio::test]
async fn test_bench_bulk_item_errors_failure() {
    let _lock = ENV_LOCK.read().await;
    let server = StubServer::start(|req| match (req.method.as_str(), req.target.as_str()) {
        ("DELETE", "/bulk-err") => StubResponse::json(200, json!({"acknowledged": true})),
        ("PUT", "/bulk-err") => StubResponse::json(200, json!({"acknowledged": true})),
        ("POST", "/_bulk") => StubResponse::json(
            200,
            json!({
                "errors": true,
                "items": [{"index": {"status": 429, "error": {"type": "es_rejected_execution_exception"}}}]
            }),
        ),
        _ => StubResponse::raw(404, vec![], ""),
    })
    .await;

    let err = run_cli(Cli {
        url: server.url.clone(),
        auth: None,
        insecure: false,
        cmd: Command::Bench {
            index: "bulk-err".to_string(),
            docs: 5,
            batch: 5,
            shards: 1,
            concurrency: 1,
            queries: 1,
        },
    })
    .await
    .unwrap_err();
    assert!(err.to_string().contains("es_rejected_execution_exception"));
}

#[tokio::test]
async fn test_bench_search_failure() {
    let _lock = ENV_LOCK.read().await;
    let server = StubServer::start(|req| match (req.method.as_str(), req.target.as_str()) {
        ("DELETE", "/search-err") => StubResponse::json(200, json!({"acknowledged": true})),
        ("PUT", "/search-err") => StubResponse::json(200, json!({"acknowledged": true})),
        ("POST", "/_bulk") => StubResponse::json(200, json!({"errors": false, "items": []})),
        ("POST", "/search-err/_refresh") => StubResponse::json(200, json!({"_shards": {}})),
        ("POST", "/search-err/_search") => StubResponse::raw(500, vec![], "query timeout"),
        _ => StubResponse::raw(404, vec![], ""),
    })
    .await;

    let err = run_cli(Cli {
        url: server.url.clone(),
        auth: None,
        insecure: false,
        cmd: Command::Bench {
            index: "search-err".to_string(),
            docs: 2,
            batch: 2,
            shards: 1,
            concurrency: 1,
            queries: 1,
        },
    })
    .await
    .unwrap_err();
    assert!(err.to_string().contains("POST /_search failed with HTTP 500"));
}

#[tokio::test]
async fn test_migrate_rejects_zero_batch() {
    let _lock = ENV_LOCK.read().await;
    let err = run_cli(Cli {
        url: "http://127.0.0.1:1".to_string(),
        auth: None,
        insecure: false,
        cmd: Command::Migrate {
            source: "http://127.0.0.1:1".to_string(),
            target: "http://127.0.0.1:2".to_string(),
            index: "src".to_string(),
            target_index: None,
            source_auth: None,
            target_auth: None,
            batch: 0,
            verify: true,
        },
    })
    .await
    .unwrap_err();
    assert!(err.to_string().contains("--batch must be >= 1"));
}

#[tokio::test]
async fn test_migrate_multipage_scroll_separate_auth_and_verify_pass() {
    let _lock = ENV_LOCK.read().await;

    // 7 documents (> 5 sample limit) split across 3 scroll pages (3 + 3 + 1 + empty),
    // including a doc id with '/' to exercise URL segment encoding during verify.
    let docs: Vec<(String, Value)> = vec![
        ("doc/1".into(), json!({"title": "one", "n": 1})),
        ("doc-2".into(), json!({"title": "two", "n": 2})),
        ("doc-3".into(), json!({"title": "three", "n": 3})),
        ("doc-4".into(), json!({"title": "four", "n": 4})),
        ("doc-5".into(), json!({"title": "five", "n": 5})),
        ("doc-6".into(), json!({"title": "six", "n": 6})),
        ("doc-7".into(), json!({"title": "seven", "n": 7})),
    ];

    #[derive(Default)]
    struct SrcState {
        scroll_step: usize,
        deleted_scroll_ids: Vec<String>,
        auth_headers: Vec<Option<String>>,
    }
    let src_state = Arc::new(Mutex::new(SrcState::default()));
    let ss = src_state.clone();
    let docs_src = docs.clone();

    let source_server = StubServer::start(move |req| {
        let mut st = ss.lock().unwrap();
        st.auth_headers
            .push(req.header("authorization").map(ToString::to_string));

        match (req.method.as_str(), req.target.as_str()) {
            ("GET", "/src-idx/_mapping") => StubResponse::json(
                200,
                json!({
                    "src-idx": {
                        "mappings": {
                            "properties": {
                                "title": {"type": "text"},
                                "n": {"type": "long"}
                            }
                        }
                    }
                }),
            ),
            ("POST", "/src-idx/_search?scroll=2m") => {
                let body = req.body_json();
                assert_eq!(body["size"], 3);
                st.scroll_step = 1;
                let hits: Vec<Value> = docs_src[0..3]
                    .iter()
                    .map(|(id, src)| json!({"_id": id, "_source": src}))
                    .collect();
                StubResponse::json(
                    200,
                    json!({"_scroll_id": "scroll-1", "hits": {"hits": hits}}),
                )
            }
            ("POST", "/_search/scroll") => {
                let body = req.body_json();
                let sid = body["scroll_id"].as_str().unwrap();
                match st.scroll_step {
                    1 => {
                        assert_eq!(sid, "scroll-1");
                        st.scroll_step = 2;
                        let hits: Vec<Value> = docs_src[3..6]
                            .iter()
                            .map(|(id, src)| json!({"_id": id, "_source": src}))
                            .collect();
                        StubResponse::json(
                            200,
                            json!({"_scroll_id": "scroll-2", "hits": {"hits": hits}}),
                        )
                    }
                    2 => {
                        assert_eq!(sid, "scroll-2");
                        st.scroll_step = 3;
                        let hits: Vec<Value> = docs_src[6..7]
                            .iter()
                            .map(|(id, src)| json!({"_id": id, "_source": src}))
                            .collect();
                        StubResponse::json(
                            200,
                            json!({"_scroll_id": "scroll-3", "hits": {"hits": hits}}),
                        )
                    }
                    _ => {
                        assert_eq!(sid, "scroll-3");
                        StubResponse::json(
                            200,
                            json!({"_scroll_id": "scroll-3", "hits": {"hits": []}}),
                        )
                    }
                }
            }
            ("DELETE", "/_search/scroll") => {
                let body = req.body_json();
                st.deleted_scroll_ids
                    .push(body["scroll_id"].as_str().unwrap().to_string());
                StubResponse::json(200, json!({"succeeded": true}))
            }
            ("GET", "/src-idx/_count") => {
                StubResponse::json(200, json!({"count": docs_src.len()}))
            }
            (m, t) => StubResponse::raw(404, vec![], format!("unexpected src {m} {t}")),
        }
    })
    .await;

    #[derive(Default)]
    struct DstState {
        created_mappings: Option<Value>,
        stored_docs: HashMap<String, Value>,
        refreshed: bool,
        verified_paths: Vec<String>,
        auth_headers: Vec<Option<String>>,
    }
    let dst_state = Arc::new(Mutex::new(DstState::default()));
    let ds = dst_state.clone();

    let target_server = StubServer::start(move |req| {
        let mut st = ds.lock().unwrap();
        st.auth_headers
            .push(req.header("authorization").map(ToString::to_string));

        match (req.method.as_str(), req.target.as_str()) {
            ("PUT", "/dst-idx") => {
                st.created_mappings = Some(req.body_json()["mappings"].clone());
                StubResponse::json(200, json!({"acknowledged": true}))
            }
            ("POST", "/_bulk") => {
                assert_eq!(req.header("content-type"), Some("application/x-ndjson"));
                let text = req.body_str();
                let mut lines = text.lines();
                while let (Some(meta_line), Some(doc_line)) = (lines.next(), lines.next()) {
                    let meta: Value = serde_json::from_str(meta_line).unwrap();
                    assert_eq!(meta["index"]["_index"], "dst-idx");
                    let id = meta["index"]["_id"].as_str().unwrap().to_string();
                    let doc: Value = serde_json::from_str(doc_line).unwrap();
                    st.stored_docs.insert(id, doc);
                }
                StubResponse::json(200, json!({"errors": false, "items": []}))
            }
            ("POST", "/dst-idx/_refresh") => {
                st.refreshed = true;
                StubResponse::json(200, json!({"_shards": {"successful": 1}}))
            }
            ("GET", "/dst-idx/_count") => {
                StubResponse::json(200, json!({"count": st.stored_docs.len()}))
            }
            ("GET", path) if path.starts_with("/dst-idx/_doc/") => {
                st.verified_paths.push(path.to_string());
                let raw_id = &path["/dst-idx/_doc/".len()..];
                let decoded_id = raw_id.replace("%2F", "/");
                if let Some(doc) = st.stored_docs.get(&decoded_id) {
                    StubResponse::json(200, json!({"_id": decoded_id, "_source": doc}))
                } else {
                    StubResponse::raw(404, vec![], "missing doc")
                }
            }
            (m, t) => StubResponse::raw(404, vec![], format!("unexpected dst {m} {t}")),
        }
    })
    .await;

    run_cli(Cli {
        url: "http://127.0.0.1:9200".to_string(),
        auth: None,
        insecure: false,
        cmd: Command::Migrate {
            source: format!("{}/", source_server.url),
            target: format!("{}/", target_server.url),
            index: "src-idx".to_string(),
            target_index: Some("dst-idx".to_string()),
            source_auth: Some("Basic src-cred".to_string()),
            target_auth: Some("ApiKey dst-cred".to_string()),
            batch: 3,
            verify: true,
        },
    })
    .await
    .unwrap();

    let ss = src_state.lock().unwrap();
    assert_eq!(ss.deleted_scroll_ids, vec!["scroll-3".to_string()]);
    assert!(
        ss.auth_headers
            .iter()
            .all(|h| h.as_deref() == Some("Basic src-cred"))
    );

    let ds = dst_state.lock().unwrap();
    assert_eq!(
        ds.created_mappings.as_ref().unwrap()["properties"]["title"]["type"],
        "text"
    );
    assert_eq!(ds.stored_docs.len(), 7);
    assert!(ds.refreshed);
    // Only the first 5 docs are sampled; first doc id "doc/1" must be URL-encoded.
    assert_eq!(ds.verified_paths.len(), 5);
    assert_eq!(ds.verified_paths[0], "/dst-idx/_doc/doc%2F1");
    assert!(
        ds.auth_headers
            .iter()
            .all(|h| h.as_deref() == Some("ApiKey dst-cred"))
    );
}

#[tokio::test]
async fn test_migrate_tolerates_existing_target_index_400_and_skips_verify() {
    let _lock = ENV_LOCK.read().await;
    let verify_called = Arc::new(Mutex::new(false));
    let vc_src = verify_called.clone();
    let vc_dst = verify_called.clone();

    let source_server = StubServer::start(move |req| {
        assert!(req.header("authorization").is_none());
        match (req.method.as_str(), req.target.as_str()) {
            // Missing index key in _mapping falls back to `{}`
            ("GET", "/same-idx/_mapping") => StubResponse::json(200, json!({})),
            ("POST", "/same-idx/_search?scroll=2m") => StubResponse::json(
                200,
                json!({
                    "_scroll_id": "s1",
                    "hits": {"hits": [{"_id": "1", "_source": {"a": 1}}]}
                }),
            ),
            ("POST", "/_search/scroll") => {
                StubResponse::json(200, json!({"hits": {"hits": []}}))
            }
            ("DELETE", "/_search/scroll") => StubResponse::json(200, json!({"succeeded": true})),
            ("GET", "/same-idx/_count") => {
                *vc_src.lock().unwrap() = true;
                StubResponse::json(200, json!({"count": 1}))
            }
            (m, t) => StubResponse::raw(404, vec![], format!("unexpected src {m} {t}")),
        }
    })
    .await;

    let target_server = StubServer::start(move |req| {
        assert!(req.header("authorization").is_none());
        match (req.method.as_str(), req.target.as_str()) {
            // 400 resource_already_exists_exception is tolerated
            ("PUT", "/same-idx") => StubResponse::json(
                400,
                json!({"error": {"type": "resource_already_exists_exception"}}),
            ),
            ("POST", "/_bulk") => StubResponse::json(200, json!({"errors": false, "items": []})),
            ("POST", "/same-idx/_refresh") => StubResponse::json(200, json!({"_shards": {}})),
            ("GET", p) if p.contains("_count") || p.contains("_doc") => {
                *vc_dst.lock().unwrap() = true;
                StubResponse::json(200, json!({}))
            }
            (m, t) => StubResponse::raw(404, vec![], format!("unexpected dst {m} {t}")),
        }
    })
    .await;

    run_cli(Cli {
        url: "http://127.0.0.1:9200".to_string(),
        auth: None,
        insecure: false,
        cmd: Command::Migrate {
            source: source_server.url.clone(),
            target: target_server.url.clone(),
            index: "same-idx".to_string(),
            target_index: None,
            source_auth: None,
            target_auth: None,
            batch: 10,
            verify: false,
        },
    })
    .await
    .unwrap();

    assert!(!*verify_called.lock().unwrap());
}

#[tokio::test]
async fn test_migrate_target_create_500_fails() {
    let _lock = ENV_LOCK.read().await;
    let source_server = StubServer::start(|req| match req.target.as_str() {
        "/idx/_mapping" => StubResponse::json(200, json!({"idx": {"mappings": {}}})),
        _ => StubResponse::raw(404, vec![], ""),
    })
    .await;
    let target_server = StubServer::start(|req| match (req.method.as_str(), req.target.as_str()) {
        ("PUT", "/idx") => StubResponse::raw(500, vec![], "cluster block"),
        _ => StubResponse::raw(404, vec![], ""),
    })
    .await;

    let err = run_cli(Cli {
        url: "http://127.0.0.1:9200".to_string(),
        auth: None,
        insecure: false,
        cmd: Command::Migrate {
            source: source_server.url.clone(),
            target: target_server.url.clone(),
            index: "idx".to_string(),
            target_index: None,
            source_auth: None,
            target_auth: None,
            batch: 10,
            verify: true,
        },
    })
    .await
    .unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("create target index failed with HTTP 500"),
        "got: {msg}"
    );
    assert!(msg.contains("cluster block"), "got: {msg}");
}

#[tokio::test]
async fn test_migrate_verify_count_mismatch_fails() {
    let _lock = ENV_LOCK.read().await;
    let source_server = StubServer::start(|req| match (req.method.as_str(), req.target.as_str()) {
        ("GET", "/idx/_mapping") => StubResponse::json(200, json!({"idx": {"mappings": {}}})),
        ("POST", "/idx/_search?scroll=2m") => StubResponse::json(
            200,
            json!({"hits": {"hits": [{"_id": "1", "_source": {"k": "v"}}]}}),
        ),
        ("GET", "/idx/_count") => StubResponse::json(200, json!({"count": 2})),
        _ => StubResponse::raw(404, vec![], ""),
    })
    .await;
    let target_server = StubServer::start(|req| match (req.method.as_str(), req.target.as_str()) {
        ("PUT", "/idx") => StubResponse::json(200, json!({"acknowledged": true})),
        ("POST", "/_bulk") => StubResponse::json(200, json!({"errors": false, "items": []})),
        ("POST", "/idx/_refresh") => StubResponse::json(200, json!({"_shards": {}})),
        ("GET", "/idx/_count") => StubResponse::json(200, json!({"count": 1})),
        ("GET", "/idx/_doc/1") => StubResponse::json(200, json!({"_id": "1", "_source": {"k": "v"}})),
        _ => StubResponse::raw(404, vec![], ""),
    })
    .await;

    let err = run_cli(Cli {
        url: "http://127.0.0.1:9200".to_string(),
        auth: None,
        insecure: false,
        cmd: Command::Migrate {
            source: source_server.url.clone(),
            target: target_server.url.clone(),
            index: "idx".to_string(),
            target_index: None,
            source_auth: None,
            target_auth: None,
            batch: 10,
            verify: true,
        },
    })
    .await
    .unwrap_err();
    assert!(err.to_string().contains("migration parity check failed!"));
}

#[tokio::test]
async fn test_migrate_verify_sample_content_mismatch_fails() {
    let _lock = ENV_LOCK.read().await;
    let source_server = StubServer::start(|req| match (req.method.as_str(), req.target.as_str()) {
        ("GET", "/idx/_mapping") => StubResponse::json(200, json!({"idx": {"mappings": {}}})),
        ("POST", "/idx/_search?scroll=2m") => StubResponse::json(
            200,
            json!({"hits": {"hits": [{"_id": "1", "_source": {"k": "expected"}}]}}),
        ),
        ("GET", "/idx/_count") => StubResponse::json(200, json!({"count": 1})),
        _ => StubResponse::raw(404, vec![], ""),
    })
    .await;
    let target_server = StubServer::start(|req| match (req.method.as_str(), req.target.as_str()) {
        ("PUT", "/idx") => StubResponse::json(200, json!({"acknowledged": true})),
        ("POST", "/_bulk") => StubResponse::json(200, json!({"errors": false, "items": []})),
        ("POST", "/idx/_refresh") => StubResponse::json(200, json!({"_shards": {}})),
        ("GET", "/idx/_count") => StubResponse::json(200, json!({"count": 1})),
        ("GET", "/idx/_doc/1") => {
            StubResponse::json(200, json!({"_id": "1", "_source": {"k": "corrupted"}}))
        }
        _ => StubResponse::raw(404, vec![], ""),
    })
    .await;

    let err = run_cli(Cli {
        url: "http://127.0.0.1:9200".to_string(),
        auth: None,
        insecure: false,
        cmd: Command::Migrate {
            source: source_server.url.clone(),
            target: target_server.url.clone(),
            index: "idx".to_string(),
            target_index: None,
            source_auth: None,
            target_auth: None,
            batch: 10,
            verify: true,
        },
    })
    .await
    .unwrap_err();
    assert!(err.to_string().contains("migration parity check failed!"));
}

#[tokio::test]
async fn test_migrate_empty_source_index() {
    let _lock = ENV_LOCK.read().await;
    let bulk_calls = Arc::new(Mutex::new(0usize));
    let scroll_deleted = Arc::new(Mutex::new(false));
    let bc = bulk_calls.clone();
    let sd = scroll_deleted.clone();

    let source_server = StubServer::start(move |req| match (req.method.as_str(), req.target.as_str()) {
        ("GET", "/empty/_mapping") => StubResponse::json(200, json!({"empty": {"mappings": {}}})),
        ("POST", "/empty/_search?scroll=2m") => {
            StubResponse::json(200, json!({"_scroll_id": "empty-sid", "hits": {"hits": []}}))
        }
        ("DELETE", "/_search/scroll") => {
            *sd.lock().unwrap() = true;
            StubResponse::json(200, json!({"succeeded": true}))
        }
        ("GET", "/empty/_count") => StubResponse::json(200, json!({"count": 0})),
        (m, t) => StubResponse::raw(404, vec![], format!("unexpected src {m} {t}")),
    })
    .await;

    let target_server = StubServer::start(move |req| match (req.method.as_str(), req.target.as_str()) {
        ("PUT", "/empty") => StubResponse::json(200, json!({"acknowledged": true})),
        ("POST", "/_bulk") => {
            *bc.lock().unwrap() += 1;
            StubResponse::json(200, json!({"errors": false, "items": []}))
        }
        ("POST", "/empty/_refresh") => StubResponse::json(200, json!({"_shards": {}})),
        ("GET", "/empty/_count") => StubResponse::json(200, json!({"count": 0})),
        (m, t) => StubResponse::raw(404, vec![], format!("unexpected dst {m} {t}")),
    })
    .await;

    run_cli(Cli {
        url: "http://127.0.0.1:9200".to_string(),
        auth: None,
        insecure: false,
        cmd: Command::Migrate {
            source: source_server.url.clone(),
            target: target_server.url.clone(),
            index: "empty".to_string(),
            target_index: None,
            source_auth: None,
            target_auth: None,
            batch: 100,
            verify: true,
        },
    })
    .await
    .unwrap();

    assert_eq!(*bulk_calls.lock().unwrap(), 0);
    assert!(*scroll_deleted.lock().unwrap());
}

#[tokio::test]
async fn test_migrate_single_page_without_scroll_id() {
    let _lock = ENV_LOCK.read().await;
    let scroll_next_or_delete_called = Arc::new(Mutex::new(false));
    let flag = scroll_next_or_delete_called.clone();
    let bulk_docs = Arc::new(Mutex::new(0usize));
    let bd = bulk_docs.clone();

    let source_server = StubServer::start(move |req| match (req.method.as_str(), req.target.as_str()) {
        ("GET", "/nosid/_mapping") => StubResponse::json(200, json!({"nosid": {"mappings": {}}})),
        ("POST", "/nosid/_search?scroll=2m") => StubResponse::json(
            200,
            json!({
                "hits": {
                    "hits": [
                        {"_id": "a", "_source": {"v": 1}},
                        {"_id": "b", "_source": {"v": 2}}
                    ]
                }
            }),
        ),
        ("POST", "/_search/scroll") | ("DELETE", "/_search/scroll") => {
            *flag.lock().unwrap() = true;
            StubResponse::json(200, json!({}))
        }
        ("GET", "/nosid/_count") => StubResponse::json(200, json!({"count": 2})),
        (m, t) => StubResponse::raw(404, vec![], format!("unexpected src {m} {t}")),
    })
    .await;

    let target_server = StubServer::start(move |req| match (req.method.as_str(), req.target.as_str()) {
        ("PUT", "/nosid") => StubResponse::json(200, json!({"acknowledged": true})),
        ("POST", "/_bulk") => {
            *bd.lock().unwrap() += req.body_str().lines().count() / 2;
            StubResponse::json(200, json!({"errors": false, "items": []}))
        }
        ("POST", "/nosid/_refresh") => StubResponse::json(200, json!({"_shards": {}})),
        ("GET", "/nosid/_count") => StubResponse::json(200, json!({"count": 2})),
        ("GET", "/nosid/_doc/a") => StubResponse::json(200, json!({"_id": "a", "_source": {"v": 1}})),
        ("GET", "/nosid/_doc/b") => StubResponse::json(200, json!({"_id": "b", "_source": {"v": 2}})),
        (m, t) => StubResponse::raw(404, vec![], format!("unexpected dst {m} {t}")),
    })
    .await;

    run_cli(Cli {
        url: "http://127.0.0.1:9200".to_string(),
        auth: None,
        insecure: false,
        cmd: Command::Migrate {
            source: source_server.url.clone(),
            target: target_server.url.clone(),
            index: "nosid".to_string(),
            target_index: None,
            source_auth: None,
            target_auth: None,
            batch: 10,
            verify: true,
        },
    })
    .await
    .unwrap();

    assert_eq!(*bulk_docs.lock().unwrap(), 2);
    assert!(!*scroll_next_or_delete_called.lock().unwrap());
}

#[tokio::test]
async fn test_migrate_bulk_item_errors_fails() {
    let _lock = ENV_LOCK.read().await;
    let source_server = StubServer::start(|req| match (req.method.as_str(), req.target.as_str()) {
        ("GET", "/merr/_mapping") => StubResponse::json(200, json!({"merr": {"mappings": {}}})),
        ("POST", "/merr/_search?scroll=2m") => StubResponse::json(
            200,
            json!({"_scroll_id": "s1", "hits": {"hits": [{"_id": "1", "_source": {"x": 1}}]}}),
        ),
        _ => StubResponse::raw(404, vec![], ""),
    })
    .await;
    let target_server = StubServer::start(|req| match (req.method.as_str(), req.target.as_str()) {
        ("PUT", "/merr") => StubResponse::json(200, json!({"acknowledged": true})),
        ("POST", "/_bulk") => StubResponse::json(
            200,
            json!({
                "errors": true,
                "items": [{"index": {"status": 400, "error": {"type": "strict_dynamic_mapping_exception"}}}]
            }),
        ),
        _ => StubResponse::raw(404, vec![], ""),
    })
    .await;

    let err = run_cli(Cli {
        url: "http://127.0.0.1:9200".to_string(),
        auth: None,
        insecure: false,
        cmd: Command::Migrate {
            source: source_server.url.clone(),
            target: target_server.url.clone(),
            index: "merr".to_string(),
            target_index: None,
            source_auth: None,
            target_auth: None,
            batch: 10,
            verify: true,
        },
    })
    .await
    .unwrap_err();
    assert!(
        err.to_string()
            .contains("strict_dynamic_mapping_exception")
    );
}
