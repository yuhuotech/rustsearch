use super::*;
use rustls::pki_types::{CertificateDer, ServerName, pem::PemObject};
use std::collections::HashSet;
use std::io::{Read, Write};
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::oneshot;

struct TempDirGuard {
    path: PathBuf,
}

impl TempDirGuard {
    fn new(prefix: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let id = SEQ.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "rs_server_test_{}_{}_{}_{}",
            prefix,
            std::process::id(),
            id,
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

fn alloc_free_port() -> u16 {
    static USED: OnceLock<Mutex<HashSet<u16>>> = OnceLock::new();
    let used = USED.get_or_init(|| Mutex::new(HashSet::new()));
    loop {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        if used.lock().unwrap().insert(port) {
            return port;
        }
    }
}

fn empty_cli_args() -> CliArgs {
    CliArgs {
        config: None,
        node_id: None,
        host: None,
        port: None,
        transport_host: None,
        transport_port: None,
        seed_nodes: None,
        console_port: None,
        data_dir: None,
        node_name: None,
        cluster_name: None,
        shards: None,
        wal_sync: None,
        cold_store: None,
        s3_endpoint: None,
        s3_region: None,
        s3_access_key: None,
        s3_secret_key: None,
        security_enabled: false,
        bootstrap_password: None,
        tls_cert: None,
        tls_key: None,
        transport_tls_cert: None,
        transport_tls_key: None,
        transport_tls_ca: None,
        slow_query_ms: None,
    }
}

#[derive(Debug)]
struct HttpResponse {
    status: u16,
    headers: Vec<(String, String)>,
    body: String,
}

impl HttpResponse {
    fn header(&self, name: &str) -> Option<&str> {
        let target = name.to_ascii_lowercase();
        self.headers
            .iter()
            .find(|(k, _)| k == &target)
            .map(|(_, v)| v.as_str())
    }
}

fn parse_http_response(raw: &[u8]) -> HttpResponse {
    let text = String::from_utf8_lossy(raw);
    let (head, body) = text
        .split_once("\r\n\r\n")
        .unwrap_or((text.as_ref(), ""));
    let mut lines = head.lines();
    let status = lines
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(0);
    let headers = lines
        .filter_map(|line| {
            let (k, v) = line.split_once(':')?;
            Some((k.trim().to_ascii_lowercase(), v.trim().to_string()))
        })
        .collect();
    HttpResponse {
        status,
        headers,
        body: body.to_string(),
    }
}

async fn raw_http_get(
    addr: SocketAddr,
    path: &str,
    auth: Option<&str>,
) -> std::io::Result<HttpResponse> {
    let mut stream = tokio::net::TcpStream::connect(addr).await?;
    let mut req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n");
    if let Some(a) = auth {
        req.push_str(&format!("Authorization: {a}\r\n"));
    }
    req.push_str("\r\n");
    stream.write_all(req.as_bytes()).await?;
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await?;
    Ok(parse_http_response(&buf))
}

async fn raw_http_get_with_retry(
    addr: SocketAddr,
    path: &str,
    auth: Option<&str>,
) -> HttpResponse {
    let mut last_err = None;
    for _ in 0..150 {
        match raw_http_get(addr, path, auth).await {
            Ok(resp) if resp.status > 0 => return resp,
            Ok(resp) => last_err = Some(format!("empty/invalid HTTP status: {}", resp.status)),
            Err(err) => last_err = Some(err.to_string()),
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("HTTP GET {addr}{path} failed after retries: {:?}", last_err);
}

async fn raw_http_status(addr: SocketAddr, path: &str, auth: Option<&str>) -> u16 {
    raw_http_get(addr, path, auth).await.unwrap().status
}

fn generate_test_tls_chain(dir: &Path) -> (PathBuf, PathBuf, PathBuf) {
    let ca_key = dir.join("ca.key");
    let ca_cert = dir.join("ca.pem");
    let server_key = dir.join("server.key");
    let server_csr = dir.join("server.csr");
    let server_cert = dir.join("server.pem");
    let ext_file = dir.join("server.ext");

    let run_openssl = |args: &[&str]| {
        let output = Command::new("openssl")
            .args(args)
            .output()
            .expect("invoke openssl to generate test TLS chain");
        assert!(
            output.status.success(),
            "openssl {:?} failed: {}",
            args,
            String::from_utf8_lossy(&output.stderr)
        );
    };

    // 1. Self-signed root CA
    run_openssl(&[
        "req",
        "-x509",
        "-newkey",
        "ec",
        "-pkeyopt",
        "ec_paramgen_curve:prime256v1",
        "-nodes",
        "-keyout",
        ca_key.to_str().unwrap(),
        "-out",
        ca_cert.to_str().unwrap(),
        "-days",
        "1",
        "-subj",
        "/CN=RustSearch Test CA",
        "-addext",
        "basicConstraints=critical,CA:TRUE",
        "-addext",
        "keyUsage=critical,keyCertSign,cRLSign",
    ]);

    // 2. End-entity server CSR + signed certificate (CA:FALSE + SAN)
    run_openssl(&[
        "req",
        "-new",
        "-newkey",
        "ec",
        "-pkeyopt",
        "ec_paramgen_curve:prime256v1",
        "-nodes",
        "-keyout",
        server_key.to_str().unwrap(),
        "-out",
        server_csr.to_str().unwrap(),
        "-subj",
        "/CN=localhost",
    ]);
    std::fs::write(
        &ext_file,
        "basicConstraints=critical,CA:FALSE\n\
         keyUsage=critical,digitalSignature\n\
         extendedKeyUsage=serverAuth\n\
         subjectAltName=DNS:localhost,IP:127.0.0.1\n",
    )
    .unwrap();
    run_openssl(&[
        "x509",
        "-req",
        "-in",
        server_csr.to_str().unwrap(),
        "-CA",
        ca_cert.to_str().unwrap(),
        "-CAkey",
        ca_key.to_str().unwrap(),
        "-CAcreateserial",
        "-out",
        server_cert.to_str().unwrap(),
        "-days",
        "1",
        "-extfile",
        ext_file.to_str().unwrap(),
    ]);

    (ca_cert, server_cert, server_key)
}

async fn raw_https_get_with_retry(
    addr: SocketAddr,
    cert_path: &Path,
    path: &str,
) -> HttpResponse {
    let mut roots = rustls::RootCertStore::empty();
    for cert in CertificateDer::pem_file_iter(cert_path).expect("read cert pem") {
        roots.add(cert.expect("parse cert pem")).expect("add root cert");
    }
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let client_cfg = Arc::new(
        rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth(),
    );

    let path = path.to_string();
    let mut last_err = None;
    for _ in 0..150 {
        let cfg = client_cfg.clone();
        let req_path = path.clone();
        let res = tokio::task::spawn_blocking(move || -> std::io::Result<HttpResponse> {
            let server_name = ServerName::try_from("localhost".to_string()).unwrap();
            let conn = rustls::ClientConnection::new(cfg, server_name)
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
            let tcp = std::net::TcpStream::connect_timeout(&addr, Duration::from_secs(2))?;
            tcp.set_read_timeout(Some(Duration::from_secs(3)))?;
            tcp.set_write_timeout(Some(Duration::from_secs(3)))?;
            let mut tls = rustls::StreamOwned::new(conn, tcp);
            let req = format!(
                "GET {req_path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
            );
            tls.write_all(req.as_bytes())?;
            tls.flush()?;
            let mut buf = Vec::new();
            match tls.read_to_end(&mut buf) {
                Ok(_) => {}
                Err(err)
                    if err.kind() == std::io::ErrorKind::UnexpectedEof && !buf.is_empty() => {}
                Err(err) => return Err(err),
            }
            Ok(parse_http_response(&buf))
        })
        .await
        .unwrap();

        match res {
            Ok(resp) if resp.status > 0 => return resp,
            Ok(resp) => last_err = Some(format!("empty/invalid HTTPS status: {}", resp.status)),
            Err(err) => last_err = Some(err.to_string()),
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("HTTPS GET {addr}{path} failed after retries: {:?}", last_err);
}

#[test]
fn test_validate_tls_and_wal_sync_fail_fast() {
    assert_eq!(parse_wal_sync_mode("group_commit").unwrap(), WalSyncMode::GroupCommit);
    assert_eq!(parse_wal_sync_mode("ALWAYS").unwrap(), WalSyncMode::Always);
    assert_eq!(parse_wal_sync_mode("  none ").unwrap(), WalSyncMode::None);
    let wal_err = parse_wal_sync_mode("sync").unwrap_err().to_string();
    assert!(wal_err.contains("invalid --wal-sync value 'sync'"));

    let mut cfg = NodeConfig::default();
    assert!(validate_tls_config(&cfg).is_ok());

    // Incomplete HTTP TLS (cert only or key only)
    cfg.tls_cert_path = Some(PathBuf::from("/tmp/cert.pem"));
    assert!(validate_tls_config(&cfg).is_err());
    cfg.tls_cert_path = None;
    cfg.tls_key_path = Some(PathBuf::from("/tmp/key.pem"));
    assert!(validate_tls_config(&cfg).is_err());
    cfg.tls_cert_path = Some(PathBuf::from("/tmp/cert.pem"));
    assert!(validate_tls_config(&cfg).is_ok());

    // Incomplete transport TLS (cert only or key only)
    cfg.transport_tls_cert_path = Some(PathBuf::from("/tmp/tcert.pem"));
    let t_err = validate_tls_config(&cfg).unwrap_err().to_string();
    assert!(t_err.contains("incomplete transport TLS configuration"));
    cfg.transport_tls_cert_path = None;
    cfg.transport_tls_key_path = Some(PathBuf::from("/tmp/tkey.pem"));
    assert!(validate_tls_config(&cfg).is_err());

    // Transport CA without cert + key
    cfg.transport_tls_key_path = None;
    cfg.transport_tls_ca_path = Some(PathBuf::from("/tmp/ca.pem"));
    let ca_err = validate_tls_config(&cfg).unwrap_err().to_string();
    assert!(ca_err.contains("incomplete transport mTLS configuration"));

    // Complete transport mTLS passes
    cfg.transport_tls_cert_path = Some(PathBuf::from("/tmp/tcert.pem"));
    cfg.transport_tls_key_path = Some(PathBuf::from("/tmp/tkey.pem"));
    assert!(validate_tls_config(&cfg).is_ok());
}

#[test]
fn test_build_config_defaults_and_full_cli_overrides() {
    let default_cfg = build_config_from_args(empty_cli_args()).unwrap();
    let expected = NodeConfig::default();
    assert_eq!(default_cfg.node_id, expected.node_id);
    assert_eq!(default_cfg.http_host, expected.http_host);
    assert_eq!(default_cfg.http_port, expected.http_port);
    assert_eq!(default_cfg.transport_host, expected.transport_host);
    assert_eq!(default_cfg.transport_port, expected.transport_port);
    assert_eq!(default_cfg.default_shards, expected.default_shards);
    assert_eq!(default_cfg.wal_sync_mode, expected.wal_sync_mode);
    assert!(!default_cfg.security_enabled);
    assert_eq!(default_cfg.console_port, None);

    let full_args = CliArgs {
        config: None,
        node_id: Some(9),
        host: Some("127.0.0.1".into()),
        port: Some(19200),
        transport_host: Some("127.0.0.2".into()),
        transport_port: Some(19300),
        seed_nodes: Some(" 10.0.0.1:9300 , , 10.0.0.2:9300 , ".into()),
        console_port: Some(19201),
        data_dir: Some(PathBuf::from("/tmp/rs-cli-data")),
        node_name: Some("node-cli".into()),
        cluster_name: Some("cluster-cli".into()),
        shards: Some(0), // must clamp to 1
        wal_sync: Some("always".into()),
        cold_store: Some("s3://my-bucket/cold".into()),
        s3_endpoint: Some("http://127.0.0.1:9000".into()),
        s3_region: Some("eu-central-1".into()),
        s3_access_key: Some("ak-cli".into()),
        s3_secret_key: Some("sk-cli".into()),
        security_enabled: true,
        bootstrap_password: Some("supersecret".into()),
        tls_cert: Some(PathBuf::from("/tmp/http-cert.pem")),
        tls_key: Some(PathBuf::from("/tmp/http-key.pem")),
        transport_tls_cert: Some(PathBuf::from("/tmp/t-cert.pem")),
        transport_tls_key: Some(PathBuf::from("/tmp/t-key.pem")),
        transport_tls_ca: Some(PathBuf::from("/tmp/t-ca.pem")),
        slow_query_ms: Some(777),
    };

    let cfg = build_config_from_args(full_args).unwrap();
    assert_eq!(cfg.node_id, 9);
    assert_eq!(cfg.http_host, "127.0.0.1");
    assert_eq!(cfg.http_port, 19200);
    assert_eq!(cfg.transport_host, "127.0.0.2");
    assert_eq!(cfg.transport_port, 19300);
    assert_eq!(cfg.seed_nodes, vec!["10.0.0.1:9300", "10.0.0.2:9300"]);
    assert_eq!(cfg.console_port, Some(19201));
    assert_eq!(cfg.data_dir, PathBuf::from("/tmp/rs-cli-data"));
    assert_eq!(cfg.node_name, "node-cli");
    assert_eq!(cfg.cluster_name, "cluster-cli");
    assert_eq!(cfg.default_shards, 1);
    assert_eq!(cfg.wal_sync_mode, WalSyncMode::Always);
    assert_eq!(cfg.cold_store_uri.as_deref(), Some("s3://my-bucket/cold"));
    assert_eq!(cfg.s3_endpoint.as_deref(), Some("http://127.0.0.1:9000"));
    assert_eq!(cfg.s3_region.as_deref(), Some("eu-central-1"));
    assert_eq!(cfg.s3_access_key.as_deref(), Some("ak-cli"));
    assert_eq!(cfg.s3_secret_key.as_deref(), Some("sk-cli"));
    assert!(cfg.security_enabled);
    assert_eq!(cfg.bootstrap_password.as_deref(), Some("supersecret"));
    assert_eq!(cfg.tls_cert_path, Some(PathBuf::from("/tmp/http-cert.pem")));
    assert_eq!(cfg.tls_key_path, Some(PathBuf::from("/tmp/http-key.pem")));
    assert_eq!(
        cfg.transport_tls_cert_path,
        Some(PathBuf::from("/tmp/t-cert.pem"))
    );
    assert_eq!(
        cfg.transport_tls_key_path,
        Some(PathBuf::from("/tmp/t-key.pem"))
    );
    assert_eq!(
        cfg.transport_tls_ca_path,
        Some(PathBuf::from("/tmp/t-ca.pem"))
    );
    assert_eq!(cfg.slow_query_threshold_ms, 777);

    // Non-zero shard value is preserved and clap CLI flags parse properly
    let parsed = CliArgs::try_parse_from([
        "rustsearch",
        "--node-id",
        "3",
        "--port",
        "19250",
        "--shards",
        "5",
        "--wal-sync",
        "none",
        "--security-enabled",
    ])
    .unwrap();
    let parsed_cfg = build_config_from_args(parsed).unwrap();
    assert_eq!(parsed_cfg.node_id, 3);
    assert_eq!(parsed_cfg.http_port, 19250);
    assert_eq!(parsed_cfg.default_shards, 5);
    assert_eq!(parsed_cfg.wal_sync_mode, WalSyncMode::None);
    assert!(parsed_cfg.security_enabled);
}

#[test]
fn test_build_config_from_toml_file_and_cli_override_precedence() {
    let dir = TempDirGuard::new("toml_cfg");
    let toml_path = dir.path().join("rustsearch.toml");
    let toml_content = r#"
node_id = 7
node_name = "toml-node"
cluster_name = "toml-cluster"
http_host = "127.0.0.1"
http_port = 9210
transport_host = "127.0.0.1"
transport_port = 9310
console_port = 9211
seed_nodes = ["10.0.0.1:9300"]
roles = ["master", "data_hot"]
data_dir = "/tmp/toml-data"
default_shards = 3
refresh_interval_ms = 500
merge_interval_ms = 4000
slow_query_threshold_ms = 250
wal_sync_mode = "always"
memtable_flush_docs = 10000
memtable_flush_bytes = 33554432
max_query_memory_bytes = 268435456
cold_store_uri = "fs:///tmp/toml-cold"
s3_endpoint = "http://127.0.0.1:9000"
s3_region = "ap-southeast-1"
s3_access_key = "ak-toml"
s3_secret_key = "sk-toml"
cold_cache_max_bytes = 104857600
security_enabled = false
bootstrap_password = "toml-password"
"#;
    std::fs::write(&toml_path, toml_content).unwrap();

    // Load directly from TOML without CLI overrides
    let mut args = empty_cli_args();
    args.config = Some(toml_path.clone());
    let loaded = build_config_from_args(args).unwrap();
    assert_eq!(loaded.node_id, 7);
    assert_eq!(loaded.node_name, "toml-node");
    assert_eq!(loaded.cluster_name, "toml-cluster");
    assert_eq!(loaded.http_port, 9210);
    assert_eq!(loaded.console_port, Some(9211));
    assert_eq!(loaded.default_shards, 3);
    assert_eq!(loaded.wal_sync_mode, WalSyncMode::Always);
    assert_eq!(loaded.slow_query_threshold_ms, 250);
    assert_eq!(loaded.cold_store_uri.as_deref(), Some("fs:///tmp/toml-cold"));

    // CLI overrides take precedence over TOML while untouched fields keep TOML values
    let mut override_args = empty_cli_args();
    override_args.config = Some(toml_path);
    override_args.port = Some(9299);
    override_args.cluster_name = Some("override-cluster".into());
    override_args.security_enabled = true;
    let merged = build_config_from_args(override_args).unwrap();
    assert_eq!(merged.node_id, 7);
    assert_eq!(merged.node_name, "toml-node");
    assert_eq!(merged.http_port, 9299);
    assert_eq!(merged.cluster_name, "override-cluster");
    assert!(merged.security_enabled);
    assert_eq!(merged.console_port, Some(9211));
}

#[test]
fn test_build_config_error_branches() {
    let dir = TempDirGuard::new("cfg_errs");

    // 1. Missing TOML file
    let mut missing_args = empty_cli_args();
    missing_args.config = Some(dir.path().join("missing.toml"));
    assert!(build_config_from_args(missing_args).is_err());

    // 2. Malformed TOML file
    let bad_toml = dir.path().join("bad.toml");
    std::fs::write(&bad_toml, "node_id = \"not-an-integer\"\n").unwrap();
    let mut bad_toml_args = empty_cli_args();
    bad_toml_args.config = Some(bad_toml);
    assert!(build_config_from_args(bad_toml_args).is_err());

    // 3. Invalid --wal-sync value
    let mut bad_wal = empty_cli_args();
    bad_wal.wal_sync = Some("invalid_mode".into());
    assert!(build_config_from_args(bad_wal).is_err());

    // 4. Incomplete HTTP TLS (cert without key)
    let mut half_tls = empty_cli_args();
    half_tls.tls_cert = Some(PathBuf::from("/tmp/only-cert.pem"));
    assert!(build_config_from_args(half_tls).is_err());

    // 5. Incomplete transport TLS (cert without key)
    let mut half_transport = empty_cli_args();
    half_transport.transport_tls_cert = Some(PathBuf::from("/tmp/only-tcert.pem"));
    assert!(build_config_from_args(half_transport).is_err());

    // 6. Transport mTLS CA without cert/key
    let mut ca_only = empty_cli_args();
    ca_only.transport_tls_ca = Some(PathBuf::from("/tmp/only-ca.pem"));
    assert!(build_config_from_args(ca_only).is_err());
}

#[tokio::test]
async fn test_console_api_enforces_auth_and_admin_rbac() {
    let dir = TempDirGuard::new("console_auth");
    let cfg = NodeConfig {
        data_dir: dir.path().to_path_buf(),
        transport_port: alloc_free_port(),
        security_enabled: true,
        bootstrap_password: Some("adminpass".into()),
        ..Default::default()
    };
    let engine = Arc::new(StorageEngine::open(cfg).unwrap());
    let coord = ClusterCoordinator::start(engine).await.unwrap();
    let security = Arc::new(SecurityManager::open(dir.path(), true, Some("adminpass")).unwrap());
    security
        .upsert_user(
            "bob".into(),
            "bobpass".into(),
            vec!["reader".into()],
            None,
            None,
            true,
        )
        .unwrap();
    let telemetry = Arc::new(Telemetry::new(100));
    let state = AppState::new(coord, security, telemetry);
    let app = build_http_app(state);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server_task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    // Unauthenticated requests to /_ui/api/* must be rejected with 401
    assert_eq!(raw_http_status(addr, "/_ui/api/security", None).await, 401);
    assert_eq!(raw_http_status(addr, "/_ui/api/overview", None).await, 401);

    // Reader (bob:bobpass -> Ym9iOmJvYnBhc3M=) can view overview, NOT security panel
    let bob_auth = "Basic Ym9iOmJvYnBhc3M=";
    assert_eq!(
        raw_http_status(addr, "/_ui/api/overview", Some(bob_auth)).await,
        200
    );
    assert_eq!(
        raw_http_status(addr, "/_ui/api/security", Some(bob_auth)).await,
        403
    );

    // Superuser (elastic:adminpass -> ZWxhc3RpYzphZG1pbnBhc3M=) can view security panel
    let admin_auth = "Basic ZWxhc3RpYzphZG1pbnBhc3M=";
    assert_eq!(
        raw_http_status(addr, "/_ui/api/security", Some(admin_auth)).await,
        200
    );

    // Static UI entry remains reachable without credentials so login dialog can load
    let ui_status = raw_http_status(addr, "/_ui/", None).await;
    assert!(ui_status == 200 || ui_status == 404);

    server_task.abort();
}

#[tokio::test]
async fn test_run_server_http_with_console_port_and_graceful_shutdown() {
    let dir = TempDirGuard::new("http_server");
    let http_port = alloc_free_port();
    let console_port = alloc_free_port();
    let transport_port = alloc_free_port();

    let cfg = NodeConfig {
        data_dir: dir.path().to_path_buf(),
        http_host: "127.0.0.1".into(),
        http_port,
        transport_host: "127.0.0.1".into(),
        transport_port,
        console_port: Some(console_port),
        refresh_interval_ms: 200,
        ..Default::default()
    };

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let server_handle = tokio::spawn(run_server_with_shutdown(cfg, async move {
        let _ = shutdown_rx.await;
    }));

    let main_addr: SocketAddr = format!("127.0.0.1:{http_port}").parse().unwrap();
    let console_addr: SocketAddr = format!("127.0.0.1:{console_port}").parse().unwrap();

    // Main ES REST endpoints
    let root = raw_http_get_with_retry(main_addr, "/", None).await;
    assert_eq!(root.status, 200);
    assert_eq!(root.header("x-elastic-product"), Some("Elasticsearch"));
    assert!(root.body.contains("cluster_name"));

    let ping = raw_http_get_with_retry(main_addr, "/_ping", None).await;
    assert_eq!(ping.status, 200);
    assert_eq!(ping.header("x-elastic-product"), Some("Elasticsearch"));

    // Dedicated console port
    let overview = raw_http_get_with_retry(console_addr, "/_ui/api/overview", None).await;
    assert_eq!(overview.status, 200);
    assert!(overview.body.contains("cluster_name") || overview.body.contains("nodes"));

    // Give background maintenance & telemetry initial ticks a moment to execute
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Trigger graceful shutdown and verify clean exit
    let _ = shutdown_tx.send(());
    let server_res = tokio::time::timeout(Duration::from_secs(5), server_handle)
        .await
        .expect("HTTP server must shut down cleanly within timeout")
        .expect("server task should not panic");
    assert!(server_res.is_ok(), "unexpected server error: {server_res:?}");

    // Verify primary HTTP port is released
    let rebound = TcpListener::bind(main_addr).await;
    assert!(rebound.is_ok(), "primary HTTP port should be released after shutdown");
}

#[tokio::test]
async fn test_run_server_https_with_console_port_and_graceful_shutdown() {
    let dir = TempDirGuard::new("https_server");
    let (ca_path, cert_path, key_path) = generate_test_tls_chain(dir.path());
    let http_port = alloc_free_port();
    let console_port = alloc_free_port();
    let transport_port = alloc_free_port();

    let cfg = NodeConfig {
        data_dir: dir.path().to_path_buf(),
        http_host: "127.0.0.1".into(),
        http_port,
        transport_host: "127.0.0.1".into(),
        transport_port,
        console_port: Some(console_port),
        tls_cert_path: Some(cert_path),
        tls_key_path: Some(key_path),
        refresh_interval_ms: 200,
        ..Default::default()
    };

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let server_handle = tokio::spawn(run_server_with_shutdown(cfg, async move {
        let _ = shutdown_rx.await;
    }));

    let main_addr: SocketAddr = format!("127.0.0.1:{http_port}").parse().unwrap();
    let console_addr: SocketAddr = format!("127.0.0.1:{console_port}").parse().unwrap();

    // Verify real TLS handshake and ES 8.x headers on main HTTPS endpoint
    let root = raw_https_get_with_retry(main_addr, &ca_path, "/").await;
    assert_eq!(root.status, 200);
    assert_eq!(root.header("x-elastic-product"), Some("Elasticsearch"));
    assert!(root.body.contains("cluster_name"));

    let ping = raw_https_get_with_retry(main_addr, &ca_path, "/_ping").await;
    assert_eq!(ping.status, 200);
    assert_eq!(ping.header("x-elastic-product"), Some("Elasticsearch"));

    // Verify dedicated HTTPS console port
    let overview =
        raw_https_get_with_retry(console_addr, &ca_path, "/_ui/api/overview").await;
    assert_eq!(overview.status, 200);
    assert!(overview.body.contains("cluster_name") || overview.body.contains("nodes"));

    // Trigger graceful HTTPS shutdown and verify clean flush & exit
    let _ = shutdown_tx.send(());
    let server_res = tokio::time::timeout(Duration::from_secs(5), server_handle)
        .await
        .expect("HTTPS server must shut down cleanly within timeout")
        .expect("HTTPS server task should not panic");
    assert!(server_res.is_ok(), "unexpected HTTPS server error: {server_res:?}");
}

#[tokio::test]
async fn test_run_server_error_paths_and_cleanup() {
    // 1. Missing TLS PEM files must fail fast
    let dir_bad_tls = TempDirGuard::new("bad_tls");
    let cfg_bad_tls = NodeConfig {
        data_dir: dir_bad_tls.path().to_path_buf(),
        http_host: "127.0.0.1".into(),
        http_port: alloc_free_port(),
        transport_host: "127.0.0.1".into(),
        transport_port: alloc_free_port(),
        tls_cert_path: Some(dir_bad_tls.path().join("nonexistent-cert.pem")),
        tls_key_path: Some(dir_bad_tls.path().join("nonexistent-key.pem")),
        ..Default::default()
    };
    let err = run_server_with_shutdown(cfg_bad_tls, async {})
        .await
        .unwrap_err();
    assert!(
        err.to_string().to_lowercase().contains("no such file")
            || err.to_string().to_lowercase().contains("not found")
            || !err.to_string().is_empty()
    );

    // 2. Invalid HTTP bind address must return parse error
    let dir_bad_addr = TempDirGuard::new("bad_addr");
    let cfg_bad_addr = NodeConfig {
        data_dir: dir_bad_addr.path().to_path_buf(),
        http_host: "not-a-valid-ip".into(),
        http_port: alloc_free_port(),
        transport_host: "127.0.0.1".into(),
        transport_port: alloc_free_port(),
        ..Default::default()
    };
    assert!(
        run_server_with_shutdown(cfg_bad_addr, async {})
            .await
            .is_err()
    );

    // 3. Dedicated HTTP console port already occupied must fail fast
    let occupied_console = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let occupied_console_port = occupied_console.local_addr().unwrap().port();
    let dir_busy_console = TempDirGuard::new("busy_console");
    let cfg_busy_console = NodeConfig {
        data_dir: dir_busy_console.path().to_path_buf(),
        http_host: "127.0.0.1".into(),
        http_port: alloc_free_port(),
        transport_host: "127.0.0.1".into(),
        transport_port: alloc_free_port(),
        console_port: Some(occupied_console_port),
        ..Default::default()
    };
    assert!(
        run_server_with_shutdown(cfg_busy_console, async {})
            .await
            .is_err()
    );
    drop(occupied_console);

    // 4. Primary HTTP port already occupied must fail fast
    let occupied_main = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let occupied_main_port = occupied_main.local_addr().unwrap().port();
    let dir_busy_main = TempDirGuard::new("busy_main");
    let cfg_busy_main = NodeConfig {
        data_dir: dir_busy_main.path().to_path_buf(),
        http_host: "127.0.0.1".into(),
        http_port: occupied_main_port,
        transport_host: "127.0.0.1".into(),
        transport_port: alloc_free_port(),
        ..Default::default()
    };
    assert!(
        run_server_with_shutdown(cfg_busy_main, async {})
            .await
            .is_err()
    );
    drop(occupied_main);

    // 5. HTTPS dedicated console port conflict logs error without crashing primary HTTPS server
    let occupied_https_console = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let occupied_https_console_port = occupied_https_console.local_addr().unwrap().port();
    let dir_https_conflict = TempDirGuard::new("https_console_conflict");
    let (ca_path, cert_path, key_path) = generate_test_tls_chain(dir_https_conflict.path());
    let main_https_port = alloc_free_port();
    let cfg_https_conflict = NodeConfig {
        data_dir: dir_https_conflict.path().to_path_buf(),
        http_host: "127.0.0.1".into(),
        http_port: main_https_port,
        transport_host: "127.0.0.1".into(),
        transport_port: alloc_free_port(),
        console_port: Some(occupied_https_console_port),
        tls_cert_path: Some(cert_path),
        tls_key_path: Some(key_path),
        ..Default::default()
    };
    let (tx, rx) = oneshot::channel::<()>();
    let handle = tokio::spawn(run_server_with_shutdown(cfg_https_conflict, async move {
        let _ = rx.await;
    }));
    let main_addr: SocketAddr = format!("127.0.0.1:{main_https_port}").parse().unwrap();
    let ping = raw_https_get_with_retry(main_addr, &ca_path, "/_ping").await;
    assert_eq!(ping.status, 200);
    let _ = tx.send(());
    let res = tokio::time::timeout(Duration::from_secs(5), handle)
        .await
        .expect("HTTPS server should shut down cleanly")
        .unwrap();
    assert!(res.is_ok());
    drop(occupied_https_console);
}

#[tokio::test]
async fn test_shutdown_signal_arms_and_tracing_startup_banner() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::new("info"))
        .with_target(false)
        .try_init();

    // Verify shutdown_signal() registers OS signal listeners and stays pending without signal
    let pending = tokio::time::timeout(Duration::from_millis(30), shutdown_signal()).await;
    assert!(pending.is_err(), "shutdown_signal must remain pending until signaled");

    // Start and cleanly shut down an HTTP node with info tracing enabled so banner args evaluate
    let dir = TempDirGuard::new("tracing_banner");
    let http_port = alloc_free_port();
    let cfg = NodeConfig {
        data_dir: dir.path().to_path_buf(),
        http_host: "127.0.0.1".into(),
        http_port,
        transport_host: "127.0.0.1".into(),
        transport_port: alloc_free_port(),
        ..Default::default()
    };
    let (tx, rx) = oneshot::channel::<()>();
    let handle = tokio::spawn(run_server_with_shutdown(cfg, async move {
        let _ = rx.await;
    }));
    let addr: SocketAddr = format!("127.0.0.1:{http_port}").parse().unwrap();
    let resp = raw_http_get_with_retry(addr, "/_ping", None).await;
    assert_eq!(resp.status, 200);
    let _ = tx.send(());
    let res = tokio::time::timeout(Duration::from_secs(5), handle)
        .await
        .expect("server should stop")
        .unwrap();
    assert!(res.is_ok());
}
