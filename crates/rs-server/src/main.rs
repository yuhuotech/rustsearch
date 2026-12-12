use axum::extract::DefaultBodyLimit;
use axum_server::tls_rustls::RustlsConfig;
use clap::Parser;
use rs_cluster::ClusterCoordinator;
use rs_common::{NodeConfig, SimdCapabilities, WalSyncMode};
use rs_console::console_router;
use rs_protocol::{AppState, es_router};
use rs_security::SecurityManager;
use rs_storage::StorageEngine;
use rs_telemetry::Telemetry;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tower_http::compression::CompressionLayer;
use tower_http::cors::CorsLayer;
use tower_http::decompression::RequestDecompressionLayer;
use tracing_subscriber::EnvFilter;

#[derive(Debug, Parser)]
#[command(name = "rustsearch", version, about = "High-performance distributed Elasticsearch-compatible search engine in Rust with built-in Web Console")]
struct CliArgs {
    /// Path to optional TOML configuration file
    #[arg(short, long)]
    config: Option<PathBuf>,

    /// Unique Raft node ID within cluster (default: 1)
    #[arg(long, env = "RS_NODE_ID")]
    node_id: Option<u64>,

    /// HTTP bind address
    #[arg(long, env = "RS_HTTP_HOST")]
    host: Option<String>,

    /// HTTP port (ES REST API + built-in Console at /_ui)
    #[arg(short, long, env = "RS_HTTP_PORT")]
    port: Option<u16>,

    /// Cluster internal transport host
    #[arg(long, env = "RS_TRANSPORT_HOST")]
    transport_host: Option<String>,

    /// Cluster internal Raft & RPC transport port (default: 9300)
    #[arg(long, env = "RS_TRANSPORT_PORT")]
    transport_port: Option<u16>,

    /// Comma-separated seed transport addresses to join an existing cluster (e.g. 127.0.0.1:9300)
    #[arg(long, env = "RS_SEED_NODES")]
    seed_nodes: Option<String>,

    /// Optional dedicated console port
    #[arg(long, env = "RS_CONSOLE_PORT")]
    console_port: Option<u16>,

    /// Data directory path
    #[arg(short, long, env = "RS_DATA_DIR")]
    data_dir: Option<PathBuf>,

    /// Node name
    #[arg(long, env = "RS_NODE_NAME")]
    node_name: Option<String>,

    /// Cluster name
    #[arg(long, env = "RS_CLUSTER_NAME")]
    cluster_name: Option<String>,

    /// Default primary shards for newly created indices
    #[arg(long, env = "RS_DEFAULT_SHARDS")]
    shards: Option<u32>,

    /// WAL sync mode: group_commit | always | none
    #[arg(long, env = "RS_WAL_SYNC")]
    wal_sync: Option<String>,

    /// Cold-tier object store URI (`fs:///path/to/cold` or `s3://bucket/prefix`)
    #[arg(long, env = "RS_COLD_STORE")]
    cold_store: Option<String>,

    /// S3 custom endpoint (e.g. MinIO / OSS)
    #[arg(long, env = "RS_S3_ENDPOINT")]
    s3_endpoint: Option<String>,

    /// S3 region
    #[arg(long, env = "RS_S3_REGION")]
    s3_region: Option<String>,

    /// S3 access key
    #[arg(long, env = "RS_S3_ACCESS_KEY")]
    s3_access_key: Option<String>,

    /// S3 secret key
    #[arg(long, env = "RS_S3_SECRET_KEY")]
    s3_secret_key: Option<String>,

    /// Enable RBAC & authentication (Basic Auth + ES API Key)
    #[arg(long, env = "RS_SECURITY_ENABLED")]
    security_enabled: bool,

    /// Initial bootstrap password for default `elastic` superuser
    #[arg(long, env = "RS_BOOTSTRAP_PASSWORD")]
    bootstrap_password: Option<String>,

    /// Optional PEM certificate file to serve HTTPS via rustls
    #[arg(long, env = "RS_TLS_CERT")]
    tls_cert: Option<PathBuf>,

    /// Optional PEM private key file for HTTPS
    #[arg(long, env = "RS_TLS_KEY")]
    tls_key: Option<PathBuf>,

    /// Optional PEM certificate file for inter-node transport TLS / mTLS (port 9300)
    #[arg(long, env = "RS_TRANSPORT_TLS_CERT")]
    transport_tls_cert: Option<PathBuf>,

    /// Optional PEM private key file for inter-node transport TLS / mTLS
    #[arg(long, env = "RS_TRANSPORT_TLS_KEY")]
    transport_tls_key: Option<PathBuf>,

    /// Optional PEM CA certificate bundle for verifying peer nodes over transport mTLS
    #[arg(long, env = "RS_TRANSPORT_TLS_CA")]
    transport_tls_ca: Option<PathBuf>,

    /// Slow query capture threshold in milliseconds
    #[arg(long, env = "RS_SLOW_QUERY_MS")]
    slow_query_ms: Option<u64>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();

    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .with_target(false)
        .init();

    let args = CliArgs::parse();
    let mut cfg = if let Some(path) = &args.config {
        NodeConfig::from_toml_file(path)?
    } else {
        NodeConfig::default()
    };

    if let Some(id) = args.node_id {
        cfg.node_id = id;
    }
    if let Some(h) = args.host {
        cfg.http_host = h;
    }
    if let Some(p) = args.port {
        cfg.http_port = p;
    }
    if let Some(th) = args.transport_host {
        cfg.transport_host = th;
    }
    if let Some(tp) = args.transport_port {
        cfg.transport_port = tp;
    }
    if let Some(seeds) = args.seed_nodes {
        cfg.seed_nodes = seeds
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
    }
    if let Some(cp) = args.console_port {
        cfg.console_port = Some(cp);
    }
    if let Some(d) = args.data_dir {
        cfg.data_dir = d;
    }
    if let Some(n) = args.node_name {
        cfg.node_name = n;
    }
    if let Some(c) = args.cluster_name {
        cfg.cluster_name = c;
    }
    if let Some(s) = args.shards {
        cfg.default_shards = s.max(1);
    }
    if let Some(w) = args.wal_sync {
        cfg.wal_sync_mode = parse_wal_sync_mode(&w)?;
    }
    if let Some(cs) = args.cold_store {
        cfg.cold_store_uri = Some(cs);
    }
    if let Some(ep) = args.s3_endpoint {
        cfg.s3_endpoint = Some(ep);
    }
    if let Some(reg) = args.s3_region {
        cfg.s3_region = Some(reg);
    }
    if let Some(ak) = args.s3_access_key {
        cfg.s3_access_key = Some(ak);
    }
    if let Some(sk) = args.s3_secret_key {
        cfg.s3_secret_key = Some(sk);
    }
    if args.security_enabled {
        cfg.security_enabled = true;
    }
    if let Some(bp) = args.bootstrap_password {
        cfg.bootstrap_password = Some(bp);
    }
    if let Some(cert) = args.tls_cert {
        cfg.tls_cert_path = Some(cert);
    }
    if let Some(key) = args.tls_key {
        cfg.tls_key_path = Some(key);
    }
    if let Some(tcert) = args.transport_tls_cert {
        cfg.transport_tls_cert_path = Some(tcert);
    }
    if let Some(tkey) = args.transport_tls_key {
        cfg.transport_tls_key_path = Some(tkey);
    }
    if let Some(tca) = args.transport_tls_ca {
        cfg.transport_tls_ca_path = Some(tca);
    }
    if let Some(sq) = args.slow_query_ms {
        cfg.slow_query_threshold_ms = sq;
    }

    validate_tls_config(&cfg)?;

    let simd = SimdCapabilities::detect();
    let engine = Arc::new(StorageEngine::open(cfg.clone())?);
    let coord = ClusterCoordinator::start(engine.clone()).await?;
    let security = Arc::new(SecurityManager::open(
        &cfg.data_dir,
        cfg.security_enabled,
        cfg.bootstrap_password.as_deref(),
    )?);
    let telemetry = Arc::new(Telemetry::new(cfg.slow_query_threshold_ms));
    let state = AppState::new(coord.clone(), security.clone(), telemetry.clone());

    // Background NRT refresh & tiered merge loop
    let maint_engine = engine.clone();
    let refresh_ms = cfg.refresh_interval_ms.max(200);
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_millis(refresh_ms));
        loop {
            ticker.tick().await;
            let eng = maint_engine.clone();
            let _ = tokio::task::spawn_blocking(move || eng.background_maintenance()).await;
        }
    });

    // Background telemetry time-series sampler (5s window)
    let tel_engine = engine.clone();
    let tel_ref = telemetry.clone();
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_secs(5));
        loop {
            ticker.tick().await;
            let stats = tel_engine.all_index_stats();
            let total_docs: u64 = stats.iter().map(|s| s.live_docs).sum();
            let disk_bytes: u64 = stats.iter().map(|s| s.disk_size_bytes).sum();
            tel_ref.sample_tick(5.0, total_docs, disk_bytes);
        }
    });

    let app = build_http_app(state.clone());

    let bind_addr: SocketAddr = format!("{}:{}", cfg.http_host, cfg.http_port).parse()?;
    let tls_enabled = cfg.tls_cert_path.is_some() && cfg.tls_key_path.is_some();
    let scheme = if tls_enabled { "https" } else { "http" };
    let tls_cfg = if let (Some(cert), Some(key)) = (&cfg.tls_cert_path, &cfg.tls_key_path) {
        Some(RustlsConfig::from_pem_file(cert, key).await?)
    } else {
        None
    };

    if let Some(cp) = cfg.console_port {
        let c_app = build_http_app(state);
        let c_addr: SocketAddr = format!("{}:{}", cfg.http_host, cp).parse()?;
        if let Some(c_tls) = tls_cfg.clone() {
            tracing::info!("Dedicated Console listening on https://127.0.0.1:{cp}/_ui");
            tokio::spawn(async move {
                if let Err(err) = axum_server::bind_rustls(c_addr, c_tls)
                    .serve(c_app.into_make_service())
                    .await
                {
                    tracing::error!(error = %err, "Dedicated HTTPS console server exited with error");
                }
            });
        } else {
            let c_listener = TcpListener::bind(c_addr).await?;
            tracing::info!("Dedicated Console listening on http://127.0.0.1:{cp}/_ui");
            tokio::spawn(async move {
                if let Err(err) = axum::serve(c_listener, c_app).await {
                    tracing::error!(error = %err, "Dedicated HTTP console server exited with error");
                }
            });
        }
    }

    tracing::info!("================================================================");
    tracing::info!("  RustSearch v{} (ES 8.15.0 Protocol Compatible)", env!("CARGO_PKG_VERSION"));
    tracing::info!(
        "  Node: {} (id={}) | Cluster: {} ({} node(s))",
        cfg.node_name,
        cfg.node_id,
        cfg.cluster_name,
        coord.cluster_nodes().len()
    );
    tracing::info!("  Data Dir: {} | Transport: {}", cfg.data_dir.display(), cfg.transport_addr());
    tracing::info!("  SIMD: arch={} avx2={} avx512={} neon={}", simd.arch, simd.avx2, simd.avx512f, simd.neon);
    tracing::info!(
        "  Security RBAC: {} | TLS: {} | Cold Tier: {}",
        cfg.security_enabled,
        tls_enabled,
        cfg.cold_store_uri.as_deref().unwrap_or("disabled")
    );
    tracing::info!("  ES REST Endpoint:   {}://{}/", scheme, bind_addr);
    tracing::info!("  Built-in Console:   {}://127.0.0.1:{}/_ui", scheme, cfg.http_port);
    tracing::info!("  Prometheus Metrics: {}://127.0.0.1:{}/_metrics", scheme, cfg.http_port);
    tracing::info!("================================================================");

    if let Some(tls_cfg) = tls_cfg {
        let handle = axum_server::Handle::new();
        let shutdown_handle = handle.clone();
        let shutdown_engine = engine.clone();
        tokio::spawn(async move {
            shutdown_signal().await;
            tracing::info!("Shutting down RustSearch HTTPS gracefully, flushing segments...");
            let _ = tokio::task::spawn_blocking(move || shutdown_engine.refresh_indices(None)).await;
            shutdown_handle.graceful_shutdown(Some(Duration::from_secs(5)));
        });
        axum_server::bind_rustls(bind_addr, tls_cfg)
            .handle(handle)
            .serve(app.into_make_service())
            .await?;
    } else {
        let listener = TcpListener::bind(bind_addr).await?;
        let shutdown_engine = engine.clone();
        axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                shutdown_signal().await;
                tracing::info!("Shutting down RustSearch gracefully, flushing segments...");
                let _ = tokio::task::spawn_blocking(move || shutdown_engine.refresh_indices(None)).await;
            })
            .await?;
    }

    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}

fn build_http_app(state: AppState) -> axum::Router {
    console_router(state.clone())
        .merge(es_router(state.clone()))
        .with_state(state)
        .layer(DefaultBodyLimit::max(256 * 1024 * 1024))
        .layer(RequestDecompressionLayer::new())
        .layer(CompressionLayer::new())
        .layer(CorsLayer::permissive())
}

fn parse_wal_sync_mode(raw: &str) -> anyhow::Result<WalSyncMode> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "always" => Ok(WalSyncMode::Always),
        "none" => Ok(WalSyncMode::None),
        "group_commit" => Ok(WalSyncMode::GroupCommit),
        other => anyhow::bail!(
            "invalid --wal-sync value '{other}' (expected one of: group_commit, always, none)"
        ),
    }
}

fn validate_tls_config(cfg: &NodeConfig) -> anyhow::Result<()> {
    if cfg.tls_cert_path.is_some() != cfg.tls_key_path.is_some() {
        anyhow::bail!(
            "incomplete HTTP TLS configuration: both --tls-cert and --tls-key must be set together"
        );
    }
    if cfg.transport_tls_cert_path.is_some() != cfg.transport_tls_key_path.is_some() {
        anyhow::bail!(
            "incomplete transport TLS configuration: both --transport-tls-cert and --transport-tls-key must be set together"
        );
    }
    if cfg.transport_tls_ca_path.is_some() && cfg.transport_tls_cert_path.is_none() {
        anyhow::bail!(
            "incomplete transport mTLS configuration: --transport-tls-ca requires --transport-tls-cert and --transport-tls-key"
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn raw_http_status(addr: SocketAddr, path: &str, auth: Option<&str>) -> u16 {
        let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        let mut req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n");
        if let Some(a) = auth {
            req.push_str(&format!("Authorization: {a}\r\n"));
        }
        req.push_str("\r\n");
        stream.write_all(req.as_bytes()).await.unwrap();
        let mut buf = Vec::new();
        stream.read_to_end(&mut buf).await.unwrap();
        let head = String::from_utf8_lossy(&buf);
        head.lines()
            .next()
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|s| s.parse::<u16>().ok())
            .unwrap_or(0)
    }

    #[test]
    fn test_validate_tls_and_wal_sync_fail_fast() {
        assert!(parse_wal_sync_mode("group_commit").is_ok());
        assert!(parse_wal_sync_mode("always").is_ok());
        assert!(parse_wal_sync_mode("none").is_ok());
        assert!(parse_wal_sync_mode("sync").is_err());

        let mut cfg = NodeConfig::default();
        assert!(validate_tls_config(&cfg).is_ok());
        cfg.tls_cert_path = Some(PathBuf::from("/tmp/cert.pem"));
        assert!(validate_tls_config(&cfg).is_err());
        cfg.tls_key_path = Some(PathBuf::from("/tmp/key.pem"));
        assert!(validate_tls_config(&cfg).is_ok());
        cfg.transport_tls_ca_path = Some(PathBuf::from("/tmp/ca.pem"));
        assert!(validate_tls_config(&cfg).is_err());
    }

    #[tokio::test]
    async fn test_console_api_enforces_auth_and_admin_rbac() {
        let dir = std::env::temp_dir().join(format!(
            "rs_console_auth_test_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let cfg = NodeConfig {
            data_dir: dir.clone(),
            transport_port: 29451,
            security_enabled: true,
            bootstrap_password: Some("adminpass".into()),
            ..Default::default()
        };
        let engine = Arc::new(StorageEngine::open(cfg).unwrap());
        let coord = ClusterCoordinator::start(engine).await.unwrap();
        let security =
            Arc::new(SecurityManager::open(&dir, true, Some("adminpass")).unwrap());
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
        let _ = std::fs::remove_dir_all(&dir);
    }
}
