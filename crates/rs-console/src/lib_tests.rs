use super::*;
use axum::body::Body;
use axum::http::Request;
use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use rs_cluster::{ClusterCommand, ClusterCoordinator, ShardAssignment};
use rs_common::NodeConfig;
use rs_schema::IndexMapping;
use rs_security::SecurityManager;
use rs_storage::{IndexSettings, StorageEngine};
use rs_telemetry::Telemetry;
use std::sync::Arc;
use tempfile::TempDir;
use tower::ServiceExt;

async fn build_test_state(security_enabled: bool) -> (TempDir, AppState, Router) {
    let dir = tempfile::tempdir().unwrap();
    let cfg = NodeConfig {
        data_dir: dir.path().to_path_buf(),
        transport_port: 0,
        security_enabled,
        bootstrap_password: Some("adminpass".into()),
        ..Default::default()
    };
    let engine = Arc::new(StorageEngine::open(cfg).unwrap());
    let coord = ClusterCoordinator::start(engine).await.unwrap();
    let security = Arc::new(
        SecurityManager::open(dir.path(), security_enabled, Some("adminpass")).unwrap(),
    );
    let telemetry = Arc::new(Telemetry::new(10));
    let state = AppState::new(coord, security, telemetry);
    let app = console_router(state.clone()).with_state(state.clone());
    (dir, state, app)
}

async fn get_response(app: &Router, uri: &str, auth: Option<&str>) -> (StatusCode, http::HeaderMap, Vec<u8>) {
    let mut builder = Request::builder().method("GET").uri(uri);
    if let Some(a) = auth {
        builder = builder.header(header::AUTHORIZATION, a);
    }
    let req = builder.body(Body::empty()).unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let headers = resp.headers().clone();
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap()
        .to_vec();
    (status, headers, body)
}

#[tokio::test]
async fn test_console_static_assets_redirect_spa_fallback_and_not_found() {
    let (_dir, _state, app) = build_test_state(false).await;

    // 1. /_ui redirects temporarily to /_ui/
    let (status, headers, _) = get_response(&app, "/_ui", None).await;
    assert_eq!(status, StatusCode::TEMPORARY_REDIRECT);
    assert_eq!(headers.get(header::LOCATION).unwrap(), "/_ui/");

    // 2. /_ui/ serves index.html without immutable asset cache header
    let (status, headers, body) = get_response(&app, "/_ui/", None).await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        headers
            .get(header::CONTENT_TYPE)
            .unwrap()
            .to_str()
            .unwrap()
            .contains("text/html")
    );
    assert!(headers.get(header::CACHE_CONTROL).is_none());
    assert!(!body.is_empty());

    // 3. Existing bundled asset under assets/ gets immutable Cache-Control
    let asset_path = ConsoleAssets::iter()
        .find(|p| p.starts_with("assets/"))
        .expect("console-ui/dist/assets should contain at least one asset")
        .into_owned();
    let (status, headers, asset_body) =
        get_response(&app, &format!("/_ui/{asset_path}"), None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        headers.get(header::CACHE_CONTROL).unwrap(),
        "public, max-age=31536000, immutable"
    );
    assert!(!asset_body.is_empty());

    // 4. Unknown SPA route falls back to index.html
    let (status, headers, spa_body) = get_response(&app, "/_ui/indices/orders", None).await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        headers
            .get(header::CONTENT_TYPE)
            .unwrap()
            .to_str()
            .unwrap()
            .contains("text/html")
    );
    assert_eq!(spa_body, body);

    // 5. Direct serve_file on missing asset returns 404 NOT_FOUND
    let missing_resp = serve_file("definitely-missing-asset.bin");
    assert_eq!(missing_resp.status(), StatusCode::NOT_FOUND);
    let missing_body = axum::body::to_bytes(missing_resp.into_body(), usize::MAX)
        .await
        .unwrap();
    assert!(String::from_utf8_lossy(&missing_body).contains("Console UI assets not found"));
}

#[tokio::test]
async fn test_console_api_endpoints_and_cluster_health_transitions() {
    let (_dir, state, app) = build_test_state(false).await;

    // Create an index with explicit mapping and 1 desired replica
    let mapping = IndexMapping::from_es_json(json!({
        "properties": {
            "title": { "type": "text" },
            "price": { "type": "float" }
        }
    }))
    .unwrap();
    let settings = IndexSettings {
        number_of_shards: 1,
        number_of_replicas: 1,
        ..Default::default()
    };
    state
        .coord
        .create_index("products", Some(settings), Some(mapping), None)
        .await
        .unwrap();

    // Assign replica node 2 in Raft shard routing so replica_nodes filter closure executes
    state
        .coord
        .raft
        .client_write(ClusterCommand::UpdateShardRouting {
            index: "products".into(),
            shard_id: 0,
            assignment: ShardAssignment {
                primary_node: state.coord.node_id,
                replica_nodes: vec![2],
            },
            primary_term: 1,
        })
        .await
        .unwrap();

    // 1. Overview: all primary + replica nodes live => green
    let (status, headers, body) = get_response(&app, "/_ui/api/overview", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        headers.get(header::CONTENT_TYPE).unwrap(),
        "application/json; charset=utf-8"
    );
    let overview_green: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(overview_green["status"], "green");
    assert_eq!(overview_green["es_compat_version"], "8.15.0");
    assert_eq!(overview_green["index_count"], 1);
    assert_eq!(overview_green["shard_count"], 1);

    // 2. Mark replica node 2 unreachable => yellow
    state.coord.unreachable_nodes.write().insert(2);
    let (_, _, body) = get_response(&app, "/_ui/api/overview", None).await;
    let overview_yellow: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(overview_yellow["status"], "yellow");

    // 3. Mark primary node unreachable => red
    state
        .coord
        .unreachable_nodes
        .write()
        .insert(state.coord.node_id);
    let (_, _, body) = get_response(&app, "/_ui/api/overview", None).await;
    let overview_red: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(overview_red["status"], "red");
    state.coord.unreachable_nodes.write().clear();

    // 4. /_ui/api/indices exposes mapping fields & index metadata
    let (status, _, body) = get_response(&app, "/_ui/api/indices", None).await;
    assert_eq!(status, StatusCode::OK);
    let indices: Value = serde_json::from_slice(&body).unwrap();
    let arr = indices.as_array().unwrap();
    assert_eq!(arr.len(), 1);
    assert_eq!(arr[0]["name"], "products");
    assert_eq!(arr[0]["number_of_shards"], 1);
    assert_eq!(arr[0]["number_of_replicas"], 1);
    assert_eq!(arr[0]["fields"]["title"], "text");
    assert_eq!(arr[0]["fields"]["price"], "float");

    // 5. /_ui/api/cluster
    let (status, _, body) = get_response(&app, "/_ui/api/cluster", None).await;
    assert_eq!(status, StatusCode::OK);
    let cluster: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(cluster["self_node_id"], state.coord.node_id);
    assert!(cluster["shard_routing"]["products"].is_object());
    assert!(cluster["breaker"]["limit_bytes"].as_u64().unwrap() > 0);
    assert!(cluster["cold_cache"].is_object());

    // 6. /_ui/api/governance
    let (status, _, body) = get_response(&app, "/_ui/api/governance", None).await;
    assert_eq!(status, StatusCode::OK);
    let gov: Value = serde_json::from_slice(&body).unwrap();
    assert!(gov["templates"].is_array());
    assert!(gov["pipelines"].is_object());
    assert!(gov["ilm_policies"].is_object());
    assert!(gov["ilm_states"].is_array());
    assert!(gov["snapshot_repos"].is_object());
    assert!(gov["snapshots"].is_array());

    // 7. /_ui/api/security includes users, roles, and created API keys (without secrets)
    let (kid, _, _) = state
        .security
        .create_api_key(
            "console-ci".into(),
            "elastic".into(),
            vec!["reader".into()],
            None,
        )
        .unwrap();
    let (status, _, body) = get_response(&app, "/_ui/api/security", None).await;
    assert_eq!(status, StatusCode::OK);
    let sec: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(sec["enabled"], false);
    assert!(sec["users"].as_array().unwrap().iter().any(|u| u["username"] == "elastic"));
    let keys = sec["api_keys"].as_array().unwrap();
    assert_eq!(keys.len(), 1);
    assert_eq!(keys[0]["id"], kid);
    assert_eq!(keys[0]["name"], "console-ci");
    assert_eq!(keys[0]["invalidated"], false);
    assert!(keys[0].get("key_hash").is_none());

    // 8. /_ui/api/slow_queries returns recorded slow queries
    state.telemetry.record_search(
        "products",
        25_000,
        4,
        2,
        1,
        &json!({"match": {"title": "rust"}}),
    );
    let (status, _, body) = get_response(&app, "/_ui/api/slow_queries", None).await;
    assert_eq!(status, StatusCode::OK);
    let sq: Value = serde_json::from_slice(&body).unwrap();
    let sq_arr = sq.as_array().unwrap();
    assert_eq!(sq_arr.len(), 1);
    assert_eq!(sq_arr[0]["index"], "products");
    assert_eq!(sq_arr[0]["took_ms"], 25);
    assert_eq!(sq_arr[0]["total_hits"], 4);
}

#[tokio::test]
async fn test_console_router_security_auth_enforcement() {
    let (_dir, state, app) = build_test_state(true).await;
    state
        .security
        .upsert_user(
            "viewer".into(),
            "viewpass".into(),
            vec!["reader".into()],
            None,
            None,
            true,
        )
        .unwrap();

    // Unauthenticated API access rejected with 401; static UI entry remains accessible
    let (status, _, _) = get_response(&app, "/_ui/api/overview", None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, _, _) = get_response(&app, "/_ui/", None).await;
    assert_eq!(status, StatusCode::OK);

    // Reader can access overview/cluster/indices/slow_queries, denied on /_ui/api/security
    let reader_auth = format!("Basic {}", B64.encode("viewer:viewpass"));
    let (status, _, _) = get_response(&app, "/_ui/api/overview", Some(&reader_auth)).await;
    assert_eq!(status, StatusCode::OK);
    let (status, _, _) = get_response(&app, "/_ui/api/security", Some(&reader_auth)).await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // Superuser can access /_ui/api/security
    let admin_auth = format!("Basic {}", B64.encode("elastic:adminpass"));
    let (status, _, _) = get_response(&app, "/_ui/api/security", Some(&admin_auth)).await;
    assert_eq!(status, StatusCode::OK);
}
