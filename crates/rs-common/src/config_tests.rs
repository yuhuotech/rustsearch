use super::*;
use crate::RsError;
use tempfile::tempdir;

#[test]
fn test_node_config_addrs_and_defaults() {
    let mut cfg = NodeConfig::default();
    assert_eq!(cfg.transport_addr(), "127.0.0.1:9300");
    assert_eq!(cfg.http_advertised_addr(), "127.0.0.1:9200");
    assert_eq!(cfg.wal_sync_mode, WalSyncMode::GroupCommit);

    cfg.http_host = "10.20.30.40".to_string();
    cfg.http_port = 9201;
    cfg.transport_host = "10.20.30.40".to_string();
    cfg.transport_port = 9301;
    assert_eq!(cfg.http_advertised_addr(), "10.20.30.40:9201");
    assert_eq!(cfg.transport_addr(), "10.20.30.40:9301");
}

#[test]
fn test_node_config_from_toml_file_roundtrip_and_errors() {
    let dir = tempdir().unwrap();

    // 1. Valid TOML file roundtrip
    let mut original = NodeConfig::default();
    original.node_id = 42;
    original.node_name = "node-42".to_string();
    original.cluster_name = "prod-cluster".to_string();
    original.http_host = "192.168.1.10".to_string();
    original.http_port = 9220;
    original.wal_sync_mode = WalSyncMode::Always;
    original.security_enabled = true;
    original.cold_store_uri = Some("fs:///tmp/cold".to_string());

    let toml_text = toml::to_string(&original).unwrap();
    let valid_path = dir.path().join("node.toml");
    std::fs::write(&valid_path, toml_text).unwrap();

    let loaded = NodeConfig::from_toml_file(&valid_path).unwrap();
    assert_eq!(loaded.node_id, 42);
    assert_eq!(loaded.node_name, "node-42");
    assert_eq!(loaded.cluster_name, "prod-cluster");
    assert_eq!(loaded.http_advertised_addr(), "192.168.1.10:9220");
    assert_eq!(loaded.wal_sync_mode, WalSyncMode::Always);
    assert!(loaded.security_enabled);
    assert_eq!(loaded.cold_store_uri.as_deref(), Some("fs:///tmp/cold"));

    // 2. Missing file returns Io error
    let missing = dir.path().join("does-not-exist.toml");
    let err = NodeConfig::from_toml_file(&missing).unwrap_err();
    assert!(matches!(err, RsError::Io(_)));
    assert_eq!(err.status_code(), 500);

    // 3. Invalid TOML returns IllegalArgument
    let bad_path = dir.path().join("bad.toml");
    std::fs::write(&bad_path, "node_id = \"not-a-number\"\n").unwrap();
    let err = NodeConfig::from_toml_file(&bad_path).unwrap_err();
    assert!(matches!(err, RsError::IllegalArgument(_)));
    assert_eq!(err.status_code(), 400);
    assert!(err.to_string().contains("invalid config toml"));
}
