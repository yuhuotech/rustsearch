use serde::{Deserialize, Serialize};
use std::path::PathBuf;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum WalSyncMode {
    #[default]
    GroupCommit,
    Always,
    None,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeConfig {
    pub node_id: u64,
    pub node_name: String,
    pub cluster_name: String,
    pub http_host: String,
    pub http_port: u16,
    pub transport_host: String,
    pub transport_port: u16,
    pub console_port: Option<u16>,
    /// Optional peer transport addresses (`host:port`) to join an existing Raft cluster.
    pub seed_nodes: Vec<String>,
    /// Roles: `master`, `data_hot`, `data_cold`, `coordinator`, `ingest`.
    pub roles: Vec<String>,
    pub data_dir: PathBuf,
    pub default_shards: u32,
    pub refresh_interval_ms: u64,
    pub merge_interval_ms: u64,
    pub slow_query_threshold_ms: u64,
    pub wal_sync_mode: WalSyncMode,
    pub memtable_flush_docs: usize,
    pub memtable_flush_bytes: usize,
    pub max_query_memory_bytes: usize,
    /// Cold-tier object store URI (`fs:///path/to/cold` or `s3://bucket/prefix`).
    pub cold_store_uri: Option<String>,
    pub s3_endpoint: Option<String>,
    pub s3_region: Option<String>,
    pub s3_access_key: Option<String>,
    pub s3_secret_key: Option<String>,
    pub cold_cache_max_bytes: u64,
    /// Enterprise security & TLS switches
    pub security_enabled: bool,
    pub bootstrap_password: Option<String>,
    pub tls_cert_path: Option<PathBuf>,
    pub tls_key_path: Option<PathBuf>,
    /// Optional inter-node transport TLS / mTLS certificate, key, and CA bundle (port 9300).
    #[serde(default)]
    pub transport_tls_cert_path: Option<PathBuf>,
    #[serde(default)]
    pub transport_tls_key_path: Option<PathBuf>,
    #[serde(default)]
    pub transport_tls_ca_path: Option<PathBuf>,
}

impl Default for NodeConfig {
    fn default() -> Self {
        Self {
            node_id: 1,
            node_name: "rustsearch-node-1".to_string(),
            cluster_name: "rustsearch-cluster".to_string(),
            http_host: "0.0.0.0".to_string(),
            http_port: 9200,
            transport_host: "127.0.0.1".to_string(),
            transport_port: 9300,
            console_port: None,
            seed_nodes: Vec::new(),
            roles: vec![
                "master".into(),
                "data_hot".into(),
                "data_cold".into(),
                "coordinator".into(),
                "ingest".into(),
            ],
            data_dir: PathBuf::from("./data"),
            default_shards: 1,
            refresh_interval_ms: 1000,
            merge_interval_ms: 5000,
            slow_query_threshold_ms: 100,
            wal_sync_mode: WalSyncMode::GroupCommit,
            memtable_flush_docs: 30_000,
            memtable_flush_bytes: 32 * 1024 * 1024,
            max_query_memory_bytes: 512 * 1024 * 1024,
            cold_store_uri: None,
            s3_endpoint: None,
            s3_region: Some("us-east-1".into()),
            s3_access_key: None,
            s3_secret_key: None,
            cold_cache_max_bytes: 2 * 1024 * 1024 * 1024,
            security_enabled: false,
            bootstrap_password: None,
            tls_cert_path: None,
            tls_key_path: None,
            transport_tls_cert_path: None,
            transport_tls_key_path: None,
            transport_tls_ca_path: None,
        }
    }
}

impl NodeConfig {
    pub fn from_toml_file(path: &std::path::Path) -> crate::Result<Self> {
        let content = std::fs::read_to_string(path)?;
        toml::from_str(&content)
            .map_err(|e| crate::RsError::IllegalArgument(format!("invalid config toml: {e}")))
    }

    pub fn transport_addr(&self) -> String {
        format!("{}:{}", self.transport_host, self.transport_port)
    }

    pub fn http_advertised_addr(&self) -> String {
        let host = if self.http_host == "0.0.0.0" {
            "127.0.0.1"
        } else {
            self.http_host.as_str()
        };
        format!("{}:{}", host, self.http_port)
    }
}

#[cfg(test)]
#[path = "config_tests.rs"]
mod config_tests;
