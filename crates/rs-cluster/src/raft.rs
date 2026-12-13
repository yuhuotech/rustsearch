use openraft::error::{
    InstallSnapshotError, NetworkError, RPCError, RaftError, RemoteError, Unreachable,
};
use openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    VoteRequest, VoteResponse,
};
use openraft::storage::{LogState, RaftLogReader, RaftSnapshotBuilder, RaftStorage, Snapshot};
use openraft::{
    Entry, EntryPayload, LogId, Raft, SnapshotMeta, StorageError, StoredMembership, Vote,
};
use parking_lot::RwLock;
use rs_common::{Result, RsError, ShardId};
use rs_schema::IndexMapping;
use rs_storage::{IndexSettings, StorageEngine};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::io::Cursor;
use std::ops::RangeBounds;
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub type NodeId = u64;

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct NodeDescriptor {
    pub node_id: NodeId,
    pub node_name: String,
    pub http_addr: String,
    pub transport_addr: String,
    pub roles: Vec<String>,
}

impl fmt::Display for NodeDescriptor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}({})", self.node_name, self.transport_addr)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardAssignment {
    pub primary_node: NodeId,
    pub replica_nodes: Vec<NodeId>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ClusterCommand {
    RegisterNode(NodeDescriptor),
    CreateIndex {
        name: String,
        settings: IndexSettings,
        mapping: IndexMapping,
        aliases: BTreeSet<String>,
        assignments: BTreeMap<ShardId, ShardAssignment>,
    },
    DeleteIndex {
        name: String,
    },
    UpdateMapping {
        index: String,
        mapping: IndexMapping,
    },
    UpdateAliases {
        actions: Vec<Value>,
    },
    UpdateShardRouting {
        index: String,
        shard_id: ShardId,
        assignment: ShardAssignment,
        primary_term: u64,
    },
    UpdateClusterSettings {
        persistent: BTreeMap<String, Value>,
        transient: BTreeMap<String, Value>,
    },
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ClusterResponse {
    pub ok: bool,
    pub message: Option<String>,
}

openraft::declare_raft_types!(
    pub RsTypeConfig:
        D = ClusterCommand,
        R = ClusterResponse,
        NodeId = NodeId,
        Node = NodeDescriptor,
);

pub type RsRaft = Raft<RsTypeConfig>;

/// Replicated cluster metadata state machine maintained identically on every Raft node.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ClusterStateMachineData {
    pub last_applied_log: Option<LogId<NodeId>>,
    pub last_membership: StoredMembership<NodeId, NodeDescriptor>,
    pub nodes: BTreeMap<NodeId, NodeDescriptor>,
    /// index_name -> (shard_id -> ShardAssignment)
    pub shard_routing: BTreeMap<String, BTreeMap<ShardId, ShardAssignment>>,
    /// index_name -> (shard_id -> primary_term)
    #[serde(default)]
    pub shard_primary_terms: BTreeMap<String, BTreeMap<ShardId, u64>>,
    #[serde(default)]
    pub persistent_settings: BTreeMap<String, Value>,
    #[serde(default)]
    pub transient_settings: BTreeMap<String, Value>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct PersistedRaftLog {
    vote: Option<Vote<NodeId>>,
    committed: Option<LogId<NodeId>>,
    last_purged_log_id: Option<LogId<NodeId>>,
    logs: BTreeMap<u64, Entry<RsTypeConfig>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StoredSnapshot {
    meta: SnapshotMeta<NodeId, NodeDescriptor>,
    data: Vec<u8>,
}

/// Persistent OpenRaft log + state machine + snapshot store wired directly to the node's local `StorageEngine`.
pub struct RaftStore {
    raft_dir: PathBuf,
    engine: Arc<StorageEngine>,
    log: RwLock<PersistedRaftLog>,
    sm: RwLock<ClusterStateMachineData>,
    snapshot: RwLock<Option<StoredSnapshot>>,
    snapshot_idx: RwLock<u64>,
    persist_lock: parking_lot::Mutex<()>,
}

fn atomic_write_fsync(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    let tmp = path.with_extension("json.tmp");
    {
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp)?;
        f.write_all(bytes)?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, path)?;
    Ok(())
}

impl RaftStore {
    pub fn open(data_dir: &Path, engine: Arc<StorageEngine>) -> Result<Arc<Self>> {
        let raft_dir = data_dir.join("raft");
        std::fs::create_dir_all(&raft_dir)?;

        let log_path = raft_dir.join("raft_log.json");
        let log = if log_path.exists() {
            serde_json::from_slice(&std::fs::read(&log_path)?)?
        } else {
            PersistedRaftLog::default()
        };

        let sm_path = raft_dir.join("cluster_state.json");
        let sm = if sm_path.exists() {
            serde_json::from_slice(&std::fs::read(&sm_path)?)?
        } else {
            ClusterStateMachineData::default()
        };

        let snap_path = raft_dir.join("raft_snapshot.json");
        let snapshot = if snap_path.exists() {
            Some(serde_json::from_slice::<StoredSnapshot>(&std::fs::read(
                &snap_path,
            )?)?)
        } else {
            None
        };

        Ok(Arc::new(Self {
            raft_dir,
            engine,
            log: RwLock::new(log),
            sm: RwLock::new(sm),
            snapshot: RwLock::new(snapshot),
            snapshot_idx: RwLock::new(0),
            persist_lock: parking_lot::Mutex::new(()),
        }))
    }

    fn persist_log(&self) -> std::result::Result<(), StorageError<NodeId>> {
        let _guard = self.persist_lock.lock();
        let bytes = serde_json::to_vec(&*self.log.read()).map_err(|e| {
            StorageError::from_io_error(
                openraft::ErrorSubject::Logs,
                openraft::ErrorVerb::Write,
                std::io::Error::other(e.to_string()),
            )
        })?;
        let p = self.raft_dir.join("raft_log.json");
        atomic_write_fsync(&p, &bytes).map_err(|e| {
            StorageError::from_io_error(
                openraft::ErrorSubject::Logs,
                openraft::ErrorVerb::Write,
                e,
            )
        })
    }

    fn persist_sm(&self) -> std::result::Result<(), StorageError<NodeId>> {
        let _guard = self.persist_lock.lock();
        let bytes = serde_json::to_vec_pretty(&*self.sm.read()).map_err(|e| {
            StorageError::from_io_error(
                openraft::ErrorSubject::StateMachine,
                openraft::ErrorVerb::Write,
                std::io::Error::other(e.to_string()),
            )
        })?;
        let p = self.raft_dir.join("cluster_state.json");
        atomic_write_fsync(&p, &bytes).map_err(|e| {
            StorageError::from_io_error(
                openraft::ErrorSubject::StateMachine,
                openraft::ErrorVerb::Write,
                e,
            )
        })
    }

    fn persist_snapshot(&self, snap: &StoredSnapshot) -> std::result::Result<(), StorageError<NodeId>> {
        let _guard = self.persist_lock.lock();
        let bytes = serde_json::to_vec(snap).map_err(|e| {
            StorageError::from_io_error(
                openraft::ErrorSubject::Snapshot(Some(snap.meta.signature())),
                openraft::ErrorVerb::Write,
                std::io::Error::other(e.to_string()),
            )
        })?;
        let p = self.raft_dir.join("raft_snapshot.json");
        atomic_write_fsync(&p, &bytes).map_err(|e| {
            StorageError::from_io_error(
                openraft::ErrorSubject::Snapshot(Some(snap.meta.signature())),
                openraft::ErrorVerb::Write,
                e,
            )
        })
    }

    pub fn state_snapshot(&self) -> ClusterStateMachineData {
        self.sm.read().clone()
    }

    fn apply_command(&self, cmd: &ClusterCommand, sm: &mut ClusterStateMachineData) -> ClusterResponse {
        match cmd {
            ClusterCommand::RegisterNode(desc) => {
                sm.nodes.insert(desc.node_id, desc.clone());
                ClusterResponse {
                    ok: true,
                    message: None,
                }
            }
            ClusterCommand::CreateIndex {
                name,
                settings,
                mapping,
                aliases,
                assignments,
            } => {
                sm.shard_routing.insert(name.clone(), assignments.clone());
                if !self.engine.index_exists(name) {
                    if let Err(e) = self.engine.create_index(
                        name,
                        Some(settings.clone()),
                        Some(mapping.clone()),
                        Some(aliases.clone()),
                    ) {
                        return ClusterResponse {
                            ok: false,
                            message: Some(e.to_string()),
                        };
                    }
                }
                ClusterResponse {
                    ok: true,
                    message: None,
                }
            }
            ClusterCommand::DeleteIndex { name } => {
                sm.shard_routing.remove(name);
                sm.shard_primary_terms.remove(name);
                let _ = self.engine.delete_index(name);
                ClusterResponse {
                    ok: true,
                    message: None,
                }
            }
            ClusterCommand::UpdateMapping { index, mapping } => {
                if let Err(e) = self.engine.update_mapping(index, mapping.clone()) {
                    return ClusterResponse {
                        ok: false,
                        message: Some(e.to_string()),
                    };
                }
                ClusterResponse {
                    ok: true,
                    message: None,
                }
            }
            ClusterCommand::UpdateAliases { actions } => {
                if let Err(e) = self.engine.update_aliases(actions) {
                    return ClusterResponse {
                        ok: false,
                        message: Some(e.to_string()),
                    };
                }
                ClusterResponse {
                    ok: true,
                    message: None,
                }
            }
            ClusterCommand::UpdateShardRouting {
                index,
                shard_id,
                assignment,
                primary_term,
            } => {
                sm.shard_routing
                    .entry(index.clone())
                    .or_default()
                    .insert(*shard_id, assignment.clone());
                sm.shard_primary_terms
                    .entry(index.clone())
                    .or_default()
                    .insert(*shard_id, *primary_term);
                if let Ok(h) = self.engine.get_index(index) {
                    if let Some(shard) = h.shards.get(*shard_id as usize) {
                        shard.set_primary_term(*primary_term);
                    }
                }
                ClusterResponse {
                    ok: true,
                    message: None,
                }
            }
            ClusterCommand::UpdateClusterSettings {
                persistent,
                transient,
            } => {
                for (k, v) in persistent {
                    if v.is_null() {
                        sm.persistent_settings.remove(k);
                    } else {
                        sm.persistent_settings.insert(k.clone(), v.clone());
                    }
                }
                for (k, v) in transient {
                    if v.is_null() {
                        sm.transient_settings.remove(k);
                    } else {
                        sm.transient_settings.insert(k.clone(), v.clone());
                    }
                }
                ClusterResponse {
                    ok: true,
                    message: None,
                }
            }
        }
    }
}

#[derive(Clone)]
pub struct RaftStoreHandle(pub Arc<RaftStore>);

impl RaftLogReader<RsTypeConfig> for RaftStoreHandle {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + fmt::Debug + Send>(
        &mut self,
        range: RB,
    ) -> std::result::Result<Vec<Entry<RsTypeConfig>>, StorageError<NodeId>> {
        let log = self.0.log.read();
        let entries = log.logs.range(range).map(|(_, v)| v.clone()).collect();
        Ok(entries)
    }
}

impl RaftSnapshotBuilder<RsTypeConfig> for RaftStoreHandle {
    async fn build_snapshot(
        &mut self,
    ) -> std::result::Result<Snapshot<RsTypeConfig>, StorageError<NodeId>> {
        let sm_data = self.0.sm.read().clone();
        let data = serde_json::to_vec(&sm_data).map_err(|e| {
            StorageError::from_io_error(
                openraft::ErrorSubject::StateMachine,
                openraft::ErrorVerb::Read,
                std::io::Error::other(e.to_string()),
            )
        })?;

        let last_applied = sm_data.last_applied_log;
        let last_membership = sm_data.last_membership.clone();
        let snapshot_id = {
            let mut idx = self.0.snapshot_idx.write();
            *idx += 1;
            format!(
                "{}-{}-{}",
                last_applied.map(|l| l.leader_id.term).unwrap_or(0),
                last_applied.map(|l| l.index).unwrap_or(0),
                *idx
            )
        };
        let meta = SnapshotMeta {
            last_log_id: last_applied,
            last_membership,
            snapshot_id,
        };
        let stored = StoredSnapshot {
            meta: meta.clone(),
            data: data.clone(),
        };
        self.0.persist_snapshot(&stored)?;
        *self.0.snapshot.write() = Some(stored);
        Ok(Snapshot {
            meta,
            snapshot: Box::new(Cursor::new(data)),
        })
    }
}

#[allow(deprecated)]
impl RaftStorage<RsTypeConfig> for RaftStoreHandle {
    type LogReader = Self;
    type SnapshotBuilder = Self;

    async fn save_vote(&mut self, vote: &Vote<NodeId>) -> std::result::Result<(), StorageError<NodeId>> {
        self.0.log.write().vote = Some(*vote);
        self.0.persist_log()
    }

    async fn read_vote(&mut self) -> std::result::Result<Option<Vote<NodeId>>, StorageError<NodeId>> {
        Ok(self.0.log.read().vote)
    }

    async fn save_committed(
        &mut self,
        committed: Option<LogId<NodeId>>,
    ) -> std::result::Result<(), StorageError<NodeId>> {
        self.0.log.write().committed = committed;
        self.0.persist_log()
    }

    async fn read_committed(
        &mut self,
    ) -> std::result::Result<Option<LogId<NodeId>>, StorageError<NodeId>> {
        Ok(self.0.log.read().committed)
    }

    async fn get_log_state(
        &mut self,
    ) -> std::result::Result<LogState<RsTypeConfig>, StorageError<NodeId>> {
        let log = self.0.log.read();
        let last_purged = log.last_purged_log_id;
        let last_log = log
            .logs
            .iter()
            .next_back()
            .map(|(_, e)| e.log_id)
            .or(last_purged);
        Ok(LogState {
            last_purged_log_id: last_purged,
            last_log_id: last_log,
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn append_to_log<I>(&mut self, entries: I) -> std::result::Result<(), StorageError<NodeId>>
    where
        I: IntoIterator<Item = Entry<RsTypeConfig>> + Send,
    {
        {
            let mut log = self.0.log.write();
            for entry in entries {
                log.logs.insert(entry.log_id.index, entry);
            }
        }
        self.0.persist_log()
    }

    async fn delete_conflict_logs_since(
        &mut self,
        log_id: LogId<NodeId>,
    ) -> std::result::Result<(), StorageError<NodeId>> {
        {
            let mut log = self.0.log.write();
            let keys: Vec<u64> = log.logs.range(log_id.index..).map(|(k, _)| *k).collect();
            for k in keys {
                log.logs.remove(&k);
            }
        }
        self.0.persist_log()
    }

    async fn purge_logs_upto(
        &mut self,
        log_id: LogId<NodeId>,
    ) -> std::result::Result<(), StorageError<NodeId>> {
        {
            let mut log = self.0.log.write();
            log.last_purged_log_id = Some(log_id);
            let keys: Vec<u64> = log.logs.range(..=log_id.index).map(|(k, _)| *k).collect();
            for k in keys {
                log.logs.remove(&k);
            }
        }
        self.0.persist_log()
    }

    async fn last_applied_state(
        &mut self,
    ) -> std::result::Result<
        (Option<LogId<NodeId>>, StoredMembership<NodeId, NodeDescriptor>),
        StorageError<NodeId>,
    > {
        let sm = self.0.sm.read();
        Ok((sm.last_applied_log, sm.last_membership.clone()))
    }

    async fn apply_to_state_machine(
        &mut self,
        entries: &[Entry<RsTypeConfig>],
    ) -> std::result::Result<Vec<ClusterResponse>, StorageError<NodeId>> {
        let mut responses = Vec::with_capacity(entries.len());
        {
            let mut sm = self.0.sm.write();
            for entry in entries {
                sm.last_applied_log = Some(entry.log_id);
                match &entry.payload {
                    EntryPayload::Blank => {
                        responses.push(ClusterResponse {
                            ok: true,
                            message: None,
                        });
                    }
                    EntryPayload::Normal(cmd) => {
                        responses.push(self.0.apply_command(cmd, &mut sm));
                    }
                    EntryPayload::Membership(mem) => {
                        sm.last_membership = StoredMembership::new(Some(entry.log_id), mem.clone());
                        for (nid, desc) in mem.nodes() {
                            sm.nodes.insert(*nid, desc.clone());
                        }
                        responses.push(ClusterResponse {
                            ok: true,
                            message: None,
                        });
                    }
                }
            }
        }
        self.0.persist_sm()?;
        Ok(responses)
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    async fn begin_receiving_snapshot(
        &mut self,
    ) -> std::result::Result<Box<Cursor<Vec<u8>>>, StorageError<NodeId>> {
        Ok(Box::new(Cursor::new(Vec::new())))
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<NodeId, NodeDescriptor>,
        snapshot: Box<Cursor<Vec<u8>>>,
    ) -> std::result::Result<(), StorageError<NodeId>> {
        let raw = snapshot.into_inner();
        let new_sm: ClusterStateMachineData = serde_json::from_slice(&raw).map_err(|e| {
            StorageError::from_io_error(
                openraft::ErrorSubject::Snapshot(Some(meta.signature())),
                openraft::ErrorVerb::Read,
                std::io::Error::other(e.to_string()),
            )
        })?;
        // Ensure local StorageEngine materializes all indices present in snapshot!
        for idx_name in new_sm.shard_routing.keys() {
            if !self.0.engine.index_exists(idx_name) {
                let num_shards = new_sm
                    .shard_routing
                    .get(idx_name)
                    .map(|m| m.len() as u32)
                    .unwrap_or(1);
                let mut st = IndexSettings::default();
                st.number_of_shards = num_shards.max(1);
                let _ = self.0.engine.create_index(idx_name, Some(st), None, None);
            }
        }
        let stored = StoredSnapshot {
            meta: meta.clone(),
            data: raw,
        };
        self.0.persist_snapshot(&stored)?;
        *self.0.sm.write() = new_sm;
        *self.0.snapshot.write() = Some(stored);
        self.0.persist_sm()?;
        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> std::result::Result<Option<Snapshot<RsTypeConfig>>, StorageError<NodeId>> {
        let guard = self.0.snapshot.read();
        Ok(guard.as_ref().map(|s| Snapshot {
            meta: s.meta.clone(),
            snapshot: Box::new(Cursor::new(s.data.clone())),
        }))
    }
}

/// HTTP/2 JSON Raft RPC network factory connecting cluster nodes via `transport_port`.
#[derive(Clone)]
pub struct HttpRaftNetworkFactory {
    client: reqwest::Client,
    use_tls: bool,
}

impl Default for HttpRaftNetworkFactory {
    fn default() -> Self {
        Self::new()
    }
}

impl HttpRaftNetworkFactory {
    pub fn new() -> Self {
        let client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(5))
            .build()
            .expect("reqwest client");
        Self {
            client,
            use_tls: false,
        }
    }

    pub fn with_client(client: reqwest::Client, use_tls: bool) -> Self {
        Self { client, use_tls }
    }
}

impl RaftNetworkFactory<RsTypeConfig> for HttpRaftNetworkFactory {
    type Network = HttpRaftNetwork;

    async fn new_client(&mut self, target: NodeId, node: &NodeDescriptor) -> Self::Network {
        HttpRaftNetwork {
            client: self.client.clone(),
            use_tls: self.use_tls,
            target,
            node: node.clone(),
        }
    }
}

pub struct HttpRaftNetwork {
    client: reqwest::Client,
    use_tls: bool,
    target: NodeId,
    node: NodeDescriptor,
}

impl HttpRaftNetwork {
    async fn send_rpc<Req, Resp, Err>(
        &self,
        path: &str,
        req: &Req,
    ) -> std::result::Result<Resp, RPCError<NodeId, NodeDescriptor, Err>>
    where
        Req: Serialize,
        Resp: for<'de> Deserialize<'de>,
        Err: std::error::Error + for<'de> Deserialize<'de>,
    {
        let scheme = if self.use_tls { "https" } else { "http" };
        let url = format!("{scheme}://{}{}", self.node.transport_addr, path);
        let resp = self
            .client
            .post(&url)
            .json(req)
            .send()
            .await
            .map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))?;
        let status = resp.status();
        let bytes = resp
            .bytes()
            .await
            .map_err(|e| RPCError::Network(NetworkError::new(&e)))?;
        if !status.is_success() {
            let io_err = std::io::Error::other(format!(
                "raft rpc {url} returned HTTP {status}: {}",
                String::from_utf8_lossy(&bytes)
            ));
            return Err(RPCError::Network(NetworkError::new(&io_err)));
        }
        serde_json::from_slice::<std::result::Result<Resp, Err>>(&bytes)
            .map_err(|e| RPCError::Network(NetworkError::new(&e)))?
            .map_err(|e| {
                RPCError::RemoteError(RemoteError::new_with_node(
                    self.target,
                    self.node.clone(),
                    e,
                ))
            })
    }
}

impl RaftNetwork<RsTypeConfig> for HttpRaftNetwork {
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<RsTypeConfig>,
        _option: RPCOption,
    ) -> std::result::Result<
        AppendEntriesResponse<NodeId>,
        RPCError<NodeId, NodeDescriptor, RaftError<NodeId>>,
    > {
        self.send_rpc("/raft/append_entries", &rpc).await
    }

    async fn install_snapshot(
        &mut self,
        rpc: InstallSnapshotRequest<RsTypeConfig>,
        _option: RPCOption,
    ) -> std::result::Result<
        InstallSnapshotResponse<NodeId>,
        RPCError<NodeId, NodeDescriptor, RaftError<NodeId, InstallSnapshotError>>,
    > {
        self.send_rpc("/raft/install_snapshot", &rpc).await
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<NodeId>,
        _option: RPCOption,
    ) -> std::result::Result<
        VoteResponse<NodeId>,
        RPCError<NodeId, NodeDescriptor, RaftError<NodeId>>,
    > {
        self.send_rpc("/raft/vote", &rpc).await
    }
}

pub async fn start_raft_node(
    node_id: NodeId,
    cluster_name: &str,
    store: Arc<RaftStore>,
    rpc_client: Option<reqwest::Client>,
    use_tls: bool,
) -> Result<RsRaft> {
    let config = Arc::new(
        openraft::Config {
            cluster_name: cluster_name.to_string(),
            heartbeat_interval: 250,
            election_timeout_min: 750,
            election_timeout_max: 1500,
            ..Default::default()
        }
        .validate()
        .map_err(|e| RsError::Internal(format!("raft config invalid: {e}")))?,
    );
    let (log_store, state_machine) = openraft::storage::Adaptor::new(RaftStoreHandle(store));
    let network = match rpc_client {
        Some(c) => HttpRaftNetworkFactory::with_client(c, use_tls),
        None => HttpRaftNetworkFactory::new(),
    };
    Raft::new(node_id, config, network, log_store, state_machine)
        .await
        .map_err(|e| RsError::Internal(format!("raft startup failed: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rs_common::NodeConfig;
    use tempfile::tempdir;

    #[tokio::test]
    async fn test_raft_store_persists_snapshot_across_restart() {
        let dir = tempdir().unwrap();
        let eng = Arc::new(
            StorageEngine::open(NodeConfig {
                data_dir: dir.path().to_path_buf(),
                ..Default::default()
            })
            .unwrap(),
        );
        let store = RaftStore::open(dir.path(), eng.clone()).unwrap();
        let mut handle = RaftStoreHandle(store);
        let built = handle.build_snapshot().await.unwrap();
        let snap_id = built.meta.snapshot_id.clone();

        // Reopen RaftStore from disk and verify snapshot survives restart
        let reopened = RaftStore::open(dir.path(), eng).unwrap();
        let mut handle2 = RaftStoreHandle(reopened);
        let loaded = handle2
            .get_current_snapshot()
            .await
            .unwrap()
            .expect("persisted raft snapshot lost after restart");
        assert_eq!(loaded.meta.snapshot_id, snap_id);
    }
}

#[cfg(test)]
#[path = "raft_tests.rs"]
mod raft_tests;
