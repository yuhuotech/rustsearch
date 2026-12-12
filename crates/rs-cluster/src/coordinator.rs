use crate::cold_store::{ColdSegmentCache, ColdStoreFetcher, ObjectStore};
use crate::ilm::IlmManager;
use crate::raft::{
    ClusterCommand, ClusterResponse, NodeDescriptor, NodeId, RaftStore, RsRaft, ShardAssignment,
    start_raft_node,
};
use crate::snapshot::SnapshotManager;
use crate::tasks::TaskManager;
use crate::transport::{
    CountRpcReq, MaintenanceRpcReq, RpcWriteOp, SearchPartialRpcReq, ShardExportSinceReq,
    ShardExportSinceResp, ShardGetRpcReq, ShardGetRpcResp, ShardSyncAllReq, ShardSyncAllResp,
    ShardWriteRpcOutcome, ShardWriteRpcReq, ShardWriteRpcResp, transport_router,
};
use parking_lot::RwLock;
use rs_common::{
    CircuitBreaker, NodeConfig, PrimaryTerm, Result, RsError, SeqNo, ShardId, shard_for_routing,
};
use rs_query::{
    DistributedPartialResult, QueryNode, SearchRequest, SearchResponse, SearchSessionManager,
    execute_count, execute_search_partial, execute_search_with_breaker, finalize_partial_results,
};
use rs_schema::IndexMapping;
use rs_storage::{
    BulkAction, BulkItemResult, IndexSettings, RetrievedDoc, ShardWriteRequest, StorageEngine,
    WriteOpType, WriteOutcome,
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::net::TcpListener;

/// Unified Cluster Coordinator integrating OpenRaft metadata consensus, distributed shard routing,
/// Primary-Replica replication, Scatter-Gather query/aggregation merging, Cold ObjectStore, ILM, and Snapshots.
pub struct ClusterCoordinator {
    pub node_id: NodeId,
    pub self_desc: NodeDescriptor,
    pub engine: Arc<StorageEngine>,
    pub raft: RsRaft,
    pub store: Arc<RaftStore>,
    pub rpc_client: reqwest::Client,
    pub transport_tls: bool,
    pub cold_store: Option<ObjectStore>,
    pub cold_cache: Arc<ColdSegmentCache>,
    pub ilm: Arc<IlmManager>,
    pub snapshots: Arc<SnapshotManager>,
    pub tasks: Arc<TaskManager>,
    pub breaker: Arc<CircuitBreaker>,
    pub sessions: Arc<SearchSessionManager>,
    pub unreachable_nodes: RwLock<BTreeSet<NodeId>>,
    peer_fail_counts: RwLock<BTreeMap<NodeId, u32>>,
}

impl ClusterCoordinator {
    pub async fn start(engine: Arc<StorageEngine>) -> Result<Arc<Self>> {
        let cfg = &engine.config;
        let (rpc_client, transport_tls) = build_transport_client(cfg)?;
        let raft_client = build_transport_client_with_timeout(cfg, Duration::from_secs(5))?.0;
        let store = RaftStore::open(&cfg.data_dir, engine.clone())?;
        let raft = start_raft_node(
            cfg.node_id,
            &cfg.cluster_name,
            store.clone(),
            Some(raft_client),
            transport_tls,
        )
        .await?;

        let cold_store = if let Some(uri) = &cfg.cold_store_uri {
            Some(ObjectStore::from_uri(
                uri,
                cfg.s3_endpoint.as_deref(),
                cfg.s3_region.as_deref(),
                cfg.s3_access_key.as_deref(),
                cfg.s3_secret_key.as_deref(),
            )?)
        } else {
            None
        };
        let cold_cache =
            ColdSegmentCache::open(cfg.data_dir.join("cold_cache"), cfg.cold_cache_max_bytes)?;

        // Wire transparent Cold-Tier Segment Fetcher into StorageEngine so archived/offloaded segments
        // remain 100% searchable without requiring local hot `.rseg` files!
        if let Some(ref cs) = cold_store {
            let fetcher = ColdStoreFetcher::new(
                cs.clone(),
                cold_cache.clone(),
                tokio::runtime::Handle::current(),
            );
            engine.set_cold_fetcher(fetcher);
        }

        let ilm = Arc::new(IlmManager::open(&cfg.data_dir)?);
        let snapshots = Arc::new(SnapshotManager::open(&cfg.data_dir)?);
        let tasks = Arc::new(TaskManager::new(cfg.node_name.clone()));
        let breaker = CircuitBreaker::new(cfg.max_query_memory_bytes);
        let sessions = Arc::new(SearchSessionManager::new());

        let self_desc = NodeDescriptor {
            node_id: cfg.node_id,
            node_name: cfg.node_name.clone(),
            http_addr: cfg.http_advertised_addr(),
            transport_addr: cfg.transport_addr(),
            roles: cfg.roles.clone(),
        };

        let coord = Arc::new(Self {
            node_id: cfg.node_id,
            self_desc: self_desc.clone(),
            engine: engine.clone(),
            raft,
            store,
            rpc_client,
            transport_tls,
            cold_store,
            cold_cache,
            ilm,
            snapshots,
            tasks,
            breaker,
            sessions,
            unreachable_nodes: RwLock::new(BTreeSet::new()),
            peer_fail_counts: RwLock::new(BTreeMap::new()),
        });

        // 1. Bind internal node-to-node transport listener on `transport_port` (default 9300),
        // with optional TLS / mTLS when `--transport-tls-cert` & `--transport-tls-key` are configured.
        let t_addr: SocketAddr = format!("{}:{}", cfg.transport_host, cfg.transport_port)
            .parse()
            .map_err(|e| RsError::IllegalArgument(format!("invalid transport addr: {e}")))?;
        let t_router = transport_router(coord.clone());
        if let (Some(cert_p), Some(key_p)) = (&cfg.transport_tls_cert_path, &cfg.transport_tls_key_path)
        {
            #[allow(deprecated)]
            let _ = rustls::crypto::ring::default_provider().install_default();
            let tls_cfg = build_transport_server_tls(
                cert_p,
                key_p,
                cfg.transport_tls_ca_path.as_deref(),
            )?;
            let std_listener = std::net::TcpListener::bind(t_addr)?;
            std_listener.set_nonblocking(true)?;
            tokio::spawn(async move {
                if let Err(err) = axum_server::from_tcp_rustls(std_listener, tls_cfg)
                    .serve(t_router.into_make_service())
                    .await
                {
                    tracing::error!(error = %err, "transport TLS server exited with error");
                }
            });
        } else {
            let listener = TcpListener::bind(t_addr).await?;
            tokio::spawn(async move {
                if let Err(err) = axum::serve(listener, t_router).await {
                    tracing::error!(error = %err, "transport HTTP server exited with error");
                }
            });
        }

        // 2. Bootstrap single-node Raft or join seed cluster (skip seed join if already initialized on restart).
        let is_initialized = coord.raft.is_initialized().await.unwrap_or(false);
        if cfg.seed_nodes.is_empty() {
            if !is_initialized {
                let mut members = BTreeMap::new();
                members.insert(cfg.node_id, self_desc.clone());
                let _ = coord.raft.initialize(members).await;
                coord.wait_for_leader(Duration::from_secs(5)).await;
                let _ = coord
                    .propose_command(ClusterCommand::RegisterNode(self_desc))
                    .await;
            }
        } else if !is_initialized {
            coord.join_seed_cluster(&cfg.seed_nodes).await?;
        }

        // 3. Background ILM lifecycle evaluator (runs every 15s)
        let ilm_coord = coord.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(15));
            loop {
                ticker.tick().await;
                let _ = ilm_coord
                    .ilm
                    .evaluate_once(&ilm_coord.engine, ilm_coord.cold_store.as_ref())
                    .await;
            }
        });

        // 4. Background Peer Health Check, Automatic Primary Promotion & Peer Recovery (runs every 2s)
        let ha_coord = coord.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(2));
            loop {
                ticker.tick().await;
                if !ha_coord.is_single_node() {
                    let _ = ha_coord.check_and_failover_once().await;
                }
            }
        });

        Ok(coord)
    }

    pub fn transport_scheme(&self) -> &'static str {
        if self.transport_tls { "https" } else { "http" }
    }

    fn pick_live_shard_owner(&self, assign: &ShardAssignment) -> NodeId {
        if assign.primary_node == self.node_id || assign.replica_nodes.contains(&self.node_id) {
            return self.node_id;
        }
        let dead = self.unreachable_nodes.read();
        if !dead.contains(&assign.primary_node) {
            return assign.primary_node;
        }
        if let Some(&rep) = assign.replica_nodes.iter().find(|r| !dead.contains(r)) {
            return rep;
        }
        assign.primary_node
    }

    async fn wait_for_leader(&self, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if self.raft.metrics().borrow().current_leader.is_some() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn join_seed_cluster(&self, seeds: &[String]) -> Result<()> {
        let mut last_err = String::new();
        for _attempt in 0..10 {
            for seed in seeds {
                let url = format!("{}://{seed}/raft/join", self.transport_scheme());
                match self.rpc_client.post(&url).json(&self.self_desc).send().await {
                    Ok(resp) if resp.status().is_success() => {
                        self.wait_for_leader(Duration::from_secs(5)).await;
                        return Ok(());
                    }
                    Ok(resp) => {
                        last_err = format!("seed {seed} returned HTTP {}", resp.status());
                    }
                    Err(e) => {
                        last_err = format!("seed {seed} unreachable: {e}");
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
        Err(RsError::Internal(format!(
            "failed to join seed cluster: {last_err}"
        )))
    }

    pub fn cluster_nodes(&self) -> Vec<NodeDescriptor> {
        let sm = self.store.state_snapshot();
        if sm.nodes.is_empty() {
            vec![self.self_desc.clone()]
        } else {
            sm.nodes.into_values().collect()
        }
    }

    pub fn is_single_node(&self) -> bool {
        self.cluster_nodes().len() <= 1
    }

    pub fn current_leader_id(&self) -> Option<NodeId> {
        self.raft.metrics().borrow().current_leader
    }

    /// Submits a metadata command through OpenRaft (automatically forwards to Leader if called on a Follower).
    pub async fn propose_command(&self, cmd: ClusterCommand) -> Result<ClusterResponse> {
        self.propose_command_inner(cmd, false).await
    }

    pub(crate) async fn propose_command_inner(
        &self,
        cmd: ClusterCommand,
        already_forwarded: bool,
    ) -> Result<ClusterResponse> {
        let metrics = self.raft.metrics().borrow().clone();
        if let Some(leader_id) = metrics.current_leader {
            if leader_id != self.node_id {
                if already_forwarded {
                    return Err(RsError::Internal(
                        "raft propose forwarding loop detected: node is not current leader".into(),
                    ));
                }
                if let Some(leader_desc) = self.store.state_snapshot().nodes.get(&leader_id) {
                    let url = format!(
                        "{}://{}/raft/propose",
                        self.transport_scheme(),
                        leader_desc.transport_addr
                    );
                    let resp = self
                        .rpc_client
                        .post(&url)
                        .header("X-RustSearch-Forwarded", "1")
                        .json(&cmd)
                        .send()
                        .await
                        .map_err(|e| RsError::Internal(format!("forward to leader failed: {e}")))?;
                    if !resp.status().is_success() {
                        return Err(RsError::Internal(format!(
                            "leader returned {}: {}",
                            resp.status(),
                            resp.text().await.unwrap_or_default()
                        )));
                    }
                    let out: ClusterResponse = resp
                        .json()
                        .await
                        .map_err(|e| RsError::Internal(format!("leader resp decode: {e}")))?;
                    return Ok(out);
                }
            }
        }

        let write_res = self
            .raft
            .client_write(cmd)
            .await
            .map_err(|e| RsError::Internal(format!("raft commit failed: {e}")))?;
        Ok(write_res.data)
    }

    /// Cluster-wide Create Index via Raft with balanced Primary + Replica shard assignment across nodes.
    pub async fn create_index(
        &self,
        name: &str,
        settings: Option<IndexSettings>,
        mapping: Option<IndexMapping>,
        aliases: Option<BTreeSet<String>>,
    ) -> Result<()> {
        if self.engine.index_exists(name) {
            return Err(RsError::ResourceAlreadyExists(name.to_string()));
        }
        let eff_settings = settings.unwrap_or_else(|| IndexSettings {
            number_of_shards: self.engine.config.default_shards.max(1),
            number_of_replicas: 0,
            refresh_interval_ms: self.engine.config.refresh_interval_ms,
            ..IndexSettings::default()
        });
        let eff_mapping = mapping.unwrap_or_default();
        let eff_aliases = aliases.unwrap_or_default();

        let nodes = self.cluster_nodes();
        let mut assignments = BTreeMap::new();
        let n_nodes = nodes.len().max(1);
        for sid in 0..eff_settings.number_of_shards.max(1) {
            let p_idx = (sid as usize) % n_nodes;
            let primary_node = nodes[p_idx].node_id;
            let mut replicas = Vec::new();
            let rep_cnt = (eff_settings.number_of_replicas as usize).min(n_nodes.saturating_sub(1));
            for r in 1..=rep_cnt {
                replicas.push(nodes[(p_idx + r) % n_nodes].node_id);
            }
            assignments.insert(
                sid,
                ShardAssignment {
                    primary_node,
                    replica_nodes: replicas,
                },
            );
        }

        let resp = self
            .propose_command(ClusterCommand::CreateIndex {
                name: name.to_string(),
                settings: eff_settings,
                mapping: eff_mapping,
                aliases: eff_aliases,
                assignments,
            })
            .await?;
        if !resp.ok {
            return Err(RsError::Internal(
                resp.message.unwrap_or_else(|| "create index failed".into()),
            ));
        }
        // Wait briefly for Raft log to apply locally on Follower if forwarded
        for _ in 0..40 {
            if self.engine.index_exists(name) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        Ok(())
    }

    pub async fn delete_index(&self, pattern: &str) -> Result<Vec<String>> {
        let targets = self.engine.resolve_indices_including_closed(pattern)?;
        if targets.is_empty() {
            return Err(RsError::IndexNotFound(pattern.to_string()));
        }
        let mut names = Vec::new();
        for h in targets {
            let _ = self
                .propose_command(ClusterCommand::DeleteIndex {
                    name: h.name.clone(),
                })
                .await?;
            names.push(h.name.clone());
        }
        Ok(names)
    }

    pub async fn update_mapping(&self, index: &str, mapping: IndexMapping) -> Result<()> {
        let resp = self
            .propose_command(ClusterCommand::UpdateMapping {
                index: index.to_string(),
                mapping,
            })
            .await?;
        if !resp.ok {
            return Err(RsError::MapperParsing(
                resp.message.unwrap_or_else(|| "mapping update failed".into()),
            ));
        }
        Ok(())
    }

    pub async fn update_aliases(&self, actions: Vec<Value>) -> Result<()> {
        let resp = self
            .propose_command(ClusterCommand::UpdateAliases { actions })
            .await?;
        if !resp.ok {
            return Err(RsError::IllegalArgument(
                resp.message.unwrap_or_else(|| "aliases update failed".into()),
            ));
        }
        Ok(())
    }

    /// Cluster-aware single document write with automatic Primary forwarding & Replica replication.
    pub async fn distributed_put_doc(
        &self,
        index: &str,
        id: String,
        source: Vec<u8>,
        routing: Option<&str>,
        op_type: WriteOpType,
        if_seq_no: Option<SeqNo>,
        if_primary_term: Option<PrimaryTerm>,
        refresh: bool,
    ) -> Result<(String, ShardId, WriteOutcome)> {
        if !self.engine.index_exists(index) {
            if self.is_single_node() {
                let _ = self.engine.get_or_create_index(index)?;
            } else {
                let _ = self.create_index(index, None, None, None).await;
            }
        }
        if self.is_single_node() {
            let eng = self.engine.clone();
            let idx = index.to_string();
            let rt = routing.map(|s| s.to_string());
            return tokio::task::spawn_blocking(move || {
                eng.index_doc(
                    &idx,
                    id,
                    source,
                    rt.as_deref(),
                    op_type,
                    if_seq_no,
                    if_primary_term,
                    refresh,
                )
            })
            .await
            .map_err(|e| RsError::Internal(format!("write join: {e}")))?;
        }

        let handle = self.engine.get_index(index)?;
        let sid = shard_for_routing(routing.unwrap_or(&id), handle.shards.len() as u32);
        let req = ShardWriteRpcReq {
            index: handle.name.clone(),
            shard_id: sid,
            is_replica_sync: false,
            refresh,
            ops: vec![RpcWriteOp::Put {
                id,
                source,
                create_only: op_type == WriteOpType::Create,
                if_seq_no,
                if_primary_term,
            }],
        };
        let resp = self.route_shard_write(&handle.name, sid, req).await?;
        let first = resp
            .outcomes
            .into_iter()
            .next()
            .ok_or_else(|| RsError::Internal("empty write rpc response".into()))?;
        if !first.ok {
            return Err(RsError::Internal(
                first.error.unwrap_or_else(|| "remote write failed".into()),
            ));
        }
        Ok((
            handle.name.clone(),
            sid,
            WriteOutcome {
                id: first.id,
                version: first.version,
                seq_no: first.seq_no,
                primary_term: first.primary_term,
                result: match first.result.as_str() {
                    "created" => "created",
                    "deleted" => "deleted",
                    "not_found" => "not_found",
                    _ => "updated",
                },
            },
        ))
    }

    pub async fn distributed_delete_doc(
        &self,
        index: &str,
        id: String,
        routing: Option<&str>,
        if_seq_no: Option<SeqNo>,
        if_primary_term: Option<PrimaryTerm>,
        refresh: bool,
    ) -> Result<(String, ShardId, WriteOutcome)> {
        if self.is_single_node() {
            let eng = self.engine.clone();
            let idx = index.to_string();
            let rt = routing.map(|s| s.to_string());
            return tokio::task::spawn_blocking(move || {
                eng.delete_doc(&idx, id, rt.as_deref(), if_seq_no, if_primary_term, refresh)
            })
            .await
            .map_err(|e| RsError::Internal(format!("delete join: {e}")))?;
        }
        let handle = self.engine.get_index(index)?;
        handle.ensure_open()?;
        let sid = shard_for_routing(routing.unwrap_or(&id), handle.shards.len() as u32);
        let req = ShardWriteRpcReq {
            index: handle.name.clone(),
            shard_id: sid,
            is_replica_sync: false,
            refresh,
            ops: vec![RpcWriteOp::Delete {
                id,
                if_seq_no,
                if_primary_term,
            }],
        };
        self.exec_single_shard_write(&handle.name, sid, req).await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn distributed_update_doc(
        &self,
        index: &str,
        id: String,
        doc_patch: Value,
        doc_as_upsert: bool,
        routing: Option<&str>,
        if_seq_no: Option<SeqNo>,
        if_primary_term: Option<PrimaryTerm>,
        refresh: bool,
    ) -> Result<(String, ShardId, WriteOutcome)> {
        if doc_as_upsert && !self.engine.index_exists(index) {
            if self.is_single_node() {
                let _ = self.engine.get_or_create_index(index)?;
            } else {
                self.create_index(index, None, None, None).await?;
            }
        }
        if self.is_single_node() {
            let eng = self.engine.clone();
            let idx = index.to_string();
            let rt = routing.map(|s| s.to_string());
            return tokio::task::spawn_blocking(move || {
                eng.update_doc(
                    &idx,
                    id,
                    doc_patch,
                    doc_as_upsert,
                    rt.as_deref(),
                    if_seq_no,
                    if_primary_term,
                    refresh,
                )
            })
            .await
            .map_err(|e| RsError::Internal(format!("update join: {e}")))?;
        }
        let handle = self.engine.get_index(index)?;
        handle.ensure_open()?;
        let sid = shard_for_routing(routing.unwrap_or(&id), handle.shards.len() as u32);
        let req = ShardWriteRpcReq {
            index: handle.name.clone(),
            shard_id: sid,
            is_replica_sync: false,
            refresh,
            ops: vec![RpcWriteOp::Update {
                id,
                doc_patch,
                doc_as_upsert,
                if_seq_no,
                if_primary_term,
            }],
        };
        self.exec_single_shard_write(&handle.name, sid, req).await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn distributed_script_update_doc(
        &self,
        index: &str,
        id: String,
        script: rs_schema::ScriptSpec,
        upsert: Option<Value>,
        routing: Option<&str>,
        if_seq_no: Option<SeqNo>,
        if_primary_term: Option<PrimaryTerm>,
        refresh: bool,
    ) -> Result<(String, ShardId, WriteOutcome)> {
        if upsert.is_some() && !self.engine.index_exists(index) {
            if self.is_single_node() {
                let _ = self.engine.get_or_create_index(index)?;
            } else {
                self.create_index(index, None, None, None).await?;
            }
        }
        if self.is_single_node() {
            let eng = self.engine.clone();
            let idx = index.to_string();
            let rt = routing.map(|s| s.to_string());
            return tokio::task::spawn_blocking(move || {
                eng.script_update_doc(
                    &idx,
                    id,
                    script,
                    upsert,
                    rt.as_deref(),
                    if_seq_no,
                    if_primary_term,
                    refresh,
                )
            })
            .await
            .map_err(|e| RsError::Internal(format!("script update join: {e}")))?;
        }
        let handle = self.engine.get_index(index)?;
        handle.ensure_open()?;
        let sid = shard_for_routing(routing.unwrap_or(&id), handle.shards.len() as u32);
        let req = ShardWriteRpcReq {
            index: handle.name.clone(),
            shard_id: sid,
            is_replica_sync: false,
            refresh,
            ops: vec![RpcWriteOp::ScriptUpdate {
                id,
                script,
                upsert,
                if_seq_no,
                if_primary_term,
            }],
        };
        self.exec_single_shard_write(&handle.name, sid, req).await
    }

    fn map_rpc_write_error(index_name: &str, id: String, msg: String) -> RsError {
        if msg.contains("version conflict") {
            return RsError::VersionConflict { id, reason: msg };
        }
        if msg.contains("not found in index")
            || msg.contains("document missing")
            || msg.contains("document_missing")
        {
            return RsError::DocumentMissing {
                index: index_name.to_string(),
                id,
            };
        }
        RsError::Internal(msg)
    }

    async fn exec_single_shard_write(
        &self,
        index_name: &str,
        sid: ShardId,
        req: ShardWriteRpcReq,
    ) -> Result<(String, ShardId, WriteOutcome)> {
        let resp = self.route_shard_write(index_name, sid, req).await?;
        let first = resp
            .outcomes
            .into_iter()
            .next()
            .ok_or_else(|| RsError::Internal("empty write rpc response".into()))?;
        if !first.ok {
            let msg = first.error.unwrap_or_else(|| "remote write failed".into());
            return Err(Self::map_rpc_write_error(index_name, first.id, msg));
        }
        Ok((
            index_name.to_string(),
            sid,
            WriteOutcome {
                id: first.id,
                version: first.version,
                seq_no: first.seq_no,
                primary_term: first.primary_term,
                result: match first.result.as_str() {
                    "created" => "created",
                    "deleted" => "deleted",
                    "not_found" => "not_found",
                    "noop" => "noop",
                    _ => "updated",
                },
            },
        ))
    }

    /// Cluster-aware Bulk execution: single-node takes local Rayon fast path; multi-node fans out concurrently by Primary!
    pub async fn distributed_bulk(
        self: &Arc<Self>,
        actions: Vec<BulkAction>,
        refresh: bool,
    ) -> Result<Vec<BulkItemResult>> {
        if self.is_single_node() {
            let eng = self.engine.clone();
            return tokio::task::spawn_blocking(move || eng.bulk(actions, refresh))
                .await
                .map_err(|e| RsError::Internal(format!("bulk join: {e}")))?;
        }

        let total = actions.len();
        // Only auto-create indices for Put or upsert Update/ScriptUpdate actions.
        let mut distinct_autocreate = BTreeSet::new();
        for a in &actions {
            let allows_autocreate = match &a.request {
                ShardWriteRequest::Put { .. } => true,
                ShardWriteRequest::Update { doc_as_upsert, .. } => *doc_as_upsert,
                ShardWriteRequest::ScriptUpdate { upsert, .. } => upsert.is_some(),
                ShardWriteRequest::Delete { .. } => false,
            };
            if allows_autocreate {
                distinct_autocreate.insert(a.index.clone());
            }
        }
        for idx in distinct_autocreate {
            if !self.engine.index_exists(&idx) {
                let _ = self.create_index(&idx, None, None, None).await;
            }
        }

        // Group actions by `(resolved_index, shard_id)` preserving original positions.
        let mut grouped: BTreeMap<(String, ShardId), Vec<(usize, RpcWriteOp)>> = BTreeMap::new();
        let mut early_errors: Vec<(usize, BulkItemResult)> = Vec::new();
        for (pos, act) in actions.into_iter().enumerate() {
            let h = match self.engine.get_index(&act.index).and_then(|h| {
                h.ensure_open()?;
                Ok(h)
            }) {
                Ok(h) => h,
                Err(e) => {
                    early_errors.push((
                        pos,
                        BulkItemResult {
                            index: act.index,
                            shard_id: 0,
                            outcome: Err(e),
                        },
                    ));
                    continue;
                }
            };
            let sid = shard_for_routing(act.routing.as_deref().unwrap_or(&act.id), h.shards.len() as u32);
            let rpc_op = match act.request {
                ShardWriteRequest::Put {
                    id,
                    source,
                    op_type,
                    if_seq_no,
                    if_primary_term,
                } => RpcWriteOp::Put {
                    id,
                    source,
                    create_only: op_type == WriteOpType::Create,
                    if_seq_no,
                    if_primary_term,
                },
                ShardWriteRequest::Delete {
                    id,
                    if_seq_no,
                    if_primary_term,
                } => RpcWriteOp::Delete {
                    id,
                    if_seq_no,
                    if_primary_term,
                },
                ShardWriteRequest::Update {
                    id,
                    doc_patch,
                    doc_as_upsert,
                    if_seq_no,
                    if_primary_term,
                } => RpcWriteOp::Update {
                    id,
                    doc_patch,
                    doc_as_upsert,
                    if_seq_no,
                    if_primary_term,
                },
                ShardWriteRequest::ScriptUpdate {
                    id,
                    script,
                    upsert,
                    if_seq_no,
                    if_primary_term,
                } => RpcWriteOp::ScriptUpdate {
                    id,
                    script,
                    upsert,
                    if_seq_no,
                    if_primary_term,
                },
            };
            grouped
                .entry((h.name.clone(), sid))
                .or_default()
                .push((pos, rpc_op));
        }

        // Fan out all shard RPCs concurrently instead of awaiting serially.
        let mut join_set = tokio::task::JoinSet::new();
        for ((idx, sid), items) in grouped {
            let (positions, ops): (Vec<usize>, Vec<RpcWriteOp>) = items.into_iter().unzip();
            let req = ShardWriteRpcReq {
                index: idx.clone(),
                shard_id: sid,
                is_replica_sync: false,
                refresh,
                ops,
            };
            let coord = self.clone();
            join_set.spawn(async move {
                let res = coord.route_shard_write(&idx, sid, req).await;
                (idx, sid, positions, res)
            });
        }

        let mut flat: Vec<Option<BulkItemResult>> = (0..total).map(|_| None).collect();
        for (pos, err_item) in early_errors {
            flat[pos] = Some(err_item);
        }
        while let Some(joined) = join_set.join_next().await {
            let (idx, sid, positions, res) =
                joined.map_err(|e| RsError::Internal(format!("distributed bulk join: {e}")))?;
            match res {
                Ok(resp) => {
                    let mut out_iter = resp.outcomes.into_iter();
                    for pos in positions {
                        let outcome = match out_iter.next() {
                            Some(out) if out.ok => Ok(WriteOutcome {
                                id: out.id,
                                version: out.version,
                                seq_no: out.seq_no,
                                primary_term: out.primary_term,
                                result: match out.result.as_str() {
                                    "created" => "created",
                                    "deleted" => "deleted",
                                    "not_found" => "not_found",
                                    "noop" => "noop",
                                    _ => "updated",
                                },
                            }),
                            Some(out) => Err(Self::map_rpc_write_error(
                                &idx,
                                out.id,
                                out.error.unwrap_or_else(|| "write failed".into()),
                            )),
                            None => Err(RsError::Internal(
                                "remote shard write returned fewer outcomes than requested".into(),
                            )),
                        };
                        flat[pos] = Some(BulkItemResult {
                            index: idx.clone(),
                            shard_id: sid,
                            outcome,
                        });
                    }
                }
                Err(e) => {
                    let msg = e.to_string();
                    for pos in positions {
                        flat[pos] = Some(BulkItemResult {
                            index: idx.clone(),
                            shard_id: sid,
                            outcome: Err(RsError::Internal(msg.clone())),
                        });
                    }
                }
            }
        }

        Ok(flat
            .into_iter()
            .map(|o| {
                o.unwrap_or_else(|| BulkItemResult {
                    index: String::new(),
                    shard_id: 0,
                    outcome: Err(RsError::Internal("missing bulk item result".into())),
                })
            })
            .collect())
    }

    async fn route_shard_write(
        &self,
        index: &str,
        shard_id: ShardId,
        req: ShardWriteRpcReq,
    ) -> Result<ShardWriteRpcResp> {
        let sm = self.store.state_snapshot();
        let primary_node = sm
            .shard_routing
            .get(index)
            .and_then(|m| m.get(&shard_id))
            .map(|a| a.primary_node)
            .unwrap_or(self.node_id);

        if primary_node == self.node_id {
            return self.handle_local_shard_write_rpc(req).await;
        }
        let target_node = sm.nodes.get(&primary_node).ok_or_else(|| {
            RsError::Internal(format!("primary node {primary_node} missing from cluster state"))
        })?;
        self.send_bincode_rpc(&target_node.transport_addr, "/rpc/shard_write", &req)
            .await
    }

    pub async fn handle_local_shard_write_rpc(
        &self,
        req: ShardWriteRpcReq,
    ) -> Result<ShardWriteRpcResp> {
        // Prevent split-brain writes on stale non-primary nodes when handling primary RPCs.
        if !req.is_replica_sync && !self.is_single_node() {
            let sm = self.store.state_snapshot();
            if let Some(assign) = sm
                .shard_routing
                .get(&req.index)
                .and_then(|m| m.get(&req.shard_id))
            {
                if assign.primary_node != self.node_id {
                    return Err(RsError::VersionConflict {
                        id: String::new(),
                        reason: format!(
                            "node {} is not primary for [{}][{}] (current primary: {})",
                            self.node_id, req.index, req.shard_id, assign.primary_node
                        ),
                    });
                }
            }
        }

        let handle = self.engine.get_index(&req.index)?;
        handle.ensure_open()?;
        let shard = handle
            .shards
            .get(req.shard_id as usize)
            .ok_or_else(|| RsError::IllegalArgument(format!("invalid shard {}", req.shard_id)))?
            .clone();

        let shard_reqs: Vec<ShardWriteRequest> = req
            .ops
            .iter()
            .cloned()
            .map(|op| match op {
                RpcWriteOp::Put {
                    id,
                    source,
                    create_only,
                    if_seq_no,
                    if_primary_term,
                } => ShardWriteRequest::Put {
                    id,
                    source,
                    op_type: if create_only {
                        WriteOpType::Create
                    } else {
                        WriteOpType::Index
                    },
                    if_seq_no,
                    if_primary_term,
                },
                RpcWriteOp::Delete {
                    id,
                    if_seq_no,
                    if_primary_term,
                } => ShardWriteRequest::Delete {
                    id,
                    if_seq_no,
                    if_primary_term,
                },
                RpcWriteOp::Update {
                    id,
                    doc_patch,
                    doc_as_upsert,
                    if_seq_no,
                    if_primary_term,
                } => ShardWriteRequest::Update {
                    id,
                    doc_patch,
                    doc_as_upsert,
                    if_seq_no,
                    if_primary_term,
                },
                RpcWriteOp::ScriptUpdate {
                    id,
                    script,
                    upsert,
                    if_seq_no,
                    if_primary_term,
                } => ShardWriteRequest::ScriptUpdate {
                    id,
                    script,
                    upsert,
                    if_seq_no,
                    if_primary_term,
                },
            })
            .collect();

        let refresh = req.refresh;
        let (outcomes, mapping_changed) = tokio::task::spawn_blocking(move || {
            let res = shard.apply_batch(shard_reqs)?;
            if refresh {
                shard.refresh()?;
            }
            Ok::<_, RsError>(res)
        })
        .await
        .map_err(|e| RsError::Internal(format!("shard write join: {e}")))??;

        if mapping_changed {
            let _ = self.engine.flush_catalog();
        }

        // Primary-Replica replication: forward ONLY operations that succeeded on Primary!
        if !req.is_replica_sync {
            let sm = self.store.state_snapshot();
            if let Some(assign) = sm
                .shard_routing
                .get(&req.index)
                .and_then(|m| m.get(&req.shard_id))
            {
                let succeeded_ops: Vec<RpcWriteOp> = req
                    .ops
                    .iter()
                    .zip(outcomes.iter())
                    .filter_map(|(op, out)| if out.is_ok() { Some(op.clone()) } else { None })
                    .collect();
                if !succeeded_ops.is_empty() {
                    let replica_req = ShardWriteRpcReq {
                        index: req.index.clone(),
                        shard_id: req.shard_id,
                        is_replica_sync: true,
                        refresh: req.refresh,
                        ops: succeeded_ops,
                    };
                    for &rep_nid in &assign.replica_nodes {
                        if rep_nid == self.node_id {
                            continue;
                        }
                        if let Some(node_desc) = sm.nodes.get(&rep_nid) {
                            if let Err(e) = self
                                .send_bincode_rpc::<_, ShardWriteRpcResp>(
                                    &node_desc.transport_addr,
                                    "/rpc/shard_write",
                                    &replica_req,
                                )
                                .await
                            {
                                tracing::warn!(
                                    replica_node = rep_nid,
                                    index = %req.index,
                                    shard = req.shard_id,
                                    error = %e,
                                    "replica sync warning"
                                );
                            }
                        }
                    }
                }
            }
        }

        let rpc_outcomes = outcomes
            .into_iter()
            .map(|r| match r {
                Ok(o) => ShardWriteRpcOutcome {
                    ok: true,
                    id: o.id,
                    version: o.version,
                    seq_no: o.seq_no,
                    primary_term: o.primary_term,
                    result: o.result.to_string(),
                    error: None,
                },
                Err(e) => ShardWriteRpcOutcome {
                    ok: false,
                    id: String::new(),
                    version: 0,
                    seq_no: 0,
                    primary_term: 0,
                    result: "error".into(),
                    error: Some(e.to_string()),
                },
            })
            .collect();

        Ok(ShardWriteRpcResp {
            outcomes: rpc_outcomes,
        })
    }

    pub async fn distributed_get_doc(
        &self,
        index: &str,
        id: &str,
        routing: Option<&str>,
    ) -> Result<(String, Option<RetrievedDoc>)> {
        if self.is_single_node() {
            return self.engine.get_doc(index, id, routing);
        }
        let h = self.engine.get_index(index)?;
        let sid = shard_for_routing(routing.unwrap_or(id), h.shards.len() as u32);
        let sm = self.store.state_snapshot();
        let owner = sm
            .shard_routing
            .get(&h.name)
            .and_then(|m| m.get(&sid))
            .map(|a| self.pick_live_shard_owner(a))
            .unwrap_or(self.node_id);

        if owner == self.node_id {
            return self.engine.get_doc(&h.name, id, routing);
        }
        let target = sm.nodes.get(&owner).ok_or_else(|| {
            RsError::Internal(format!("owner node {owner} not found"))
        })?;
        let resp: ShardGetRpcResp = self
            .send_bincode_rpc(
                &target.transport_addr,
                "/rpc/shard_get",
                &ShardGetRpcReq {
                    index: h.name.clone(),
                    shard_id: sid,
                    id: id.to_string(),
                },
            )
            .await?;
        if resp.found {
            Ok((
                h.name.clone(),
                Some(RetrievedDoc {
                    id: id.to_string(),
                    meta: rs_storage::DocMeta {
                        seq_no: resp.seq_no,
                        primary_term: resp.primary_term,
                        version: resp.version,
                    },
                    source: resp.source,
                }),
            ))
        } else {
            Ok((h.name.clone(), None))
        }
    }

    pub fn handle_local_shard_get_rpc(&self, req: ShardGetRpcReq) -> Result<ShardGetRpcResp> {
        let h = self.engine.get_index(&req.index)?;
        let shard = h
            .shards
            .get(req.shard_id as usize)
            .ok_or_else(|| RsError::IllegalArgument("invalid shard".into()))?;
        match shard.get_doc(&req.id)? {
            Some(d) => Ok(ShardGetRpcResp {
                found: true,
                version: d.meta.version,
                seq_no: d.meta.seq_no,
                primary_term: d.meta.primary_term,
                source: d.source,
            }),
            None => Ok(ShardGetRpcResp {
                found: false,
                version: 0,
                seq_no: 0,
                primary_term: 0,
                source: Vec::new(),
            }),
        }
    }

    /// Cluster-wide Scatter-Gather Search & Two-Phase Distributed Aggregation Merging!
    pub async fn distributed_search(
        &self,
        pattern: &str,
        req: SearchRequest,
    ) -> Result<SearchResponse> {
        let start = Instant::now();
        let indices = self.engine.resolve_indices(pattern)?;

        if self.is_single_node() {
            let breaker = self.breaker.clone();
            return tokio::task::spawn_blocking(move || {
                execute_search_with_breaker(&indices, &req, Some(&breaker))
            })
            .await
            .map_err(|e| RsError::Internal(format!("search join: {e}")))?;
        }

        // Partition target shards across cluster nodes (Adaptive Replica Selection: prefer local copy!).
        let sm = self.store.state_snapshot();
        let mut per_node_targets: BTreeMap<NodeId, BTreeMap<String, Vec<ShardId>>> = BTreeMap::new();
        for idx in &indices {
            let routing_map = sm.shard_routing.get(&idx.name);
            for sid in 0..idx.shards.len() as u32 {
                let target_node = routing_map
                    .and_then(|m| m.get(&sid))
                    .map(|a| self.pick_live_shard_owner(a))
                    .unwrap_or(self.node_id);
                per_node_targets
                    .entry(target_node)
                    .or_default()
                    .entry(idx.name.clone())
                    .or_default()
                    .push(sid);
            }
        }

        // Scatter concurrently to local + remote nodes.
        let mut handles = Vec::with_capacity(per_node_targets.len());
        for (nid, idx_map) in per_node_targets {
            let targets: Vec<(String, Vec<ShardId>)> = idx_map.into_iter().collect();
            let sub_req = SearchPartialRpcReq {
                targets,
                request: req.clone(),
            };
            if nid == self.node_id {
                let eng = self.engine.clone();
                let brk = self.breaker.clone();
                handles.push(tokio::spawn(async move {
                    run_local_partial_search(eng, brk, sub_req).await
                }));
            } else if let Some(desc) = sm.nodes.get(&nid).cloned() {
                let client = self.rpc_client.clone();
                let scheme = self.transport_scheme();
                handles.push(tokio::spawn(async move {
                    send_bincode_rpc_static::<_, DistributedPartialResult>(
                        &client,
                        scheme,
                        &desc.transport_addr,
                        "/rpc/search_partial",
                        &sub_req,
                    )
                    .await
                }));
            }
        }

        let mut partials = Vec::with_capacity(handles.len());
        for h in handles {
            let partial = h
                .await
                .map_err(|e| RsError::Internal(format!("scatter join: {e}")))??;
            partials.push(partial);
        }

        Ok(finalize_partial_results(
            partials,
            &req,
            start.elapsed().as_millis() as u64,
        ))
    }

    pub async fn handle_local_search_partial_rpc(
        &self,
        req: SearchPartialRpcReq,
    ) -> Result<DistributedPartialResult> {
        run_local_partial_search(self.engine.clone(), self.breaker.clone(), req).await
    }

    pub async fn distributed_count(&self, pattern: &str, query: QueryNode, now_ms: i64) -> Result<(u64, usize)> {
        let indices = self.engine.resolve_indices(pattern)?;
        if self.is_single_node() {
            return tokio::task::spawn_blocking(move || execute_count(&indices, &query, now_ms))
                .await
                .map_err(|e| RsError::Internal(format!("count join: {e}")))?;
        }
        let total_shards: usize = indices.iter().map(|i| i.shards.len()).sum();
        let sm = self.store.state_snapshot();
        let mut per_node: BTreeMap<NodeId, BTreeMap<String, Vec<ShardId>>> = BTreeMap::new();
        for idx in &indices {
            let rmap = sm.shard_routing.get(&idx.name);
            for sid in 0..idx.shards.len() as u32 {
                let target = rmap
                    .and_then(|m| m.get(&sid))
                    .map(|a| self.pick_live_shard_owner(a))
                    .unwrap_or(self.node_id);
                per_node
                    .entry(target)
                    .or_default()
                    .entry(idx.name.clone())
                    .or_default()
                    .push(sid);
            }
        }
        let mut sum = 0u64;
        for (nid, imap) in per_node {
            let req = CountRpcReq {
                targets: imap.into_iter().collect(),
                query: query.clone(),
                now_ms,
            };
            if nid == self.node_id {
                sum += self.handle_local_count_rpc(req);
            } else if let Some(desc) = sm.nodes.get(&nid) {
                let c: u64 = self
                    .send_bincode_rpc(&desc.transport_addr, "/rpc/count", &req)
                    .await?;
                sum += c;
            }
        }
        Ok((sum, total_shards))
    }

    pub fn handle_local_count_rpc(&self, req: CountRpcReq) -> u64 {
        let mut sub_handles = Vec::new();
        for (idx_name, sids) in req.targets {
            if let Ok(full_h) = self.engine.get_index(&idx_name) {
                let selected: Vec<_> = sids
                    .into_iter()
                    .filter_map(|sid| full_h.shards.get(sid as usize).cloned())
                    .collect();
                if !selected.is_empty() {
                    sub_handles.push(Arc::new(rs_storage::IndexHandle {
                        name: full_h.name.clone(),
                        uuid: full_h.uuid.clone(),
                        created_at_ms: full_h.created_at_ms,
                        settings: parking_lot::RwLock::new(full_h.settings.read().clone()),
                        mapping: full_h.mapping.clone(),
                        analysis: full_h.analysis.clone(),
                        aliases: parking_lot::RwLock::new(full_h.aliases.read().clone()),
                        shards: selected,
                    }));
                }
            }
        }
        execute_count(&sub_handles, &req.query, req.now_ms)
            .map(|(c, _)| c)
            .unwrap_or(0)
    }

    pub async fn distributed_refresh(&self, pattern: Option<&str>) -> Result<usize> {
        let mut total = self.engine.refresh_indices(pattern)?;
        if !self.is_single_node() {
            let req = MaintenanceRpcReq {
                pattern: pattern.map(|s| s.to_string()),
                max_segments: 1,
            };
            for node in self.cluster_nodes() {
                if node.node_id != self.node_id {
                    if let Ok(n) = self
                        .send_bincode_rpc::<_, usize>(&node.transport_addr, "/rpc/refresh", &req)
                        .await
                    {
                        total += n;
                    }
                }
            }
        }
        Ok(total)
    }

    pub async fn distributed_forcemerge(
        &self,
        pattern: Option<&str>,
        max_segments: usize,
    ) -> Result<usize> {
        let _ = self.engine.refresh_indices(pattern);
        let mut total = self.engine.force_merge_indices(pattern, max_segments)?;
        if !self.is_single_node() {
            let req = MaintenanceRpcReq {
                pattern: pattern.map(|s| s.to_string()),
                max_segments,
            };
            for node in self.cluster_nodes() {
                if node.node_id != self.node_id {
                    if let Ok(n) = self
                        .send_bincode_rpc::<_, usize>(&node.transport_addr, "/rpc/forcemerge", &req)
                        .await
                    {
                        total += n;
                    }
                }
            }
        }
        Ok(total)
    }

    async fn send_bincode_rpc<Req: serde::Serialize, Resp: for<'de> serde::Deserialize<'de>>(
        &self,
        addr: &str,
        path: &str,
        req: &Req,
    ) -> Result<Resp> {
        send_bincode_rpc_static(&self.rpc_client, self.transport_scheme(), addr, path, req).await
    }

    pub fn handle_local_shard_export_since(
        &self,
        req: ShardExportSinceReq,
    ) -> Result<ShardExportSinceResp> {
        let h = self.engine.get_index(&req.index)?;
        let shard = h
            .shards
            .get(req.shard_id as usize)
            .ok_or_else(|| RsError::IllegalArgument("invalid shard".into()))?;
        let raw_ops = shard.export_ops_since(req.from_seq_no)?;
        let ops = raw_ops
            .into_iter()
            .map(|(id, meta, src)| (meta.seq_no, id, Some(src)))
            .collect();
        Ok(ShardExportSinceResp {
            primary_term: shard.current_primary_term(),
            max_seq_no: shard.max_seq_no(),
            ops,
        })
    }

    pub fn handle_local_shard_sync_all(&self, req: ShardSyncAllReq) -> Result<ShardSyncAllResp> {
        let h = self.engine.get_index(&req.index)?;
        let shard = h
            .shards
            .get(req.shard_id as usize)
            .ok_or_else(|| RsError::IllegalArgument("invalid shard".into()))?;
        let docs = shard.export_all_live_docs()?;
        Ok(ShardSyncAllResp {
            primary_term: shard.current_primary_term(),
            max_seq_no: shard.max_seq_no(),
            docs,
        })
    }

    /// SeqNo-based Peer Recovery: catches up a local replica shard from its Primary node using WAL deltas!
    pub async fn recover_replica_from_primary(
        &self,
        index: &str,
        shard_id: ShardId,
        primary_node_id: NodeId,
    ) -> Result<usize> {
        if primary_node_id == self.node_id {
            return Ok(0);
        }
        let sm = self.store.state_snapshot();
        let primary_desc = sm.nodes.get(&primary_node_id).ok_or_else(|| {
            RsError::Internal(format!("primary node {primary_node_id} not in cluster state"))
        })?;
        let handle = self.engine.get_index(index)?;
        let local_shard = handle
            .shards
            .get(shard_id as usize)
            .ok_or_else(|| RsError::IllegalArgument("invalid shard".into()))?
            .clone();
        let from_seq = local_shard.max_seq_no();

        let resp: ShardExportSinceResp = self
            .send_bincode_rpc(
                &primary_desc.transport_addr,
                "/rpc/shard_export_since",
                &ShardExportSinceReq {
                    index: index.to_string(),
                    shard_id,
                    from_seq_no: from_seq,
                },
            )
            .await?;

        local_shard.set_primary_term(resp.primary_term);
        if resp.ops.is_empty() {
            return Ok(0);
        }
        let applied_cnt = resp.ops.len();
        let batch: Vec<ShardWriteRequest> = resp
            .ops
            .into_iter()
            .map(|(_seq, id, src_opt)| match src_opt {
                Some(source) => ShardWriteRequest::Put {
                    id,
                    source,
                    op_type: WriteOpType::Index,
                    if_seq_no: None,
                    if_primary_term: None,
                },
                None => ShardWriteRequest::Delete {
                    id,
                    if_seq_no: None,
                    if_primary_term: None,
                },
            })
            .collect();
        tokio::task::spawn_blocking(move || {
            let _ = local_shard.apply_batch(batch)?;
            local_shard.refresh()?;
            Ok::<_, RsError>(())
        })
        .await
        .map_err(|e| RsError::Internal(format!("recovery join: {e}")))??;
        Ok(applied_cnt)
    }

    /// Probes peers via `/rpc/ping`, automatically promotes healthy Replicas to Primary on node failure
    /// (bumping `primary_term` through Raft), and triggers SeqNo Peer Recovery when nodes come back online.
    pub async fn check_and_failover_once(&self) -> Result<usize> {
        let sm = self.store.state_snapshot();
        let mut newly_dead = Vec::new();
        let mut recovered_nodes = Vec::new();

        for (nid, desc) in &sm.nodes {
            if *nid == self.node_id {
                continue;
            }
            let url = format!("{}://{}/rpc/ping", self.transport_scheme(), desc.transport_addr);
            let alive = self
                .rpc_client
                .get(&url)
                .timeout(Duration::from_millis(900))
                .send()
                .await
                .map(|r| r.status().is_success())
                .unwrap_or(false);
            const FAIL_THRESHOLD: u32 = 3;
            let mut fail_counts = self.peer_fail_counts.write();
            let mut dead_set = self.unreachable_nodes.write();
            if alive {
                fail_counts.remove(nid);
                if dead_set.remove(nid) {
                    recovered_nodes.push(*nid);
                }
            } else {
                let cnt = fail_counts.entry(*nid).or_insert(0);
                *cnt = cnt.saturating_add(1);
                if *cnt >= FAIL_THRESHOLD && dead_set.insert(*nid) {
                    newly_dead.push(*nid);
                }
            }
        }

        let mut promotions = 0usize;
        // Only the Raft Leader proposes primary promotion to avoid split-brain updates.
        if self.current_leader_id() == Some(self.node_id) {
            let dead_snapshot = self.unreachable_nodes.read().clone();
            if !dead_snapshot.is_empty() {
                for (index, shards) in &sm.shard_routing {
                    for (&sid, assign) in shards {
                        if dead_snapshot.contains(&assign.primary_node) {
                            // ONLY promote an assigned healthy replica; NEVER promote an empty
                            // non-replica node (which would wipe 0-replica indices!).
                            let promoted = assign
                                .replica_nodes
                                .iter()
                                .copied()
                                .find(|r| !dead_snapshot.contains(r));
                            if promoted.is_none() {
                                tracing::warn!(
                                    index = %index,
                                    shard = sid,
                                    primary = assign.primary_node,
                                    "primary unreachable and no live replica available; skipping unsafe empty-node promotion"
                                );
                            }
                            if let Some(new_primary) = promoted {
                                let mut new_replicas: Vec<NodeId> = assign
                                    .replica_nodes
                                    .iter()
                                    .copied()
                                    .filter(|r| *r != new_primary)
                                    .collect();
                                if !new_replicas.contains(&assign.primary_node) {
                                    new_replicas.push(assign.primary_node);
                                }
                                let next_term = sm
                                    .shard_primary_terms
                                    .get(index)
                                    .and_then(|m| m.get(&sid))
                                    .copied()
                                    .unwrap_or(1)
                                    + 1;
                                if let Ok(resp) = self
                                    .propose_command(ClusterCommand::UpdateShardRouting {
                                        index: index.clone(),
                                        shard_id: sid,
                                        assignment: ShardAssignment {
                                            primary_node: new_primary,
                                            replica_nodes: new_replicas,
                                        },
                                        primary_term: next_term,
                                    })
                                    .await
                                {
                                    if resp.ok {
                                        promotions += 1;
                                        tracing::warn!(
                                            index = %index,
                                            shard = sid,
                                            old_primary = assign.primary_node,
                                            new_primary,
                                            primary_term = next_term,
                                            "automatic primary promotion completed"
                                        );
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        // If this node holds replicas whose primary is another node that just recovered, catch up!
        if !recovered_nodes.is_empty() {
            for (index, shards) in &sm.shard_routing {
                for (&sid, assign) in shards {
                    if assign.replica_nodes.contains(&self.node_id)
                        && recovered_nodes.contains(&assign.primary_node)
                    {
                        let _ = self
                            .recover_replica_from_primary(index, sid, assign.primary_node)
                            .await;
                    }
                }
            }
        }
        Ok(promotions)
    }

    /// Executes ES `/_cluster/reroute` commands (`move`, `allocate_replica`, `cancel`), copying shard data to destination.
    pub async fn reroute(&self, commands: &[Value]) -> Result<Value> {
        let mut sm = self.store.state_snapshot();
        let mut moved = 0usize;
        for cmd_val in commands {
            let Some(obj) = cmd_val.as_object() else {
                continue;
            };
            if let Some(mv) = obj.get("move").and_then(|v| v.as_object()) {
                let index = mv
                    .get("index")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| RsError::IllegalArgument("move missing index".into()))?;
                let shard_id = mv
                    .get("shard")
                    .and_then(|v| v.as_u64())
                    .ok_or_else(|| RsError::IllegalArgument("move missing shard".into()))?
                    as ShardId;
                let from_node_ref = mv
                    .get("from_node")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| RsError::IllegalArgument("move missing from_node".into()))?;
                let to_node_ref = mv
                    .get("to_node")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| RsError::IllegalArgument("move missing to_node".into()))?;

                let from_nid = resolve_node_id(&sm, from_node_ref)?;
                let to_nid = resolve_node_id(&sm, to_node_ref)?;

                // Copy live docs from source node to destination node before switching routing!
                self.migrate_shard_data(index, shard_id, from_nid, to_nid)
                    .await?;

                let mut assign = sm
                    .shard_routing
                    .get(index)
                    .and_then(|m| m.get(&shard_id))
                    .cloned()
                    .unwrap_or(ShardAssignment {
                        primary_node: from_nid,
                        replica_nodes: Vec::new(),
                    });
                if assign.primary_node == from_nid {
                    assign.primary_node = to_nid;
                    assign.replica_nodes.retain(|r| *r != to_nid);
                } else {
                    assign.replica_nodes.retain(|r| *r != from_nid);
                    if !assign.replica_nodes.contains(&to_nid) && assign.primary_node != to_nid {
                        assign.replica_nodes.push(to_nid);
                    }
                }
                let next_term = sm
                    .shard_primary_terms
                    .get(index)
                    .and_then(|m| m.get(&shard_id))
                    .copied()
                    .unwrap_or(1)
                    + 1;
                self.propose_command(ClusterCommand::UpdateShardRouting {
                    index: index.to_string(),
                    shard_id,
                    assignment: assign,
                    primary_term: next_term,
                })
                .await?;
                sm = self.store.state_snapshot();
                moved += 1;
            } else if let Some(alloc) = obj.get("allocate_replica").and_then(|v| v.as_object()) {
                let index = alloc
                    .get("index")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| RsError::IllegalArgument("allocate_replica missing index".into()))?;
                let shard_id = alloc
                    .get("shard")
                    .and_then(|v| v.as_u64())
                    .ok_or_else(|| RsError::IllegalArgument("allocate_replica missing shard".into()))?
                    as ShardId;
                let node_ref = alloc
                    .get("node")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| RsError::IllegalArgument("allocate_replica missing node".into()))?;
                let target_nid = resolve_node_id(&sm, node_ref)?;
                let mut assign = sm
                    .shard_routing
                    .get(index)
                    .and_then(|m| m.get(&shard_id))
                    .cloned()
                    .ok_or_else(|| RsError::IndexNotFound(index.to_string()))?;
                self.migrate_shard_data(index, shard_id, assign.primary_node, target_nid)
                    .await?;
                if !assign.replica_nodes.contains(&target_nid) && assign.primary_node != target_nid {
                    assign.replica_nodes.push(target_nid);
                }
                let term = sm
                    .shard_primary_terms
                    .get(index)
                    .and_then(|m| m.get(&shard_id))
                    .copied()
                    .unwrap_or(1);
                self.propose_command(ClusterCommand::UpdateShardRouting {
                    index: index.to_string(),
                    shard_id,
                    assignment: assign,
                    primary_term: term,
                })
                .await?;
                sm = self.store.state_snapshot();
                moved += 1;
            }
        }
        Ok(json!({
            "acknowledged": true,
            "moved_shards": moved,
            "state": {
                "cluster_name": self.engine.config.cluster_name,
                "nodes": sm.nodes.len(),
                "routing_table": sm.shard_routing
            }
        }))
    }

    async fn migrate_shard_data(
        &self,
        index: &str,
        shard_id: ShardId,
        from_nid: NodeId,
        to_nid: NodeId,
    ) -> Result<()> {
        if from_nid == to_nid {
            return Ok(());
        }
        let sm = self.store.state_snapshot();
        let sync_resp = if from_nid == self.node_id {
            self.handle_local_shard_sync_all(ShardSyncAllReq {
                index: index.to_string(),
                shard_id,
            })?
        } else {
            let from_desc = sm.nodes.get(&from_nid).ok_or_else(|| {
                RsError::Internal(format!("source node {from_nid} not found"))
            })?;
            self.send_bincode_rpc(
                &from_desc.transport_addr,
                "/rpc/shard_sync_all",
                &ShardSyncAllReq {
                    index: index.to_string(),
                    shard_id,
                },
            )
            .await?
        };
        if sync_resp.docs.is_empty() {
            return Ok(());
        }
        let ops: Vec<RpcWriteOp> = sync_resp
            .docs
            .into_iter()
            .map(|(id, source)| RpcWriteOp::Put {
                id,
                source,
                create_only: false,
                if_seq_no: None,
                if_primary_term: None,
            })
            .collect();
        let write_req = ShardWriteRpcReq {
            index: index.to_string(),
            shard_id,
            is_replica_sync: true,
            refresh: true,
            ops,
        };
        if to_nid == self.node_id {
            self.handle_local_shard_write_rpc(write_req).await?;
        } else {
            let to_desc = sm.nodes.get(&to_nid).ok_or_else(|| {
                RsError::Internal(format!("target node {to_nid} not found"))
            })?;
            let _: ShardWriteRpcResp = self
                .send_bincode_rpc(&to_desc.transport_addr, "/rpc/shard_write", &write_req)
                .await?;
        }
        Ok(())
    }

    /// Rebalances primary shard ownership evenly across all currently live cluster nodes.
    pub async fn rebalance_shards(&self) -> Result<usize> {
        let sm = self.store.state_snapshot();
        let dead = self.unreachable_nodes.read().clone();
        let live_nodes: Vec<NodeId> = sm
            .nodes
            .keys()
            .copied()
            .filter(|n| !dead.contains(n))
            .collect();
        if live_nodes.len() <= 1 {
            return Ok(0);
        }
        let mut counts: BTreeMap<NodeId, usize> = live_nodes.iter().map(|&n| (n, 0)).collect();
        let mut all_shards: Vec<(String, ShardId, ShardAssignment)> = Vec::new();
        for (idx, smap) in &sm.shard_routing {
            for (&sid, assign) in smap {
                if let Some(c) = counts.get_mut(&assign.primary_node) {
                    *c += 1;
                }
                all_shards.push((idx.clone(), sid, assign.clone()));
            }
        }
        let target_max = all_shards.len().div_ceil(live_nodes.len());
        let mut moves = Vec::new();
        for (idx, sid, assign) in all_shards {
            let cur_load = counts.get(&assign.primary_node).copied().unwrap_or(0);
            if cur_load > target_max {
                if let Some((&under_nid, &under_load)) =
                    counts.iter().min_by_key(|(_, c)| **c)
                {
                    if under_load + 1 < cur_load && under_nid != assign.primary_node {
                        *counts.get_mut(&assign.primary_node).unwrap() -= 1;
                        *counts.get_mut(&under_nid).unwrap() += 1;
                        moves.push(json!({
                            "move": {
                                "index": idx,
                                "shard": sid,
                                "from_node": sm.nodes.get(&assign.primary_node).map(|d| d.node_name.as_str()).unwrap_or(""),
                                "to_node": sm.nodes.get(&under_nid).map(|d| d.node_name.as_str()).unwrap_or("")
                            }
                        }));
                    }
                }
            }
        }
        if moves.is_empty() {
            return Ok(0);
        }
        self.reroute(&moves).await?;
        Ok(moves.len())
    }

    pub fn allocation_explain(&self, index: &str, shard_id: ShardId, primary: bool) -> Result<Value> {
        let sm = self.store.state_snapshot();
        let h = self.engine.get_index(index)?;
        if (shard_id as usize) >= h.shards.len() {
            return Err(RsError::IllegalArgument(format!(
                "shard [{shard_id}] does not exist on index [{index}]"
            )));
        }
        let assign = sm
            .shard_routing
            .get(&h.name)
            .and_then(|m| m.get(&shard_id))
            .cloned()
            .unwrap_or(ShardAssignment {
                primary_node: self.node_id,
                replica_nodes: Vec::new(),
            });
        let node_id = if primary {
            Some(assign.primary_node)
        } else {
            assign.replica_nodes.first().copied()
        };
        let node_desc = node_id.and_then(|id| sm.nodes.get(&id)).unwrap_or(&self.self_desc);
        let assigned = node_id.is_some();
        Ok(json!({
            "index": h.name,
            "shard": shard_id,
            "primary": primary,
            "current_state": if assigned { "started" } else { "unassigned" },
            "current_node": if assigned {
                json!({
                    "id": format!("node-{}", node_desc.node_id),
                    "name": node_desc.node_name,
                    "transport_address": node_desc.transport_addr
                })
            } else {
                Value::Null
            },
            "can_remain_on_current_node": if assigned { "yes" } else { "no" },
            "can_rebalance_cluster": "yes",
            "explanation": if assigned {
                format!("shard is allocated and started on node [{}]", node_desc.node_name)
            } else {
                "no additional data node available for replica allocation".to_string()
            }
        }))
    }

    pub async fn update_cluster_settings(
        &self,
        persistent: BTreeMap<String, Value>,
        transient: BTreeMap<String, Value>,
    ) -> Result<Value> {
        let resp = self
            .propose_command(ClusterCommand::UpdateClusterSettings {
                persistent: persistent.clone(),
                transient: transient.clone(),
            })
            .await?;
        if !resp.ok {
            return Err(RsError::Internal(
                resp.message
                    .unwrap_or_else(|| "cluster settings update failed".into()),
            ));
        }
        Ok(json!({
            "acknowledged": true,
            "persistent": persistent,
            "transient": transient
        }))
    }

    pub fn get_cluster_settings(&self, include_defaults: bool) -> Value {
        let sm = self.store.state_snapshot();
        let mut root = json!({
            "persistent": sm.persistent_settings,
            "transient": sm.transient_settings
        });
        if include_defaults {
            root["defaults"] = json!({
                "cluster": {
                    "name": self.engine.config.cluster_name,
                    "routing.allocation.enable": "all",
                    "max_shards_per_node": 1000
                },
                "indices": {
                    "breaker.total.limit": format!("{}b", self.engine.config.max_query_memory_bytes)
                }
            });
        }
        root
    }

    pub fn recovery_status(&self, pattern: Option<&str>) -> Value {
        let handles = self
            .engine
            .resolve_indices(pattern.unwrap_or("_all"))
            .unwrap_or_default();
        let sm = self.store.state_snapshot();
        let mut out = serde_json::Map::new();
        for h in handles {
            let mut shards_arr = Vec::new();
            for shard in &h.shards {
                let st = shard.stats();
                let assign = sm
                    .shard_routing
                    .get(&h.name)
                    .and_then(|m| m.get(&shard.shard_id));
                let is_primary = assign
                    .map(|a| a.primary_node == self.node_id)
                    .unwrap_or(true);
                shards_arr.push(json!({
                    "id": shard.shard_id,
                    "type": if is_primary { "EXISTING_STORE" } else { "PEER" },
                    "stage": "DONE",
                    "primary": is_primary,
                    "start_time_in_millis": h.created_at_ms,
                    "total_time_in_millis": 1,
                    "source": { "name": self.self_desc.node_name },
                    "target": { "name": self.self_desc.node_name },
                    "index": {
                        "size": {
                            "total_in_bytes": st.disk_size_bytes,
                            "reused_in_bytes": st.disk_size_bytes,
                            "recovered_in_bytes": st.disk_size_bytes,
                            "percent": "100.0%"
                        },
                        "files": {
                            "total": st.segment_count,
                            "reused": st.segment_count,
                            "recovered": st.segment_count,
                            "percent": "100.0%"
                        }
                    },
                    "translog": {
                        "recovered": shard.max_seq_no(),
                        "total": shard.max_seq_no(),
                        "percent": "100.0%"
                    }
                }));
            }
            out.insert(h.name.clone(), json!({ "shards": shards_arr }));
        }
        Value::Object(out)
    }
}

fn resolve_node_id(sm: &crate::raft::ClusterStateMachineData, name_or_id: &str) -> Result<NodeId> {
    if let Ok(nid) = name_or_id.parse::<NodeId>() {
        if sm.nodes.contains_key(&nid) {
            return Ok(nid);
        }
    }
    for (nid, desc) in &sm.nodes {
        if desc.node_name == name_or_id || format!("node-{nid}") == name_or_id {
            return Ok(*nid);
        }
    }
    Err(RsError::IllegalArgument(format!(
        "unknown cluster node [{name_or_id}]"
    )))
}

pub(crate) fn compute_transport_token(cfg: &NodeConfig) -> String {
    use hmac::{Hmac, Mac};
    use sha2::Sha256;
    type HmacSha256 = Hmac<Sha256>;
    let secret = cfg
        .bootstrap_password
        .as_deref()
        .unwrap_or("rustsearch");
    let mut mac = HmacSha256::new_from_slice(secret.as_bytes()).expect("hmac key");
    mac.update(b"rs-transport-v1:");
    mac.update(cfg.cluster_name.as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

fn build_transport_server_tls(
    cert_path: &std::path::Path,
    key_path: &std::path::Path,
    ca_path: Option<&std::path::Path>,
) -> Result<axum_server::tls_rustls::RustlsConfig> {
    use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};

    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(cert_path)
        .map_err(|e| RsError::Internal(format!("read transport cert pem failed: {e}")))?
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|e| RsError::Internal(format!("parse transport cert pem failed: {e}")))?;
    if certs.is_empty() {
        return Err(RsError::IllegalArgument(
            "transport TLS cert file contains no certificates".into(),
        ));
    }
    let key = PrivateKeyDer::from_pem_file(key_path)
        .map_err(|e| RsError::Internal(format!("parse transport private key failed: {e}")))?;

    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let mut server_cfg = if let Some(ca_p) = ca_path {
        let mut roots = rustls::RootCertStore::empty();
        let ca_certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(ca_p)
            .map_err(|e| RsError::Internal(format!("read transport CA pem failed: {e}")))?
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|e| RsError::Internal(format!("parse transport CA pem failed: {e}")))?;
        if ca_certs.is_empty() {
            return Err(RsError::IllegalArgument(
                "transport mTLS CA file contains no certificates".into(),
            ));
        }
        for c in ca_certs {
            roots
                .add(c)
                .map_err(|e| RsError::Internal(format!("add transport CA cert failed: {e}")))?;
        }
        let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
            Arc::new(roots),
            provider.clone(),
        )
        .build()
        .map_err(|e| RsError::Internal(format!("build mTLS client verifier failed: {e}")))?;
        rustls::ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| RsError::Internal(format!("transport mTLS protocol versions failed: {e}")))?
            .with_client_cert_verifier(verifier)
            .with_single_cert(certs, key)
            .map_err(|e| RsError::Internal(format!("build transport mTLS ServerConfig failed: {e}")))?
    } else {
        rustls::ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| RsError::Internal(format!("transport TLS protocol versions failed: {e}")))?
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .map_err(|e| RsError::Internal(format!("build transport TLS ServerConfig failed: {e}")))?
    };
    server_cfg.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(axum_server::tls_rustls::RustlsConfig::from_config(Arc::new(
        server_cfg,
    )))
}

fn build_transport_client(cfg: &NodeConfig) -> Result<(reqwest::Client, bool)> {
    build_transport_client_with_timeout(cfg, Duration::from_secs(30))
}

fn build_transport_client_with_timeout(
    cfg: &NodeConfig,
    timeout: Duration,
) -> Result<(reqwest::Client, bool)> {
    if cfg.transport_tls_cert_path.is_some() != cfg.transport_tls_key_path.is_some() {
        return Err(RsError::IllegalArgument(
            "incomplete transport TLS config: both transport_tls_cert_path and transport_tls_key_path must be set".into(),
        ));
    }
    if cfg.transport_tls_ca_path.is_some() && cfg.transport_tls_cert_path.is_none() {
        return Err(RsError::IllegalArgument(
            "incomplete transport mTLS config: transport_tls_ca_path requires transport cert and key".into(),
        ));
    }
    let use_tls = cfg.transport_tls_cert_path.is_some() && cfg.transport_tls_key_path.is_some();
    let mut default_headers = reqwest::header::HeaderMap::new();
    if let Ok(v) = reqwest::header::HeaderValue::from_str(&cfg.cluster_name) {
        default_headers.insert("X-RustSearch-Cluster", v);
    }
    let token = compute_transport_token(cfg);
    if let Ok(v) = reqwest::header::HeaderValue::from_str(&token) {
        default_headers.insert("X-RustSearch-Transport-Token", v);
    }
    let mut builder = reqwest::Client::builder()
        .timeout(timeout)
        .default_headers(default_headers);
    if use_tls {
        if let Some(ca_path) = &cfg.transport_tls_ca_path {
            let ca_pem = std::fs::read(ca_path)?;
            let cert = reqwest::Certificate::from_pem(&ca_pem)
                .map_err(|e| RsError::Internal(format!("invalid transport CA pem: {e}")))?;
            builder = builder.add_root_certificate(cert);
        } else if let Some(cert_path) = &cfg.transport_tls_cert_path {
            // Trust self-signed transport cert when no separate CA is provided
            let pem = std::fs::read(cert_path)?;
            let cert = reqwest::Certificate::from_pem(&pem)
                .map_err(|e| RsError::Internal(format!("invalid transport cert pem: {e}")))?;
            builder = builder.add_root_certificate(cert);
        }
        if let (Some(cert_p), Some(key_p)) = (&cfg.transport_tls_cert_path, &cfg.transport_tls_key_path)
        {
            let mut combined = std::fs::read(cert_p)?;
            combined.push(b'\n');
            combined.extend_from_slice(&std::fs::read(key_p)?);
            let id = reqwest::Identity::from_pem(&combined)
                .map_err(|e| RsError::Internal(format!("invalid transport client identity pem: {e}")))?;
            builder = builder.identity(id);
        }
    }
    let client = builder
        .build()
        .map_err(|e| RsError::Internal(format!("transport rpc client init: {e}")))?;
    Ok((client, use_tls))
}

async fn run_local_partial_search(
    engine: Arc<StorageEngine>,
    breaker: Arc<CircuitBreaker>,
    req: SearchPartialRpcReq,
) -> Result<DistributedPartialResult> {
    tokio::task::spawn_blocking(move || {
        let mut sub_handles = Vec::new();
        for (idx_name, shard_ids) in req.targets {
            if let Ok(full_h) = engine.get_index(&idx_name) {
                let selected_shards: Vec<_> = shard_ids
                    .into_iter()
                    .filter_map(|sid| full_h.shards.get(sid as usize).cloned())
                    .collect();
                if !selected_shards.is_empty() {
                    sub_handles.push(Arc::new(rs_storage::IndexHandle {
                        name: full_h.name.clone(),
                        uuid: full_h.uuid.clone(),
                        created_at_ms: full_h.created_at_ms,
                        settings: parking_lot::RwLock::new(full_h.settings.read().clone()),
                        mapping: full_h.mapping.clone(),
                        analysis: full_h.analysis.clone(),
                        aliases: parking_lot::RwLock::new(full_h.aliases.read().clone()),
                        shards: selected_shards,
                    }));
                }
            }
        }
        execute_search_partial(&sub_handles, &req.request, Some(&breaker))
    })
    .await
    .map_err(|e| RsError::Internal(format!("local partial search join: {e}")))?
}

async fn send_bincode_rpc_static<Req: serde::Serialize, Resp: for<'de> serde::Deserialize<'de>>(
    client: &reqwest::Client,
    scheme: &str,
    addr: &str,
    path: &str,
    req: &Req,
) -> Result<Resp> {
    let url = format!("{scheme}://{addr}{path}");
    let body = serde_json::to_vec(req)
        .map_err(|e| RsError::Internal(format!("rpc encode error: {e}")))?;
    let resp = client
        .post(&url)
        .header("Content-Type", "application/json")
        .body(body)
        .send()
        .await
        .map_err(|e| RsError::Internal(format!("rpc {url} failed: {e}")))?;
    let status = resp.status();
    let bytes = resp
        .bytes()
        .await
        .map_err(|e| RsError::Internal(format!("rpc read error: {e}")))?;
    if !status.is_success() {
        return Err(RsError::Internal(format!(
            "rpc {url} returned HTTP {status}: {}",
            String::from_utf8_lossy(&bytes)
        )));
    }
    serde_json::from_slice(&bytes)
        .map_err(|e| RsError::Internal(format!("rpc decode error: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rs_common::NodeConfig;
    use serde_json::json;
    use tempfile::tempdir;

    #[tokio::test]
    async fn test_three_node_openraft_cluster_replication_and_scatter_gather() {
        let d1 = tempdir().unwrap();
        let d2 = tempdir().unwrap();
        let d3 = tempdir().unwrap();
        let cold_dir = tempdir().unwrap();

        let make_cfg = |id: u64, tport: u16, hport: u16, dir: &std::path::Path, seeds: Vec<String>| {
            let mut c = NodeConfig::default();
            c.node_id = id;
            c.node_name = format!("node-{id}");
            c.http_port = hport;
            c.transport_port = tport;
            c.data_dir = dir.to_path_buf();
            c.seed_nodes = seeds;
            c.cold_store_uri = Some(format!("fs://{}", cold_dir.path().display()));
            c
        };

        let e1 = Arc::new(StorageEngine::open(make_cfg(1, 29301, 29201, d1.path(), vec![])).unwrap());
        let c1 = ClusterCoordinator::start(e1).await.unwrap();

        let e2 = Arc::new(
            StorageEngine::open(make_cfg(2, 29302, 29202, d2.path(), vec!["127.0.0.1:29301".into()]))
                .unwrap(),
        );
        let c2 = ClusterCoordinator::start(e2).await.unwrap();

        let e3 = Arc::new(
            StorageEngine::open(make_cfg(3, 29303, 29203, d3.path(), vec!["127.0.0.1:29301".into()]))
                .unwrap(),
        );
        let c3 = ClusterCoordinator::start(e3).await.unwrap();

        // Give Raft membership replication a brief moment to converge on all 3 nodes
        tokio::time::sleep(Duration::from_millis(400)).await;
        assert_eq!(c1.cluster_nodes().len(), 3);
        assert_eq!(c2.cluster_nodes().len(), 3);
        assert_eq!(c3.cluster_nodes().len(), 3);

        // 1. Create a 6-shard, 1-replica index THROUGH FOLLOWER NODE 2 (tests Raft leader forwarding + balanced shard assignment!)
        let mut settings = IndexSettings::default();
        settings.number_of_shards = 6;
        settings.number_of_replicas = 1;
        c2.create_index("dist-orders", Some(settings), None, None)
            .await
            .unwrap();

        // 2. Bulk ingest 60 docs THROUGH NODE 2 -> automatically routes Primary writes across all 3 nodes & syncs replicas!
        let actions: Vec<BulkAction> = (0..60)
            .map(|i| {
                let id = format!("ord-{i}");
                let region = ["east", "west", "north"][i % 3];
                BulkAction {
                    index: "dist-orders".into(),
                    id: id.clone(),
                    routing: None,
                    request: ShardWriteRequest::Put {
                        id,
                        source: serde_json::to_vec(&json!({
                            "region": region,
                            "amount": (i + 1) * 10
                        }))
                        .unwrap(),
                        op_type: WriteOpType::Index,
                        if_seq_no: None,
                        if_primary_term: None,
                    },
                }
            })
            .collect();
        let bulk_res = c2.distributed_bulk(actions, true).await.unwrap();
        assert_eq!(bulk_res.len(), 60);
        assert!(bulk_res.iter().all(|r| r.outcome.is_ok()));

        // 3. Distributed Scatter-Gather Search + Two-Phase Aggregation THROUGH NODE 3!
        let req = SearchRequest::from_es_json(&json!({
            "size": 5,
            "sort": [{"amount": "desc"}],
            "aggs": {
                "by_region": {
                    "terms": { "field": "region.keyword" },
                    "aggs": { "total_amt": { "sum": { "field": "amount" } } }
                },
                "grand_total": { "sum": { "field": "amount" } }
            }
        }))
        .unwrap();
        let resp = c3.distributed_search("dist-orders", req).await.unwrap();
        assert_eq!(resp.total_hits, 60);
        assert_eq!(resp.total_shards, 6);
        // Sum of 10 + 20 + ... + 600 = 18300
        assert_eq!(resp.aggs["grand_total"]["value"], 18300.0);
        assert_eq!(resp.hits[0].source.as_ref().unwrap()["amount"], 600);

        // 4. Snapshot backup & restore to a new index name!
        c1.snapshots
            .put_repository(crate::snapshot::SnapshotRepoSpec {
                name: "backup-fs".into(),
                repo_type: "fs".into(),
                location: format!("fs://{}", cold_dir.path().join("snaps").display()),
                endpoint: None,
                region: None,
                access_key: None,
                secret_key: None,
            })
            .unwrap();
        let snap = c1
            .snapshots
            .create_snapshot(&c1.engine, "backup-fs", "snap-1", Some("dist-orders"))
            .await
            .unwrap();
        assert_eq!(snap.state, "SUCCESS");
        assert!(snap.total_docs > 0);

        // 5. Transparent Cold-Tier Search Loop: move index to Cold (offloads & deletes local hot .rseg!),
        // evict in-memory cold readers, then query & get_doc transparently via ColdStoreFetcher -> ColdSegmentCache!
        c1.ilm
            .move_to_step(&c1.engine, c1.cold_store.as_ref(), "dist-orders", "cold")
            .await
            .unwrap();
        let h1 = c1.engine.get_index("dist-orders").unwrap();
        for sh in &h1.shards {
            sh.clear_cold_loaded_segments();
        }
        // Verify ILM explain reports "cold" phase
        let exp = c1.ilm.explain(&c1.engine, "dist-orders");
        assert_eq!(exp["indices"]["dist-orders"]["phase"], "cold");
        // Search across cold-archived segments transparently!
        let cold_resp = c1
            .distributed_search(
                "dist-orders",
                SearchRequest::from_es_json(&json!({ "query": { "match_all": {} }, "size": 5 }))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(cold_resp.total_hits, 60);
        assert!(c1.cold_cache.stats().misses > 0);

        // 6. Cluster settings, allocation explain, reroute, recovery status & TaskManager
        let mut pers = BTreeMap::new();
        pers.insert("cluster.max_shards_per_node".into(), json!(2000));
        c1.update_cluster_settings(pers, BTreeMap::new()).await.unwrap();
        let cs = c1.get_cluster_settings(true);
        assert_eq!(cs["persistent"]["cluster.max_shards_per_node"], 2000);
        let aexp = c1.allocation_explain("dist-orders", 0, true).unwrap();
        assert_eq!(aexp["current_state"], "started");
        let rec = c1.recovery_status(Some("dist-orders"));
        assert!(rec["dist-orders"]["shards"].is_array());

        let tid = c1.tasks.start_task("indices:data/write/reindex", "test reindex", true);
        c1.tasks.complete_task(&tid, json!({ "updated": 10 }));
        assert!(c1.tasks.get_task(&tid).unwrap().completed);

        // 7. Manual shard reroute (move shard 0 from its current primary to another node)
        let cur_p = c1.store.state_snapshot().shard_routing["dist-orders"][&0].primary_node;
        let to_nid = if cur_p == 1 { 2 } else { 1 };
        let rr = c1
            .reroute(&[json!({
                "move": {
                    "index": "dist-orders",
                    "shard": 0,
                    "from_node": format!("node-{cur_p}"),
                    "to_node": format!("node-{to_nid}")
                }
            })])
            .await
            .unwrap();
        assert_eq!(rr["acknowledged"], true);
        assert_eq!(
            c1.store.state_snapshot().shard_routing["dist-orders"][&0].primary_node,
            to_nid
        );

        // 8. Distributed single-doc update & delete via non-primary node + split-brain guard + 0-replica failover safety
        let (_, _, upd) = c3
            .distributed_update_doc(
                "dist-orders",
                "ord-1".into(),
                json!({ "amount": 9999 }),
                false,
                None,
                None,
                None,
                true,
            )
            .await
            .unwrap();
        assert_eq!(upd.result, "updated");
        let (_, got_upd) = c2.distributed_get_doc("dist-orders", "ord-1", None).await.unwrap();
        let upd_v: Value = serde_json::from_slice(&got_upd.unwrap().source).unwrap();
        assert_eq!(upd_v["amount"], 9999);

        let (_, _, del) = c3
            .distributed_delete_doc("dist-orders", "ord-1".into(), None, None, None, true)
            .await
            .unwrap();
        assert_eq!(del.result, "deleted");
        let (_, got_del) = c2.distributed_get_doc("dist-orders", "ord-1", None).await.unwrap();
        assert!(got_del.is_none());

        // Direct non-primary write RPC must be rejected to prevent split-brain
        let cur_p0 = c1.store.state_snapshot().shard_routing["dist-orders"][&0].primary_node;
        let non_primary = if cur_p0 == 1 { &c2 } else { &c1 };
        let sb_err = non_primary
            .handle_local_shard_write_rpc(ShardWriteRpcReq {
                index: "dist-orders".into(),
                shard_id: 0,
                is_replica_sync: false,
                refresh: false,
                ops: vec![],
            })
            .await;
        assert!(sb_err.is_err(), "non-primary accepted direct non-replica shard write");

        // 0-replica index must NOT promote an empty non-replica node if primary becomes unreachable
        let mut zero_rep_settings = IndexSettings::default();
        zero_rep_settings.number_of_shards = 1;
        zero_rep_settings.number_of_replicas = 0;
        c1.create_index("zero-rep", Some(zero_rep_settings), None, None)
            .await
            .unwrap();
        let orig_p = c1.store.state_snapshot().shard_routing["zero-rep"][&0].primary_node;
        c1.unreachable_nodes.write().insert(orig_p);
        let _ = c1.check_and_failover_once().await;
        assert_eq!(
            c1.store.state_snapshot().shard_routing["zero-rep"][&0].primary_node,
            orig_p,
            "0-replica index must never promote an empty non-replica node"
        );
        c1.unreachable_nodes.write().remove(&orig_p);
    }
}
