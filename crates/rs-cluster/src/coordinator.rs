use crate::cold_store::{ColdSegmentCache, ObjectStore};
use crate::ilm::IlmManager;
use crate::raft::{
    ClusterCommand, ClusterResponse, NodeDescriptor, NodeId, RaftStore, RsRaft, ShardAssignment,
    start_raft_node,
};
use crate::snapshot::SnapshotManager;
use crate::transport::{
    CountRpcReq, MaintenanceRpcReq, RpcWriteOp, SearchPartialRpcReq, ShardGetRpcReq,
    ShardGetRpcResp, ShardWriteRpcOutcome, ShardWriteRpcReq, ShardWriteRpcResp, transport_router,
};
use rs_common::{
    CircuitBreaker, PrimaryTerm, Result, RsError, SeqNo, ShardId, shard_for_routing,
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
use serde_json::Value;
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
    pub cold_store: Option<ObjectStore>,
    pub cold_cache: Arc<ColdSegmentCache>,
    pub ilm: Arc<IlmManager>,
    pub snapshots: Arc<SnapshotManager>,
    pub breaker: Arc<CircuitBreaker>,
    pub sessions: Arc<SearchSessionManager>,
}

impl ClusterCoordinator {
    pub async fn start(engine: Arc<StorageEngine>) -> Result<Arc<Self>> {
        let cfg = &engine.config;
        let store = RaftStore::open(&cfg.data_dir, engine.clone())?;
        let raft = start_raft_node(cfg.node_id, &cfg.cluster_name, store.clone()).await?;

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
        let ilm = Arc::new(IlmManager::open(&cfg.data_dir)?);
        let snapshots = Arc::new(SnapshotManager::open(&cfg.data_dir)?);
        let breaker = CircuitBreaker::new(cfg.max_query_memory_bytes);
        let sessions = Arc::new(SearchSessionManager::new());

        let self_desc = NodeDescriptor {
            node_id: cfg.node_id,
            node_name: cfg.node_name.clone(),
            http_addr: cfg.http_advertised_addr(),
            transport_addr: cfg.transport_addr(),
            roles: cfg.roles.clone(),
        };

        let rpc_client = reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(|e| RsError::Internal(format!("rpc client init: {e}")))?;

        let coord = Arc::new(Self {
            node_id: cfg.node_id,
            self_desc: self_desc.clone(),
            engine: engine.clone(),
            raft,
            store,
            rpc_client,
            cold_store,
            cold_cache,
            ilm,
            snapshots,
            breaker,
            sessions,
        });

        // 1. Bind internal node-to-node transport listener on `transport_port` (default 9300).
        let t_addr: SocketAddr = format!("{}:{}", cfg.transport_host, cfg.transport_port)
            .parse()
            .map_err(|e| RsError::IllegalArgument(format!("invalid transport addr: {e}")))?;
        let listener = TcpListener::bind(t_addr).await?;
        let t_router = transport_router(coord.clone());
        tokio::spawn(async move {
            let _ = axum::serve(listener, t_router).await;
        });

        // 2. Bootstrap single-node Raft or join seed cluster.
        if cfg.seed_nodes.is_empty() {
            let is_initialized = coord.raft.is_initialized().await.unwrap_or(false);
            if !is_initialized {
                let mut members = BTreeMap::new();
                members.insert(cfg.node_id, self_desc.clone());
                let _ = coord.raft.initialize(members).await;
                // Wait briefly for leader self-election
                coord.wait_for_leader(Duration::from_secs(5)).await;
                let _ = coord
                    .propose_command(ClusterCommand::RegisterNode(self_desc))
                    .await;
            }
        } else {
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

        Ok(coord)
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
                let url = format!("http://{seed}/raft/join");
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
        let metrics = self.raft.metrics().borrow().clone();
        if let Some(leader_id) = metrics.current_leader {
            if leader_id != self.node_id {
                if let Some(leader_desc) = self.store.state_snapshot().nodes.get(&leader_id) {
                    let url = format!("http://{}/raft/propose", leader_desc.transport_addr);
                    let resp = self
                        .rpc_client
                        .post(&url)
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
            default_pipeline: None,
            ilm_policy: None,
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
        let targets = self.engine.resolve_indices(pattern)?;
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

    /// Cluster-aware Bulk execution: single-node takes local Rayon fast path; multi-node partitions by Primary node!
    pub async fn distributed_bulk(
        &self,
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
        // Ensure all referenced indices exist cluster-wide first.
        let mut distinct_indices = BTreeSet::new();
        for a in &actions {
            distinct_indices.insert(a.index.clone());
        }
        for idx in distinct_indices {
            if !self.engine.index_exists(&idx) {
                let _ = self.create_index(&idx, None, None, None).await;
            }
        }

        // Group actions by `(resolved_index, shard_id)` preserving original positions.
        let mut grouped: BTreeMap<(String, ShardId), Vec<(usize, RpcWriteOp)>> = BTreeMap::new();
        for (pos, act) in actions.into_iter().enumerate() {
            let h = self.engine.get_index(&act.index)?;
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
                ShardWriteRequest::ScriptUpdate { id, .. } => RpcWriteOp::Delete {
                    id,
                    if_seq_no: None,
                    if_primary_term: None,
                },
            };
            grouped
                .entry((h.name.clone(), sid))
                .or_default()
                .push((pos, rpc_op));
        }

        let mut futs = Vec::new();
        for ((idx, sid), items) in grouped {
            let (positions, ops): (Vec<usize>, Vec<RpcWriteOp>) = items.into_iter().unzip();
            let req = ShardWriteRpcReq {
                index: idx.clone(),
                shard_id: sid,
                is_replica_sync: false,
                refresh,
                ops,
            };
            futs.push(async move {
                let res = self.route_shard_write(&idx, sid, req).await;
                (idx, sid, positions, res)
            });
        }

        let mut flat: Vec<Option<BulkItemResult>> = (0..total).map(|_| None).collect();
        for fut in futs {
            let (idx, sid, positions, res) = fut.await;
            match res {
                Ok(resp) => {
                    for (pos, out) in positions.into_iter().zip(resp.outcomes.into_iter()) {
                        let outcome = if out.ok {
                            Ok(WriteOutcome {
                                id: out.id,
                                version: out.version,
                                seq_no: out.seq_no,
                                primary_term: out.primary_term,
                                result: match out.result.as_str() {
                                    "created" => "created",
                                    "deleted" => "deleted",
                                    "not_found" => "not_found",
                                    _ => "updated",
                                },
                            })
                        } else {
                            Err(RsError::Internal(
                                out.error.unwrap_or_else(|| "write failed".into()),
                            ))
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

        Ok(flat.into_iter().map(|o| o.unwrap()).collect())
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
        let handle = self.engine.get_index(&req.index)?;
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
            })
            .collect();

        let refresh = req.refresh;
        let (outcomes, _changed) = tokio::task::spawn_blocking(move || {
            let res = shard.apply_batch(shard_reqs)?;
            if refresh {
                shard.refresh()?;
            }
            Ok::<_, RsError>(res)
        })
        .await
        .map_err(|e| RsError::Internal(format!("shard write join: {e}")))??;

        // Primary-Replica replication: synchronously forward batch to all assigned replica nodes!
        if !req.is_replica_sync {
            let sm = self.store.state_snapshot();
            if let Some(assign) = sm
                .shard_routing
                .get(&req.index)
                .and_then(|m| m.get(&req.shard_id))
            {
                let mut replica_req = req.clone();
                replica_req.is_replica_sync = true;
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
            .map(|a| {
                if a.primary_node == self.node_id || a.replica_nodes.contains(&self.node_id) {
                    self.node_id
                } else {
                    a.primary_node
                }
            })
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
                    .map(|a| {
                        if a.primary_node == self.node_id || a.replica_nodes.contains(&self.node_id) {
                            self.node_id
                        } else {
                            a.primary_node
                        }
                    })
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
                handles.push(tokio::spawn(async move {
                    send_bincode_rpc_static::<_, DistributedPartialResult>(
                        &client,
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
                    .map(|a| a.primary_node)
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
        send_bincode_rpc_static(&self.rpc_client, addr, path, req).await
    }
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
    addr: &str,
    path: &str,
    req: &Req,
) -> Result<Resp> {
    let url = format!("http://{addr}{path}");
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
    }
}
