use crate::shard::{RetrievedDoc, Shard, ShardStats, ShardWriteRequest, WriteOpType, WriteOutcome};
use chrono::Utc;
use dashmap::DashMap;
use parking_lot::RwLock;
use rayon::prelude::*;
use rs_common::{
    NodeConfig, PrimaryTerm, Result, RsError, SeqNo, ShardId, shard_for_routing,
};
use rs_schema::{IndexMapping, IngestPipeline, ScriptSpec};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexSettings {
    pub number_of_shards: u32,
    pub number_of_replicas: u32,
    pub refresh_interval_ms: u64,
    #[serde(default)]
    pub default_pipeline: Option<String>,
    #[serde(default)]
    pub ilm_policy: Option<String>,
}

impl Default for IndexSettings {
    fn default() -> Self {
        Self {
            number_of_shards: 1,
            number_of_replicas: 0,
            refresh_interval_ms: 1000,
            default_pipeline: None,
            ilm_policy: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexTemplate {
    pub name: String,
    pub index_patterns: Vec<String>,
    #[serde(default)]
    pub priority: i32,
    #[serde(default)]
    pub settings: Option<IndexSettings>,
    #[serde(default)]
    pub mappings: Option<IndexMapping>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexMetadata {
    pub name: String,
    pub uuid: String,
    pub created_at_ms: i64,
    pub settings: IndexSettings,
    pub mapping: IndexMapping,
    pub aliases: BTreeSet<String>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct EngineCatalog {
    cluster_uuid: String,
    indices: BTreeMap<String, IndexMetadata>,
    #[serde(default)]
    templates: BTreeMap<String, IndexTemplate>,
    #[serde(default)]
    pipelines: BTreeMap<String, IngestPipeline>,
}

pub struct IndexHandle {
    pub name: String,
    pub uuid: String,
    pub created_at_ms: i64,
    pub settings: RwLock<IndexSettings>,
    pub mapping: Arc<RwLock<IndexMapping>>,
    pub aliases: RwLock<BTreeSet<String>>,
    pub shards: Vec<Arc<Shard>>,
}

impl IndexHandle {
    pub fn shard_for(&self, routing: &str) -> &Arc<Shard> {
        let sid = shard_for_routing(routing, self.shards.len() as u32) as usize;
        &self.shards[sid]
    }

    pub fn stats(&self) -> IndexStats {
        let shard_stats: Vec<ShardStats> = self.shards.iter().map(|s| s.stats()).collect();
        let live_docs: u64 = shard_stats.iter().map(|s| s.live_docs).sum();
        let deleted_docs: u64 = shard_stats.iter().map(|s| s.deleted_docs).sum();
        let disk_size_bytes: u64 = shard_stats.iter().map(|s| s.disk_size_bytes).sum();
        let segment_count: usize = shard_stats.iter().map(|s| s.segment_count).sum();
        let settings = self.settings.read().clone();
        let aliases: Vec<String> = self.aliases.read().iter().cloned().collect();
        IndexStats {
            name: self.name.clone(),
            uuid: self.uuid.clone(),
            created_at_ms: self.created_at_ms,
            number_of_shards: settings.number_of_shards,
            number_of_replicas: settings.number_of_replicas,
            live_docs,
            deleted_docs,
            segment_count,
            disk_size_bytes,
            aliases,
            shards: shard_stats,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexStats {
    pub name: String,
    pub uuid: String,
    pub created_at_ms: i64,
    pub number_of_shards: u32,
    pub number_of_replicas: u32,
    pub live_docs: u64,
    pub deleted_docs: u64,
    pub segment_count: usize,
    pub disk_size_bytes: u64,
    pub aliases: Vec<String>,
    pub shards: Vec<ShardStats>,
}

#[derive(Debug, Clone)]
pub struct BulkAction {
    pub index: String,
    pub id: String,
    pub routing: Option<String>,
    pub request: ShardWriteRequest,
}

#[derive(Debug)]
pub struct BulkItemResult {
    pub index: String,
    pub shard_id: ShardId,
    pub outcome: Result<WriteOutcome>,
}

/// Top-level multi-index storage engine managing shards, mappings, aliases, templates, pipelines, and persistence.
pub struct StorageEngine {
    pub config: NodeConfig,
    pub cluster_uuid: String,
    catalog_path: PathBuf,
    indices: DashMap<String, Arc<IndexHandle>>,
    templates: DashMap<String, IndexTemplate>,
    pipelines: DashMap<String, IngestPipeline>,
    persist_lock: parking_lot::Mutex<()>,
}

impl StorageEngine {
    pub fn open(config: NodeConfig) -> Result<Self> {
        std::fs::create_dir_all(&config.data_dir)?;
        std::fs::create_dir_all(config.data_dir.join("indices"))?;
        let catalog_path = config.data_dir.join("indices_meta.json");

        let catalog = if catalog_path.exists() {
            let bytes = std::fs::read(&catalog_path)?;
            serde_json::from_slice::<EngineCatalog>(&bytes)?
        } else {
            EngineCatalog {
                cluster_uuid: Uuid::new_v4().to_string(),
                indices: BTreeMap::new(),
                templates: BTreeMap::new(),
                pipelines: BTreeMap::new(),
            }
        };

        let engine = Self {
            cluster_uuid: if catalog.cluster_uuid.is_empty() {
                Uuid::new_v4().to_string()
            } else {
                catalog.cluster_uuid.clone()
            },
            config,
            catalog_path,
            indices: DashMap::new(),
            templates: DashMap::new(),
            pipelines: DashMap::new(),
            persist_lock: parking_lot::Mutex::new(()),
        };

        for (k, t) in catalog.templates {
            engine.templates.insert(k, t);
        }
        for (k, p) in catalog.pipelines {
            engine.pipelines.insert(k, p);
        }
        for (_, meta) in catalog.indices {
            let handle = engine.open_index_handle(meta)?;
            engine.indices.insert(handle.name.clone(), Arc::new(handle));
        }
        engine.persist_catalog()?;

        Ok(engine)
    }

    fn open_index_handle(&self, meta: IndexMetadata) -> Result<IndexHandle> {
        let mapping = Arc::new(RwLock::new(meta.mapping));
        let num_shards = meta.settings.number_of_shards.max(1);
        let mut shards = Vec::with_capacity(num_shards as usize);
        let idx_dir = self.config.data_dir.join("indices").join(&meta.name);

        for sid in 0..num_shards {
            let shard_dir = idx_dir.join(format!("shard_{sid}"));
            let shard = Shard::open(
                meta.name.clone(),
                sid,
                shard_dir,
                mapping.clone(),
                self.config.wal_sync_mode,
                self.config.memtable_flush_docs,
                self.config.memtable_flush_bytes,
            )?;
            shards.push(Arc::new(shard));
        }

        Ok(IndexHandle {
            name: meta.name,
            uuid: meta.uuid,
            created_at_ms: meta.created_at_ms,
            settings: RwLock::new(meta.settings),
            mapping,
            aliases: RwLock::new(meta.aliases),
            shards,
        })
    }

    fn persist_catalog(&self) -> Result<()> {
        let _guard = self.persist_lock.lock();
        let mut indices = BTreeMap::new();
        for entry in self.indices.iter() {
            let h = entry.value();
            indices.insert(
                h.name.clone(),
                IndexMetadata {
                    name: h.name.clone(),
                    uuid: h.uuid.clone(),
                    created_at_ms: h.created_at_ms,
                    settings: h.settings.read().clone(),
                    mapping: h.mapping.read().clone(),
                    aliases: h.aliases.read().clone(),
                },
            );
        }
        let templates: BTreeMap<String, IndexTemplate> = self
            .templates
            .iter()
            .map(|e| (e.key().clone(), e.value().clone()))
            .collect();
        let pipelines: BTreeMap<String, IngestPipeline> = self
            .pipelines
            .iter()
            .map(|e| (e.key().clone(), e.value().clone()))
            .collect();
        let catalog = EngineCatalog {
            cluster_uuid: self.cluster_uuid.clone(),
            indices,
            templates,
            pipelines,
        };
        let bytes = serde_json::to_vec_pretty(&catalog)?;
        let tmp = self.catalog_path.with_extension("json.tmp");
        {
            let mut f: File = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&tmp)?;
            f.write_all(&bytes)?;
            f.sync_all()?;
        }
        std::fs::rename(&tmp, &self.catalog_path)?;
        Ok(())
    }

    pub fn create_index(
        &self,
        name: &str,
        settings: Option<IndexSettings>,
        mapping: Option<IndexMapping>,
        aliases: Option<BTreeSet<String>>,
    ) -> Result<Arc<IndexHandle>> {
        validate_index_name(name)?;
        if self.indices.contains_key(name) {
            return Err(RsError::ResourceAlreadyExists(name.to_string()));
        }

        // Auto-apply highest-priority matching index template when creating a new index.
        let matched_tpl = self.find_matching_template(name);
        let mut eff_settings = settings
            .or_else(|| matched_tpl.as_ref().and_then(|t| t.settings.clone()))
            .unwrap_or_else(|| IndexSettings {
                number_of_shards: self.config.default_shards.max(1),
                number_of_replicas: 0,
                refresh_interval_ms: self.config.refresh_interval_ms,
                default_pipeline: None,
                ilm_policy: None,
            });
        if eff_settings.number_of_shards == 0 {
            eff_settings.number_of_shards = 1;
        }

        let mut eff_mapping = matched_tpl
            .and_then(|t| t.mappings)
            .unwrap_or_default();
        if let Some(explicit_m) = mapping {
            eff_mapping.merge_mapping(&explicit_m)?;
        }

        let meta = IndexMetadata {
            name: name.to_string(),
            uuid: Uuid::new_v4().to_string(),
            created_at_ms: Utc::now().timestamp_millis(),
            settings: eff_settings,
            mapping: eff_mapping,
            aliases: aliases.unwrap_or_default(),
        };
        let handle = Arc::new(self.open_index_handle(meta)?);
        self.indices.insert(name.to_string(), handle.clone());
        self.persist_catalog()?;
        Ok(handle)
    }

    /// Auto-creates an index on first write (standard Elasticsearch behavior).
    pub fn get_or_create_index(&self, name: &str) -> Result<Arc<IndexHandle>> {
        if let Some(h) = self.indices.get(name) {
            return Ok(h.clone());
        }
        // Check if `name` is an alias pointing to existing index/indices.
        let alias_targets: Vec<Arc<IndexHandle>> = self
            .indices
            .iter()
            .filter(|e| e.value().aliases.read().contains(name))
            .map(|e| e.value().clone())
            .collect();
        if alias_targets.len() == 1 {
            return Ok(alias_targets[0].clone());
        } else if alias_targets.len() > 1 {
            return Err(RsError::IllegalArgument(format!(
                "alias [{name}] has more than one index associated with it"
            )));
        }
        match self.create_index(name, None, None, None) {
            Ok(h) => Ok(h),
            Err(RsError::ResourceAlreadyExists(_)) => self
                .indices
                .get(name)
                .map(|v| v.clone())
                .ok_or_else(|| RsError::IndexNotFound(name.to_string())),
            Err(e) => Err(e),
        }
    }

    pub fn get_index(&self, name: &str) -> Result<Arc<IndexHandle>> {
        if let Some(h) = self.indices.get(name) {
            return Ok(h.clone());
        }
        // Fallback: single-index alias resolution.
        for entry in self.indices.iter() {
            if entry.value().aliases.read().contains(name) {
                return Ok(entry.value().clone());
            }
        }
        Err(RsError::IndexNotFound(name.to_string()))
    }

    pub fn index_exists(&self, pattern: &str) -> bool {
        !self.resolve_indices(pattern).unwrap_or_default().is_empty()
    }

    pub fn delete_index(&self, pattern: &str) -> Result<Vec<String>> {
        let targets = self.resolve_indices(pattern)?;
        if targets.is_empty() {
            return Err(RsError::IndexNotFound(pattern.to_string()));
        }
        let mut deleted = Vec::new();
        for h in targets {
            self.indices.remove(&h.name);
            let idx_dir = self.config.data_dir.join("indices").join(&h.name);
            if idx_dir.exists() {
                let _ = std::fs::remove_dir_all(&idx_dir);
            }
            deleted.push(h.name.clone());
        }
        self.persist_catalog()?;
        Ok(deleted)
    }

    pub fn update_mapping(&self, index: &str, patch: IndexMapping) -> Result<()> {
        let h = self.get_index(index)?;
        let changed = h.mapping.write().merge_mapping(&patch)?;
        if changed {
            self.persist_catalog()?;
        }
        Ok(())
    }

    pub fn update_aliases(&self, actions: &[Value]) -> Result<()> {
        for act in actions {
            if let Some(add) = act.get("add") {
                let alias = add
                    .get("alias")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| RsError::ParsingException("alias add missing 'alias'".into()))?;
                let idx_pat = add
                    .get("index")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| RsError::ParsingException("alias add missing 'index'".into()))?;
                for h in self.resolve_indices(idx_pat)? {
                    h.aliases.write().insert(alias.to_string());
                }
            } else if let Some(rem) = act.get("remove") {
                let alias = rem
                    .get("alias")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| {
                        RsError::ParsingException("alias remove missing 'alias'".into())
                    })?;
                let idx_pat = rem
                    .get("index")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| {
                        RsError::ParsingException("alias remove missing 'index'".into())
                    })?;
                for h in self.resolve_indices(idx_pat)? {
                    h.aliases.write().remove(alias);
                }
            }
        }
        self.persist_catalog()?;
        Ok(())
    }

    // ---------- Index Templates ----------

    pub fn put_index_template(&self, tpl: IndexTemplate) -> Result<()> {
        self.templates.insert(tpl.name.clone(), tpl);
        self.persist_catalog()?;
        Ok(())
    }

    pub fn get_index_template(&self, name: &str) -> Option<IndexTemplate> {
        self.templates.get(name).map(|e| e.value().clone())
    }

    pub fn list_index_templates(&self) -> Vec<IndexTemplate> {
        let mut out: Vec<IndexTemplate> = self.templates.iter().map(|e| e.value().clone()).collect();
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out
    }

    pub fn delete_index_template(&self, name: &str) -> Result<bool> {
        let existed = self.templates.remove(name).is_some();
        if existed {
            self.persist_catalog()?;
        }
        Ok(existed)
    }

    fn find_matching_template(&self, index_name: &str) -> Option<IndexTemplate> {
        let mut best: Option<IndexTemplate> = None;
        for e in self.templates.iter() {
            let tpl = e.value();
            if tpl
                .index_patterns
                .iter()
                .any(|pat| wildcard_match(pat, index_name))
            {
                if best.as_ref().map(|b| tpl.priority > b.priority).unwrap_or(true) {
                    best = Some(tpl.clone());
                }
            }
        }
        best
    }

    // ---------- Ingest Pipelines ----------

    pub fn put_pipeline(&self, id: String, pipeline: IngestPipeline) -> Result<()> {
        self.pipelines.insert(id, pipeline);
        self.persist_catalog()?;
        Ok(())
    }

    pub fn get_pipeline(&self, id: &str) -> Option<IngestPipeline> {
        self.pipelines.get(id).map(|e| e.value().clone())
    }

    pub fn list_pipelines(&self) -> BTreeMap<String, IngestPipeline> {
        self.pipelines
            .iter()
            .map(|e| (e.key().clone(), e.value().clone()))
            .collect()
    }

    pub fn delete_pipeline(&self, id: &str) -> Result<bool> {
        let existed = self.pipelines.remove(id).is_some();
        if existed {
            self.persist_catalog()?;
        }
        Ok(existed)
    }

    /// Runs an explicit or index-default Ingest Pipeline on raw JSON document bytes.
    pub fn apply_ingest_pipeline(
        &self,
        index: &str,
        explicit_pipeline: Option<&str>,
        source: Vec<u8>,
    ) -> Result<Vec<u8>> {
        let pipe_name = explicit_pipeline.map(|s| s.to_string()).or_else(|| {
            self.indices
                .get(index)
                .and_then(|h| h.settings.read().default_pipeline.clone())
        });
        let Some(name) = pipe_name else {
            return Ok(source);
        };
        if name == "_none" {
            return Ok(source);
        }
        let pipe = self.get_pipeline(&name).ok_or_else(|| {
            RsError::IllegalArgument(format!("pipeline with id [{name}] does not exist"))
        })?;
        let mut val: Value = serde_json::from_slice(&source)?;
        pipe.apply(&mut val)?;
        Ok(serde_json::to_vec(&val)?)
    }

    pub fn script_update_doc(
        &self,
        index: &str,
        id: String,
        script: ScriptSpec,
        upsert: Option<Value>,
        routing: Option<&str>,
        if_seq_no: Option<SeqNo>,
        if_primary_term: Option<PrimaryTerm>,
        refresh: bool,
    ) -> Result<(String, ShardId, WriteOutcome)> {
        let h = if upsert.is_some() {
            self.get_or_create_index(index)?
        } else {
            self.get_index(index)?
        };
        let shard = h.shard_for(routing.unwrap_or(&id));
        let (mut outcomes, mapping_changed) =
            shard.apply_batch(vec![ShardWriteRequest::ScriptUpdate {
                id,
                script,
                upsert,
                if_seq_no,
                if_primary_term,
            }])?;
        if mapping_changed {
            self.persist_catalog()?;
        }
        if refresh {
            shard.refresh()?;
        }
        let outcome = outcomes.pop().unwrap()?;
        Ok((h.name.clone(), shard.shard_id, outcome))
    }

    /// Resolves comma-separated index names, `_all`, `*`, wildcards (`logs-*`), and aliases.
    pub fn resolve_indices(&self, pattern: &str) -> Result<Vec<Arc<IndexHandle>>> {
        let trimmed = pattern.trim();
        if trimmed.is_empty() || trimmed == "_all" || trimmed == "*" {
            let mut all: Vec<Arc<IndexHandle>> =
                self.indices.iter().map(|e| e.value().clone()).collect();
            all.sort_by(|a, b| a.name.cmp(&b.name));
            return Ok(all);
        }

        let mut matched: BTreeMap<String, Arc<IndexHandle>> = BTreeMap::new();
        for raw_part in trimmed.split(',') {
            let part = raw_part.trim();
            if part.is_empty() {
                continue;
            }
            if part == "_all" || part == "*" {
                for e in self.indices.iter() {
                    matched.insert(e.key().clone(), e.value().clone());
                }
                continue;
            }
            if part.contains('*') || part.contains('?') {
                for e in self.indices.iter() {
                    let h = e.value();
                    if wildcard_match(part, &h.name)
                        || h.aliases.read().iter().any(|a| wildcard_match(part, a))
                    {
                        matched.insert(h.name.clone(), h.clone());
                    }
                }
            } else {
                let mut found = false;
                if let Some(h) = self.indices.get(part) {
                    matched.insert(h.name.clone(), h.clone());
                    found = true;
                }
                for e in self.indices.iter() {
                    if e.value().aliases.read().contains(part) {
                        matched.insert(e.key().clone(), e.value().clone());
                        found = true;
                    }
                }
                if !found {
                    return Err(RsError::IndexNotFound(part.to_string()));
                }
            }
        }

        Ok(matched.into_values().collect())
    }

    pub fn index_doc(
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
        let h = self.get_or_create_index(index)?;
        let shard = h.shard_for(routing.unwrap_or(&id));
        let (mut outcomes, mapping_changed) = shard.apply_batch(vec![ShardWriteRequest::Put {
            id,
            source,
            op_type,
            if_seq_no,
            if_primary_term,
        }])?;
        if mapping_changed {
            self.persist_catalog()?;
        }
        if refresh {
            shard.refresh()?;
        }
        let outcome = outcomes.pop().unwrap()?;
        Ok((h.name.clone(), shard.shard_id, outcome))
    }

    pub fn update_doc(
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
        let h = if doc_as_upsert {
            self.get_or_create_index(index)?
        } else {
            self.get_index(index)?
        };
        let shard = h.shard_for(routing.unwrap_or(&id));
        let (mut outcomes, mapping_changed) = shard.apply_batch(vec![ShardWriteRequest::Update {
            id,
            doc_patch,
            doc_as_upsert,
            if_seq_no,
            if_primary_term,
        }])?;
        if mapping_changed {
            self.persist_catalog()?;
        }
        if refresh {
            shard.refresh()?;
        }
        let outcome = outcomes.pop().unwrap()?;
        Ok((h.name.clone(), shard.shard_id, outcome))
    }

    pub fn delete_doc(
        &self,
        index: &str,
        id: String,
        routing: Option<&str>,
        if_seq_no: Option<SeqNo>,
        if_primary_term: Option<PrimaryTerm>,
        refresh: bool,
    ) -> Result<(String, ShardId, WriteOutcome)> {
        let h = self.get_index(index)?;
        let shard = h.shard_for(routing.unwrap_or(&id));
        let (mut outcomes, _) = shard.apply_batch(vec![ShardWriteRequest::Delete {
            id,
            if_seq_no,
            if_primary_term,
        }])?;
        if refresh {
            shard.refresh()?;
        }
        let outcome = outcomes.pop().unwrap()?;
        Ok((h.name.clone(), shard.shard_id, outcome))
    }

    pub fn get_doc(
        &self,
        index: &str,
        id: &str,
        routing: Option<&str>,
    ) -> Result<(String, Option<RetrievedDoc>)> {
        let h = self.get_index(index)?;
        let shard = h.shard_for(routing.unwrap_or(id));
        let doc = shard.get_doc(id)?;
        Ok((h.name.clone(), doc))
    }

    /// High-throughput bulk execution: partitions actions by (index, shard) and executes per-shard
    /// WAL group commits in parallel across CPU cores while preserving original response order.
    pub fn bulk(&self, actions: Vec<BulkAction>, refresh: bool) -> Result<Vec<BulkItemResult>> {
        let total = actions.len();
        if total == 0 {
            return Ok(Vec::new());
        }

        // Group actions by (resolved_index_name, shard_id) keeping original positions.
        let mut grouped: BTreeMap<(String, ShardId), (Arc<IndexHandle>, Vec<(usize, ShardWriteRequest)>)> =
            BTreeMap::new();
        let mut early_errors: Vec<(usize, BulkItemResult)> = Vec::new();

        for (pos, act) in actions.into_iter().enumerate() {
            let handle = match self.get_or_create_index(&act.index) {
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
            let route_key = act.routing.as_deref().unwrap_or(&act.id);
            let shard = handle.shard_for(route_key);
            let key = (handle.name.clone(), shard.shard_id);
            grouped
                .entry(key)
                .or_insert_with(|| (handle.clone(), Vec::new()))
                .1
                .push((pos, act.request));
        }

        let work_items: Vec<((String, ShardId), Arc<IndexHandle>, Vec<(usize, ShardWriteRequest)>)> =
            grouped
                .into_iter()
                .map(|(k, (h, v))| (k, h, v))
                .collect();

        // Execute independent shards in parallel using Rayon.
        let shard_results: Vec<(bool, Vec<(usize, BulkItemResult)>)> = work_items
            .into_par_iter()
            .map(|((idx_name, sid), handle, items)| {
                let shard = &handle.shards[sid as usize];
                let (positions, reqs): (Vec<usize>, Vec<ShardWriteRequest>) =
                    items.into_iter().unzip();
                match shard.apply_batch(reqs) {
                    Ok((outcomes, mapping_changed)) => {
                        if refresh {
                            let _ = shard.refresh();
                        }
                        let mut res = Vec::with_capacity(positions.len());
                        for (pos, outcome) in positions.into_iter().zip(outcomes) {
                            res.push((
                                pos,
                                BulkItemResult {
                                    index: idx_name.clone(),
                                    shard_id: sid,
                                    outcome,
                                },
                            ));
                        }
                        (mapping_changed, res)
                    }
                    Err(e) => {
                        let msg = e.to_string();
                        let res = positions
                            .into_iter()
                            .map(|pos| {
                                (
                                    pos,
                                    BulkItemResult {
                                        index: idx_name.clone(),
                                        shard_id: sid,
                                        outcome: Err(RsError::Internal(msg.clone())),
                                    },
                                )
                            })
                            .collect();
                        (false, res)
                    }
                }
            })
            .collect();

        let mut any_mapping_changed = false;
        let mut flat: Vec<Option<BulkItemResult>> = (0..total).map(|_| None).collect();
        for (pos, err_item) in early_errors {
            flat[pos] = Some(err_item);
        }
        for (changed, items) in shard_results {
            if changed {
                any_mapping_changed = true;
            }
            for (pos, item) in items {
                flat[pos] = Some(item);
            }
        }
        if any_mapping_changed {
            self.persist_catalog()?;
        }

        Ok(flat.into_iter().map(|o| o.unwrap()).collect())
    }

    pub fn refresh_indices(&self, pattern: Option<&str>) -> Result<usize> {
        let targets = self.resolve_indices(pattern.unwrap_or("_all"))?;
        let mut refreshed = 0usize;
        for h in targets {
            for s in &h.shards {
                if s.refresh()? {
                    refreshed += 1;
                }
            }
        }
        Ok(refreshed)
    }

    pub fn force_merge_indices(&self, pattern: Option<&str>, max_segments: usize) -> Result<usize> {
        let targets = self.resolve_indices(pattern.unwrap_or("_all"))?;
        let mut merged = 0usize;
        for h in targets {
            for s in &h.shards {
                merged += s.force_merge(max_segments)?;
            }
        }
        Ok(merged)
    }

    pub fn background_maintenance(&self) {
        let all: Vec<Arc<IndexHandle>> = self.indices.iter().map(|e| e.value().clone()).collect();
        for h in all {
            for s in &h.shards {
                if let Err(e) = s.refresh() {
                    tracing::warn!(index = %h.name, shard = s.shard_id, error = %e, "background refresh failed");
                }
                if let Err(e) = s.maybe_background_merge() {
                    tracing::warn!(index = %h.name, shard = s.shard_id, error = %e, "background merge failed");
                }
            }
        }
    }

    pub fn all_index_stats(&self) -> Vec<IndexStats> {
        let mut out: Vec<IndexStats> = self.indices.iter().map(|e| e.value().stats()).collect();
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out
    }

    pub fn index_metadata_json(&self, h: &IndexHandle) -> Value {
        let settings = h.settings.read();
        let mapping = h.mapping.read();
        let aliases: serde_json::Map<String, Value> = h
            .aliases
            .read()
            .iter()
            .map(|a| (a.clone(), json!({})))
            .collect();
        json!({
            "aliases": aliases,
            "mappings": mapping.to_es_json(),
            "settings": {
                "index": {
                    "creation_date": h.created_at_ms.to_string(),
                    "number_of_shards": settings.number_of_shards.to_string(),
                    "number_of_replicas": settings.number_of_replicas.to_string(),
                    "default_pipeline": settings.default_pipeline,
                    "lifecycle": { "name": settings.ilm_policy },
                    "uuid": h.uuid,
                    "version": {
                        "created": "8150099"
                    },
                    "provided_name": h.name
                }
            }
        })
    }
}

fn validate_index_name(name: &str) -> Result<()> {
    if name.is_empty()
        || name.starts_with('_')
        || name.starts_with('-')
        || name.starts_with('+')
        || name == "."
        || name == ".."
        || name.chars().any(|c| {
            c.is_uppercase()
                || matches!(
                    c,
                    '\\' | '/' | '*' | '?' | '"' | '<' | '>' | '|' | ' ' | ',' | '#'
                )
        })
    {
        return Err(RsError::IllegalArgument(format!(
            "invalid index name [{name}], must be lowercase without reserved prefixes or special characters"
        )));
    }
    Ok(())
}

/// Simple glob wildcard matching (`*` matches any sequence, `?` matches single char).
pub fn wildcard_match(pattern: &str, text: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let t: Vec<char> = text.chars().collect();
    let (mut pi, mut ti) = (0usize, 0usize);
    let (mut star_idx, mut match_idx) = (None, 0usize);

    while ti < t.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == t[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star_idx = Some(pi);
            match_idx = ti;
            pi += 1;
        } else if let Some(s) = star_idx {
            pi = s + 1;
            match_idx += 1;
            ti = match_idx;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}
