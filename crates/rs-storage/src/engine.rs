use crate::shard::{
    ColdSegmentFetcher, RetrievedDoc, Shard, ShardStats, ShardWriteRequest, WriteOpType,
    WriteOutcome,
};
use chrono::Utc;
use dashmap::DashMap;
use parking_lot::RwLock;
use rs_common::{
    NodeConfig, PrimaryTerm, Result, RsError, SeqNo, ShardId, shard_for_routing,
};
use rs_schema::{AnalysisSettings, IndexMapping, IngestPipeline, PipelineOutcome, ScriptSpec};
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
    pub final_pipeline: Option<String>,
    #[serde(default)]
    pub ilm_policy: Option<String>,
    #[serde(default)]
    pub analysis: AnalysisSettings,
    #[serde(default)]
    pub closed: bool,
    #[serde(default)]
    pub hidden: bool,
}

impl Default for IndexSettings {
    fn default() -> Self {
        Self {
            number_of_shards: 1,
            number_of_replicas: 0,
            refresh_interval_ms: 1000,
            default_pipeline: None,
            final_pipeline: None,
            ilm_policy: None,
            analysis: AnalysisSettings::default(),
            closed: false,
            hidden: false,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ComponentTemplate {
    pub name: String,
    #[serde(default)]
    pub settings: Option<IndexSettings>,
    #[serde(default)]
    pub mappings: Option<IndexMapping>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexTemplate {
    pub name: String,
    pub index_patterns: Vec<String>,
    #[serde(default)]
    pub priority: i32,
    #[serde(default)]
    pub composed_of: Vec<String>,
    #[serde(default)]
    pub data_stream: bool,
    #[serde(default)]
    pub settings: Option<IndexSettings>,
    #[serde(default)]
    pub mappings: Option<IndexMapping>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DataStreamMeta {
    pub name: String,
    pub timestamp_field: String,
    pub generation: u64,
    pub indices: Vec<String>,
    pub created_at_ms: i64,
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
    component_templates: BTreeMap<String, ComponentTemplate>,
    #[serde(default)]
    data_streams: BTreeMap<String, DataStreamMeta>,
    #[serde(default)]
    pipelines: BTreeMap<String, IngestPipeline>,
    #[serde(default)]
    scripts: BTreeMap<String, ScriptSpec>,
}

pub struct IndexHandle {
    pub name: String,
    pub uuid: String,
    pub created_at_ms: i64,
    pub settings: RwLock<IndexSettings>,
    pub mapping: Arc<RwLock<IndexMapping>>,
    pub analysis: Arc<RwLock<AnalysisSettings>>,
    pub aliases: RwLock<BTreeSet<String>>,
    pub shards: Vec<Arc<Shard>>,
}

impl IndexHandle {
    pub fn is_closed(&self) -> bool {
        self.settings.read().closed
    }

    pub fn ensure_open(&self) -> Result<()> {
        if self.is_closed() {
            return Err(RsError::IllegalArgument(format!(
                "index [{}] is closed (index_closed_exception)",
                self.name
            )));
        }
        Ok(())
    }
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

/// Top-level multi-index storage engine managing shards, mappings, aliases, templates, data streams,
/// pipelines, stored scripts, and cold-tier fetcher wiring.
pub struct StorageEngine {
    pub config: NodeConfig,
    pub cluster_uuid: String,
    catalog_path: PathBuf,
    indices: DashMap<String, Arc<IndexHandle>>,
    templates: DashMap<String, IndexTemplate>,
    component_templates: DashMap<String, ComponentTemplate>,
    data_streams: DashMap<String, DataStreamMeta>,
    pipelines: DashMap<String, IngestPipeline>,
    scripts: DashMap<String, ScriptSpec>,
    cold_fetcher: RwLock<Option<Arc<dyn ColdSegmentFetcher>>>,
    ddl_lock: parking_lot::Mutex<()>,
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
                component_templates: BTreeMap::new(),
                data_streams: BTreeMap::new(),
                pipelines: BTreeMap::new(),
                scripts: BTreeMap::new(),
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
            component_templates: DashMap::new(),
            data_streams: DashMap::new(),
            pipelines: DashMap::new(),
            scripts: DashMap::new(),
            cold_fetcher: RwLock::new(None),
            ddl_lock: parking_lot::Mutex::new(()),
            persist_lock: parking_lot::Mutex::new(()),
        };

        for (k, c) in catalog.component_templates {
            engine.component_templates.insert(k, c);
        }
        for (k, t) in catalog.templates {
            engine.templates.insert(k, t);
        }
        for (k, ds) in catalog.data_streams {
            engine.data_streams.insert(k, ds);
        }
        for (k, p) in catalog.pipelines {
            engine.pipelines.insert(k, p);
        }
        for (k, s) in catalog.scripts {
            engine.scripts.insert(k, s);
        }
        for (_, meta) in catalog.indices {
            validate_index_name(&meta.name)?;
            let handle = engine.open_index_handle(meta)?;
            engine.indices.insert(handle.name.clone(), Arc::new(handle));
        }
        engine.persist_catalog()?;

        Ok(engine)
    }

    /// Registers a `ColdSegmentFetcher` on all existing and future shards so cold-archived segments
    /// are transparently searchable via `ColdSegmentCache` + `ObjectStore`.
    pub fn set_cold_fetcher(&self, fetcher: Arc<dyn ColdSegmentFetcher>) {
        *self.cold_fetcher.write() = Some(fetcher.clone());
        for entry in self.indices.iter() {
            for shard in &entry.value().shards {
                shard.set_cold_fetcher(fetcher.clone());
            }
        }
    }

    fn open_index_handle(&self, meta: IndexMetadata) -> Result<IndexHandle> {
        let mapping = Arc::new(RwLock::new(meta.mapping));
        let analysis = Arc::new(RwLock::new(meta.settings.analysis.clone()));
        let num_shards = meta.settings.number_of_shards.max(1);
        let mut shards = Vec::with_capacity(num_shards as usize);
        let idx_dir = self.config.data_dir.join("indices").join(&meta.name);
        let cold_fetcher = self.cold_fetcher.read().clone();

        for sid in 0..num_shards {
            let shard_dir = idx_dir.join(format!("shard_{sid}"));
            let shard = Shard::open_with_analysis(
                meta.name.clone(),
                sid,
                shard_dir,
                mapping.clone(),
                analysis.clone(),
                self.config.wal_sync_mode,
                self.config.memtable_flush_docs,
                self.config.memtable_flush_bytes,
            )?;
            if let Some(ref f) = cold_fetcher {
                shard.set_cold_fetcher(f.clone());
            }
            shards.push(Arc::new(shard));
        }

        Ok(IndexHandle {
            name: meta.name,
            uuid: meta.uuid,
            created_at_ms: meta.created_at_ms,
            settings: RwLock::new(meta.settings),
            mapping,
            analysis,
            aliases: RwLock::new(meta.aliases),
            shards,
        })
    }

    /// Atomically persists the engine catalog (indices, mappings, settings, aliases, templates, pipelines) to disk.
    pub fn flush_catalog(&self) -> Result<()> {
        self.persist_catalog()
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
        let component_templates: BTreeMap<String, ComponentTemplate> = self
            .component_templates
            .iter()
            .map(|e| (e.key().clone(), e.value().clone()))
            .collect();
        let data_streams: BTreeMap<String, DataStreamMeta> = self
            .data_streams
            .iter()
            .map(|e| (e.key().clone(), e.value().clone()))
            .collect();
        let pipelines: BTreeMap<String, IngestPipeline> = self
            .pipelines
            .iter()
            .map(|e| (e.key().clone(), e.value().clone()))
            .collect();
        let scripts: BTreeMap<String, ScriptSpec> = self
            .scripts
            .iter()
            .map(|e| (e.key().clone(), e.value().clone()))
            .collect();
        let catalog = EngineCatalog {
            cluster_uuid: self.cluster_uuid.clone(),
            indices,
            templates,
            component_templates,
            data_streams,
            pipelines,
            scripts,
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
        let _ddl = self.ddl_lock.lock();
        self.create_index_locked(name, settings, mapping, aliases)
    }

    fn create_index_locked(
        &self,
        name: &str,
        settings: Option<IndexSettings>,
        mapping: Option<IndexMapping>,
        aliases: Option<BTreeSet<String>>,
    ) -> Result<Arc<IndexHandle>> {
        if self.indices.contains_key(name) {
            return Err(RsError::ResourceAlreadyExists(name.to_string()));
        }

        // Auto-apply highest-priority matching index template + composed component templates.
        let (tpl_settings, tpl_mapping) = self.resolve_template_defaults(name);
        let mut eff_settings = settings.or(tpl_settings).unwrap_or_else(|| IndexSettings {
            number_of_shards: self.config.default_shards.max(1),
            number_of_replicas: 0,
            refresh_interval_ms: self.config.refresh_interval_ms,
            ..IndexSettings::default()
        });
        if eff_settings.number_of_shards == 0 {
            eff_settings.number_of_shards = 1;
        }
        const MAX_SHARDS_PER_INDEX: u32 = 1024;
        if eff_settings.number_of_shards > MAX_SHARDS_PER_INDEX {
            return Err(RsError::IllegalArgument(format!(
                "number_of_shards [{}] exceeds maximum allowed [{}]",
                eff_settings.number_of_shards, MAX_SHARDS_PER_INDEX
            )));
        }

        let mut eff_mapping = tpl_mapping.unwrap_or_default();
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

    fn resolve_template_defaults(
        &self,
        index_name: &str,
    ) -> (Option<IndexSettings>, Option<IndexMapping>) {
        let Some(tpl) = self.find_matching_template(index_name) else {
            return (None, None);
        };
        let mut merged_settings: Option<IndexSettings> = None;
        let mut merged_mapping = IndexMapping::default();
        let mut has_mapping = false;

        for comp_name in &tpl.composed_of {
            if let Some(comp) = self.component_templates.get(comp_name) {
                if let Some(cs) = &comp.settings {
                    merged_settings = Some(cs.clone());
                }
                if let Some(cm) = &comp.mappings {
                    let _ = merged_mapping.merge_mapping(cm);
                    has_mapping = true;
                }
            }
        }
        if let Some(ts) = tpl.settings {
            merged_settings = Some(ts);
        }
        if let Some(tm) = tpl.mappings {
            let _ = merged_mapping.merge_mapping(&tm);
            has_mapping = true;
        }
        (merged_settings, if has_mapping { Some(merged_mapping) } else { None })
    }

    /// Auto-creates an index (or routes to a Data Stream's write backing index) on first write.
    pub fn get_or_create_index(&self, name: &str) -> Result<Arc<IndexHandle>> {
        if let Some(h) = self.indices.get(name) {
            h.ensure_open()?;
            return Ok(h.clone());
        }
        // Data Stream write routing -> latest backing index
        if let Some(ds) = self.data_streams.get(name) {
            if let Some(write_idx) = ds.indices.last() {
                if let Some(h) = self.indices.get(write_idx) {
                    h.ensure_open()?;
                    return Ok(h.clone());
                }
            }
        }
        // Auto-create Data Stream if a matching index template has `data_stream: true`
        if let Some(tpl) = self.find_matching_template(name) {
            if tpl.data_stream {
                let ds = match self.create_data_stream(name) {
                    Ok(ds) => ds,
                    Err(RsError::ResourceAlreadyExists(_)) => self
                        .data_streams
                        .get(name)
                        .map(|d| d.value().clone())
                        .ok_or_else(|| RsError::IndexNotFound(name.to_string()))?,
                    Err(e) => return Err(e),
                };
                if let Some(write_idx) = ds.indices.last() {
                    if let Some(h) = self.indices.get(write_idx) {
                        h.ensure_open()?;
                        return Ok(h.clone());
                    }
                }
            }
        }
        // Check if `name` is an alias pointing to existing index/indices.
        let alias_targets: Vec<Arc<IndexHandle>> = self
            .indices
            .iter()
            .filter(|e| e.value().aliases.read().contains(name))
            .map(|e| e.value().clone())
            .collect();
        if alias_targets.len() == 1 {
            alias_targets[0].ensure_open()?;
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
        if let Some(ds) = self.data_streams.get(name) {
            if let Some(write_idx) = ds.indices.last() {
                if let Some(h) = self.indices.get(write_idx) {
                    return Ok(h.clone());
                }
            }
        }
        for entry in self.indices.iter() {
            if entry.value().aliases.read().contains(name) {
                return Ok(entry.value().clone());
            }
        }
        Err(RsError::IndexNotFound(name.to_string()))
    }

    pub fn index_exists(&self, pattern: &str) -> bool {
        !self
            .resolve_indices_including_closed(pattern)
            .unwrap_or_default()
            .is_empty()
    }

    pub fn delete_index(&self, pattern: &str) -> Result<Vec<String>> {
        let _ddl = self.ddl_lock.lock();
        self.delete_index_locked(pattern)
    }

    fn delete_index_locked(&self, pattern: &str) -> Result<Vec<String>> {
        let targets = self.resolve_indices_including_closed(pattern)?;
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
        // Keep data stream backing index lists consistent if any backing index was deleted.
        for mut ds in self.data_streams.iter_mut() {
            ds.indices.retain(|b| !deleted.iter().any(|d| d == b));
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
                for h in self.resolve_indices_including_closed(idx_pat)? {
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
                for h in self.resolve_indices_including_closed(idx_pat)? {
                    h.aliases.write().remove(alias);
                }
            }
        }
        self.persist_catalog()?;
        Ok(())
    }

    // ---------- Component Templates ----------

    pub fn put_component_template(&self, tpl: ComponentTemplate) -> Result<()> {
        self.component_templates.insert(tpl.name.clone(), tpl);
        self.persist_catalog()?;
        Ok(())
    }

    pub fn get_component_template(&self, name: &str) -> Option<ComponentTemplate> {
        self.component_templates.get(name).map(|e| e.value().clone())
    }

    pub fn list_component_templates(&self) -> Vec<ComponentTemplate> {
        let mut out: Vec<ComponentTemplate> = self
            .component_templates
            .iter()
            .map(|e| e.value().clone())
            .collect();
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out
    }

    pub fn delete_component_template(&self, name: &str) -> Result<bool> {
        let existed = self.component_templates.remove(name).is_some();
        if existed {
            self.persist_catalog()?;
        }
        Ok(existed)
    }

    // ---------- Data Streams ----------

    pub fn create_data_stream(&self, name: &str) -> Result<DataStreamMeta> {
        validate_index_name(name)?;
        let _ddl = self.ddl_lock.lock();
        if self.data_streams.contains_key(name) {
            return Err(RsError::ResourceAlreadyExists(format!(
                "data stream [{name}] already exists"
            )));
        }
        let date_str = Utc::now().format("%Y.%m.%d").to_string();
        let backing_name = format!(".ds-{name}-{date_str}-000001");
        let (tpl_settings, tpl_mapping) = self.resolve_template_defaults(name);
        let mut eff_settings = tpl_settings.unwrap_or_else(|| IndexSettings {
            number_of_shards: self.config.default_shards.max(1),
            ..IndexSettings::default()
        });
        eff_settings.hidden = true;
        let mut eff_mapping = tpl_mapping.unwrap_or_default();
        if eff_mapping.resolve_field("@timestamp").is_none() {
            eff_mapping.properties.insert(
                "@timestamp".to_string(),
                rs_schema::FieldMapping::simple(rs_schema::FieldType::Date),
            );
        }
        self.create_index_locked(&backing_name, Some(eff_settings), Some(eff_mapping), None)?;
        let meta = DataStreamMeta {
            name: name.to_string(),
            timestamp_field: "@timestamp".to_string(),
            generation: 1,
            indices: vec![backing_name],
            created_at_ms: Utc::now().timestamp_millis(),
        };
        self.data_streams.insert(name.to_string(), meta.clone());
        self.persist_catalog()?;
        Ok(meta)
    }

    pub fn rollover_data_stream(&self, name: &str) -> Result<(String, String)> {
        let _ddl = self.ddl_lock.lock();
        let (old_idx, next_gen) = {
            let ds = self
                .data_streams
                .get(name)
                .ok_or_else(|| RsError::IndexNotFound(format!("data stream [{name}] not found")))?;
            (
                ds.indices.last().cloned().unwrap_or_default(),
                ds.generation + 1,
            )
        };
        let date_str = Utc::now().format("%Y.%m.%d").to_string();
        let new_idx = format!(".ds-{name}-{date_str}-{:06}", next_gen);
        let (tpl_settings, tpl_mapping) = self.resolve_template_defaults(name);
        let mut eff_settings = tpl_settings.unwrap_or_else(|| IndexSettings {
            number_of_shards: self.config.default_shards.max(1),
            ..IndexSettings::default()
        });
        eff_settings.hidden = true;
        let mut eff_mapping = tpl_mapping.unwrap_or_default();
        if eff_mapping.resolve_field("@timestamp").is_none() {
            eff_mapping.properties.insert(
                "@timestamp".to_string(),
                rs_schema::FieldMapping::simple(rs_schema::FieldType::Date),
            );
        }
        self.create_index_locked(&new_idx, Some(eff_settings), Some(eff_mapping), None)?;
        {
            let mut ds = self
                .data_streams
                .get_mut(name)
                .ok_or_else(|| RsError::IndexNotFound(format!("data stream [{name}] not found")))?;
            ds.generation = next_gen;
            ds.indices.push(new_idx.clone());
        }
        self.persist_catalog()?;
        Ok((old_idx, new_idx))
    }

    pub fn get_data_streams(&self, pattern: Option<&str>) -> Vec<DataStreamMeta> {
        let pat = pattern.unwrap_or("*");
        let mut out: Vec<DataStreamMeta> = self
            .data_streams
            .iter()
            .filter(|e| pat == "*" || pat == "_all" || wildcard_match(pat, e.key()))
            .map(|e| e.value().clone())
            .collect();
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out
    }

    pub fn data_stream_for_backing_index(&self, backing_index: &str) -> Option<String> {
        for entry in self.data_streams.iter() {
            if entry.value().indices.iter().any(|b| b == backing_index) {
                return Some(entry.key().clone());
            }
        }
        None
    }

    pub fn delete_data_stream(&self, name: &str) -> Result<bool> {
        let _ddl = self.ddl_lock.lock();
        let Some((_, ds)) = self.data_streams.remove(name) else {
            return Ok(false);
        };
        for backing in ds.indices {
            if let Err(e) = self.delete_index_locked(&backing) {
                if !matches!(e, RsError::IndexNotFound(_)) {
                    return Err(e);
                }
            }
        }
        self.persist_catalog()?;
        Ok(true)
    }

    // ---------- Stored Scripts (/_scripts/{id}) ----------

    pub fn put_script(&self, id: String, spec: ScriptSpec) -> Result<()> {
        self.scripts.insert(id, spec);
        self.persist_catalog()?;
        Ok(())
    }

    pub fn get_script(&self, id: &str) -> Option<ScriptSpec> {
        self.scripts.get(id).map(|e| e.value().clone())
    }

    pub fn delete_script(&self, id: &str) -> Result<bool> {
        let existed = self.scripts.remove(id).is_some();
        if existed {
            self.persist_catalog()?;
        }
        Ok(existed)
    }

    pub fn resolve_script(&self, mut spec: ScriptSpec) -> Result<ScriptSpec> {
        if spec.source.is_empty() {
            if let Some(id) = &spec.id {
                let stored = self.get_script(id).ok_or_else(|| {
                    RsError::IllegalArgument(format!("stored script [{id}] not found"))
                })?;
                spec.source = stored.source;
                if spec.lang.is_none() {
                    spec.lang = stored.lang;
                }
            }
        }
        Ok(spec)
    }

    // ---------- Index Lifecycle Ops (_close / _open / _clone / _shrink / _split / settings) ----------

    pub fn close_index(&self, pattern: &str) -> Result<Vec<String>> {
        let targets = self.resolve_indices_including_closed(pattern)?;
        let mut closed = Vec::new();
        for h in targets {
            h.settings.write().closed = true;
            closed.push(h.name.clone());
        }
        self.persist_catalog()?;
        Ok(closed)
    }

    pub fn open_index(&self, pattern: &str) -> Result<Vec<String>> {
        let targets = self.resolve_indices_including_closed(pattern)?;
        let mut opened = Vec::new();
        for h in targets {
            h.settings.write().closed = false;
            opened.push(h.name.clone());
        }
        self.persist_catalog()?;
        Ok(opened)
    }

    pub fn update_index_settings(&self, pattern: &str, body: &Value) -> Result<Vec<String>> {
        let targets = self.resolve_indices_including_closed(pattern)?;
        let idx_obj = body
            .get("index")
            .or_else(|| body.get("settings").and_then(|s| s.get("index")))
            .or_else(|| body.get("settings"))
            .unwrap_or(body);
        let mut updated = Vec::new();
        for h in targets {
            {
                let mut s = h.settings.write();
                if let Some(r) = idx_obj
                    .get("number_of_replicas")
                    .and_then(|v| v.as_u64().or_else(|| v.as_str().and_then(|x| x.parse().ok())))
                {
                    s.number_of_replicas = r as u32;
                }
                if let Some(ri) = idx_obj.get("refresh_interval").and_then(|v| v.as_str()) {
                    if ri == "-1" {
                        s.refresh_interval_ms = 0;
                    } else if let Some(ms) = rs_schema::parse_duration_ms(ri) {
                        s.refresh_interval_ms = ms as u64;
                    }
                }
                if let Some(dp) = idx_obj.get("default_pipeline") {
                    s.default_pipeline = dp.as_str().map(|x| x.to_string());
                }
                if let Some(fp) = idx_obj.get("final_pipeline") {
                    s.final_pipeline = fp.as_str().map(|x| x.to_string());
                }
                if let Some(ilm) = idx_obj
                    .get("lifecycle")
                    .and_then(|l| l.get("name"))
                    .and_then(|v| v.as_str())
                {
                    s.ilm_policy = Some(ilm.to_string());
                }
                if let Some(an) = idx_obj.get("analysis") {
                    if let Ok(parsed) = AnalysisSettings::from_es_json(an) {
                        s.analysis = parsed.clone();
                        *h.analysis.write() = parsed;
                    }
                }
            }
            updated.push(h.name.clone());
        }
        self.persist_catalog()?;
        Ok(updated)
    }

    pub fn clone_or_reshard_index(
        &self,
        source: &str,
        target: &str,
        new_shards: Option<u32>,
    ) -> Result<u64> {
        let src_h = self.get_index(source)?;
        src_h.ensure_open()?;
        let mut target_settings = src_h.settings.read().clone();
        target_settings.closed = false;
        if let Some(ns) = new_shards {
            target_settings.number_of_shards = ns.max(1);
        }
        let target_mapping = src_h.mapping.read().clone();
        self.create_index(target, Some(target_settings), Some(target_mapping), None)?;

        let copy_res: Result<u64> = (|| {
            let mut actions = Vec::new();
            for shard in &src_h.shards {
                for (id, raw) in shard.export_all_live_docs()? {
                    actions.push(BulkAction {
                        index: target.to_string(),
                        id: id.clone(),
                        routing: None,
                        request: ShardWriteRequest::Put {
                            id,
                            source: raw,
                            op_type: WriteOpType::Index,
                            if_seq_no: None,
                            if_primary_term: None,
                        },
                    });
                }
            }
            let count = actions.len() as u64;
            if !actions.is_empty() {
                let results = self.bulk(actions, true)?;
                for item in results {
                    item.outcome?;
                }
            }
            Ok(count)
        })();

        if copy_res.is_err() {
            let _ = self.delete_index(target);
        }
        copy_res
    }

    pub fn clear_cache(&self, pattern: Option<&str>) -> Result<usize> {
        let targets = self.resolve_indices_including_closed(pattern.unwrap_or("_all"))?;
        let mut evicted = 0usize;
        for h in targets {
            for s in &h.shards {
                evicted += s.clear_cold_loaded_segments();
            }
        }
        Ok(evicted)
    }

    pub fn field_caps(&self, pattern: Option<&str>, field_patterns: &[String]) -> Result<Value> {
        let targets = self.resolve_indices(pattern.unwrap_or("_all"))?;
        let mut indices_list = Vec::new();
        let mut fields_map: BTreeMap<String, BTreeMap<String, Value>> = BTreeMap::new();
        for h in targets {
            indices_list.push(h.name.clone());
            let flat = h.mapping.read().flattened_field_types();
            for (fname, ftype) in flat {
                let matches = field_patterns.is_empty()
                    || field_patterns
                        .iter()
                        .any(|p| p == "*" || wildcard_match(p, &fname));
                if !matches {
                    continue;
                }
                let type_str = serde_json::to_value(ftype)
                    .ok()
                    .and_then(|v| v.as_str().map(|s| s.to_string()))
                    .unwrap_or_else(|| "keyword".to_string());
                let aggregatable = !matches!(
                    ftype,
                    rs_schema::FieldType::Text
                        | rs_schema::FieldType::DenseVector
                        | rs_schema::FieldType::Binary
                );
                fields_map
                    .entry(fname)
                    .or_default()
                    .entry(type_str.clone())
                    .or_insert_with(|| {
                        json!({
                            "type": type_str,
                            "searchable": true,
                            "aggregatable": aggregatable,
                            "metadata_field": false
                        })
                    });
            }
        }
        Ok(json!({
            "indices": indices_list,
            "fields": fields_map
        }))
    }

    pub fn segment_details(&self, pattern: Option<&str>) -> Result<Value> {
        let targets = self.resolve_indices(pattern.unwrap_or("_all"))?;
        let mut indices_obj = serde_json::Map::new();
        for h in targets {
            let mut shards_obj = serde_json::Map::new();
            for shard in &h.shards {
                let mut segs_obj = serde_json::Map::new();
                for seg in shard.segments_snapshot().iter() {
                    segs_obj.insert(
                        format!("seg_{:016x}", seg.segment_id),
                        json!({
                            "generation": seg.segment_id,
                            "num_docs": seg.live_docs_count(),
                            "deleted_docs": seg.deleted_docs_count(),
                            "size_in_bytes": seg.file_size_bytes,
                            "committed": true,
                            "search": true,
                            "compound": true,
                            "cold_archived": seg.is_cold_archived.load(std::sync::atomic::Ordering::Relaxed)
                        }),
                    );
                }
                shards_obj.insert(
                    shard.shard_id.to_string(),
                    json!([{
                        "routing": {
                            "state": "STARTED",
                            "primary": true,
                            "node": self.config.node_name
                        },
                        "num_committed_segments": segs_obj.len(),
                        "num_search_segments": segs_obj.len(),
                        "segments": segs_obj
                    }]),
                );
            }
            indices_obj.insert(h.name.clone(), json!({ "shards": shards_obj }));
        }
        Ok(json!({
            "_shards": { "total": indices_obj.len(), "successful": indices_obj.len(), "failed": 0 },
            "indices": indices_obj
        }))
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

    /// Runs explicit/default and final Ingest Pipelines on raw JSON document bytes.
    /// Returns `Ok(None)` when a `drop` processor drops the document.
    pub fn apply_ingest_pipeline(
        &self,
        index: &str,
        explicit_pipeline: Option<&str>,
        source: Vec<u8>,
    ) -> Result<Option<Vec<u8>>> {
        let (default_pipe, final_pipe) = self
            .get_index(index)
            .ok()
            .map(|h| {
                let s = h.settings.read();
                (s.default_pipeline.clone(), s.final_pipeline.clone())
            })
            .or_else(|| {
                self.resolve_template_defaults(index)
                    .0
                    .map(|s| (s.default_pipeline, s.final_pipeline))
            })
            .unwrap_or((None, None));

        let first_pipe = explicit_pipeline
            .map(|s| s.to_string())
            .or(default_pipe);

        let mut pipe_chain = Vec::new();
        if let Some(p) = first_pipe {
            if p != "_none" {
                pipe_chain.push(p);
            }
        }
        if let Some(fp) = final_pipe {
            if fp != "_none" && !pipe_chain.contains(&fp) {
                pipe_chain.push(fp);
            }
        }
        if pipe_chain.is_empty() {
            return Ok(Some(source));
        }

        let mut val: Value = serde_json::from_slice(&source)?;
        let resolver = |name: &str| self.get_pipeline(name);
        for name in pipe_chain {
            let pipe = self.get_pipeline(&name).ok_or_else(|| {
                RsError::IllegalArgument(format!("pipeline with id [{name}] does not exist"))
            })?;
            if pipe.apply_with_resolver(&mut val, &resolver)? == PipelineOutcome::Dropped {
                return Ok(None);
            }
        }
        Ok(Some(serde_json::to_vec(&val)?))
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
        let script = self.resolve_script(script)?;
        let h = if upsert.is_some() {
            self.get_or_create_index(index)?
        } else {
            let h = self.get_index(index)?;
            h.ensure_open()?;
            h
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

    /// Resolves comma-separated index names, `_all`, `*`, wildcards (`logs-*`), aliases, and data streams (open indices only).
    pub fn resolve_indices(&self, pattern: &str) -> Result<Vec<Arc<IndexHandle>>> {
        let list = self.resolve_indices_including_closed(pattern)?;
        let open: Vec<Arc<IndexHandle>> = list.into_iter().filter(|h| !h.is_closed()).collect();
        if open.is_empty() && !pattern.trim().is_empty() && pattern.trim() != "_all" && pattern.trim() != "*" && !pattern.contains('*') && !pattern.contains('?') {
            return Err(RsError::IllegalArgument(format!(
                "index [{pattern}] is closed (index_closed_exception)"
            )));
        }
        Ok(open)
    }

    pub fn resolve_indices_including_closed(&self, pattern: &str) -> Result<Vec<Arc<IndexHandle>>> {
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
                for ds in self.data_streams.iter() {
                    if wildcard_match(part, ds.key()) {
                        for backing in &ds.value().indices {
                            if let Some(h) = self.indices.get(backing) {
                                matched.insert(h.name.clone(), h.clone());
                            }
                        }
                    }
                }
            } else {
                let mut found = false;
                if let Some(h) = self.indices.get(part) {
                    matched.insert(h.name.clone(), h.clone());
                    found = true;
                }
                if let Some(ds) = self.data_streams.get(part) {
                    for backing in &ds.value().indices {
                        if let Some(h) = self.indices.get(backing) {
                            matched.insert(h.name.clone(), h.clone());
                            found = true;
                        }
                    }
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
            let h = self.get_index(index)?;
            h.ensure_open()?;
            h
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
        h.ensure_open()?;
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
        h.ensure_open()?;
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
            let allows_autocreate = match &act.request {
                ShardWriteRequest::Put { .. } => true,
                ShardWriteRequest::Update { doc_as_upsert, .. } => *doc_as_upsert,
                ShardWriteRequest::ScriptUpdate { upsert, .. } => upsert.is_some(),
                ShardWriteRequest::Delete { .. } => false,
            };
            let handle_res = if allows_autocreate {
                self.get_or_create_index(&act.index)
            } else {
                self.get_index(&act.index).and_then(|h| {
                    h.ensure_open()?;
                    Ok(h)
                })
            };
            let handle = match handle_res {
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

        // Execute independent shards in parallel via `std::thread::scope` (keeping shard mutexes
        // completely outside global Rayon and `compute_pool` so work-stealing deadlocks cannot happen).
        let run_shard_batch = |((idx_name, sid), handle, items): (
            (String, ShardId),
            Arc<IndexHandle>,
            Vec<(usize, ShardWriteRequest)>,
        )| {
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
        };

        let shard_results: Vec<(bool, Vec<(usize, BulkItemResult)>)> = if work_items.len() <= 1 {
            work_items.into_iter().map(run_shard_batch).collect()
        } else {
            std::thread::scope(|s| {
                let handles: Vec<_> = work_items
                    .into_iter()
                    .map(|item| s.spawn(move || run_shard_batch(item)))
                    .collect();
                handles
                    .into_iter()
                    .map(|h| h.join().expect("bulk shard worker panicked"))
                    .collect()
            })
        };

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

    pub fn background_refresh_all(&self) {
        let shards: Vec<(String, Arc<Shard>)> = self
            .indices
            .iter()
            .filter(|e| !e.value().is_closed())
            .flat_map(|e| {
                let name = e.value().name.clone();
                e.value()
                    .shards
                    .iter()
                    .map(move |s| (name.clone(), s.clone()))
                    .collect::<Vec<_>>()
            })
            .collect();
        std::thread::scope(|scope| {
            for (name, s) in shards {
                scope.spawn(move || {
                    if let Err(e) = s.try_refresh() {
                        tracing::warn!(index = %name, shard = s.shard_id, error = %e, "background refresh failed");
                    }
                });
            }
        });
    }

    pub fn background_merge_all(&self) {
        let shards: Vec<(String, Arc<Shard>)> = self
            .indices
            .iter()
            .filter(|e| !e.value().is_closed())
            .flat_map(|e| {
                let name = e.value().name.clone();
                e.value()
                    .shards
                    .iter()
                    .map(move |s| (name.clone(), s.clone()))
                    .collect::<Vec<_>>()
            })
            .collect();
        // Run background merges one shard at a time (intra-merge work is already parallelized on
        // `compute_pool()`), capping peak merge RAM at 1x shard merge instead of N-shards concurrent
        // merges and preventing merge storms from starving active writes/flushes.
        for (name, s) in shards {
            if let Err(e) = s.maybe_background_merge() {
                tracing::warn!(index = %name, shard = s.shard_id, error = %e, "background merge failed");
            }
        }
    }

    pub fn background_maintenance(&self) {
        self.background_refresh_all();
        self.background_merge_all();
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
                    "final_pipeline": settings.final_pipeline,
                    "analysis": settings.analysis,
                    "closed": settings.closed,
                    "hidden": settings.hidden,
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
        || name.len() > 255
        || name.starts_with('_')
        || name.starts_with('-')
        || name.starts_with('+')
        || name == "."
        || name == ".."
        || name.contains("..")
        || name.chars().any(|c| {
            c.is_uppercase()
                || c.is_control()
                || matches!(
                    c,
                    '\\' | '/' | '*' | '?' | '"' | '<' | '>' | '|' | ' ' | ',' | '#' | ':'
                )
        })
    {
        return Err(RsError::IllegalArgument(format!(
            "invalid index name [{name}], must be lowercase (<=255 bytes) without reserved prefixes or special characters"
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

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn test_engine_validates_index_name_and_shard_limit() {
        let dir = tempdir().unwrap();
        let cfg = NodeConfig {
            data_dir: dir.path().to_path_buf(),
            ..Default::default()
        };
        let engine = StorageEngine::open(cfg).unwrap();

        assert!(engine.create_index("bad..name", None, None, None).is_err());
        assert!(engine.create_index("bad:name", None, None, None).is_err());
        assert!(engine.create_index("bad\0name", None, None, None).is_err());
        assert!(engine.create_index(&"a".repeat(256), None, None, None).is_err());

        let too_many_shards = IndexSettings {
            number_of_shards: 2048,
            ..Default::default()
        };
        assert!(
            engine
                .create_index("huge_shards", Some(too_many_shards), None, None)
                .is_err()
        );
    }

    #[test]
    fn test_engine_closed_index_delete_bulk_no_autocreate_and_rollover_timestamp() {
        let dir = tempdir().unwrap();
        let cfg = NodeConfig {
            data_dir: dir.path().to_path_buf(),
            ..Default::default()
        };
        let engine = StorageEngine::open(cfg).unwrap();

        // 1. Closed index must remain detectable by index_exists() and deletable by delete_index()
        engine.create_index("closed_idx", None, None, None).unwrap();
        engine.close_index("closed_idx").unwrap();
        assert!(engine.index_exists("closed_idx"), "closed index reported non-existent");
        let deleted = engine.delete_index("closed_idx").unwrap();
        assert_eq!(deleted, vec!["closed_idx".to_string()]);
        assert!(!engine.index_exists("closed_idx"));

        // 2. Bulk Delete / non-upsert Update on missing index must NOT auto-create empty index
        let res = engine
            .bulk(
                vec![BulkAction {
                    index: "ghost_idx".into(),
                    id: "1".into(),
                    routing: None,
                    request: ShardWriteRequest::Delete {
                        id: "1".into(),
                        if_seq_no: None,
                        if_primary_term: None,
                    },
                }],
                false,
            )
            .unwrap();
        assert!(res[0].outcome.is_err());
        assert!(!engine.index_exists("ghost_idx"), "bulk delete auto-created ghost index");

        // 3. Data Stream rollover must preserve @timestamp date mapping
        engine.create_data_stream("ds_logs").unwrap();
        let (_old, new_backing) = engine.rollover_data_stream("ds_logs").unwrap();
        let new_h = engine.get_index(&new_backing).unwrap();
        assert!(
            new_h.mapping.read().resolve_field("@timestamp").is_some(),
            "rollover_data_stream lost @timestamp mapping"
        );

        // 4. apply_ingest_pipeline must resolve aliases & data streams
        let pipe: IngestPipeline = serde_json::from_value(json!({
            "processors": [{ "set": { "field": "tagged", "value": true } }]
        }))
        .unwrap();
        engine.put_pipeline("add_tag".into(), pipe).unwrap();
        let mut settings = IndexSettings::default();
        settings.default_pipeline = Some("add_tag".into());
        let mut aliases = BTreeSet::new();
        aliases.insert("pipe_alias".into());
        engine
            .create_index("pipe_real", Some(settings), None, Some(aliases))
            .unwrap();
        let out = engine
            .apply_ingest_pipeline("pipe_alias", None, br#"{"x":1}"#.to_vec())
            .unwrap()
            .unwrap();
        let v: Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(v["tagged"], true, "apply_ingest_pipeline ignored alias default_pipeline");

        // 5. clone_or_reshard_index must reject closed source index and not leave target behind
        engine.create_index("clone_src", None, None, None).unwrap();
        engine.close_index("clone_src").unwrap();
        assert!(engine.clone_or_reshard_index("clone_src", "clone_dst", None).is_err());
        assert!(!engine.index_exists("clone_dst"));
    }
}

#[cfg(test)]
#[path = "engine_tests.rs"]
mod engine_tests;
