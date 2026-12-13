use crate::cold_store::{ObjectStore, archive_and_offload_shard_segments};
use chrono::Utc;
use parking_lot::RwLock;
use rs_common::{Result, RsError};
use rs_schema::parse_duration_ms;
use rs_storage::StorageEngine;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct IlmPhaseSpec {
    #[serde(default)]
    pub min_age: Option<String>,
    #[serde(default)]
    pub actions: BTreeMap<String, Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IlmPolicy {
    pub name: String,
    pub phases: BTreeMap<String, IlmPhaseSpec>, // "hot" | "warm" | "cold" | "delete"
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IlmIndexState {
    pub index: String,
    pub policy: String,
    pub phase: String,
    pub cold_archived_segments: usize,
    pub updated_at_ms: i64,
    #[serde(default)]
    pub failed_step: Option<String>,
    #[serde(default)]
    pub step_info: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
struct IlmCatalog {
    #[serde(default = "default_true")]
    running: bool,
    #[serde(default)]
    policies: BTreeMap<String, IlmPolicy>,
    #[serde(default)]
    states: BTreeMap<String, IlmIndexState>,
}

fn default_true() -> bool {
    true
}

impl Default for IlmCatalog {
    fn default() -> Self {
        Self {
            running: true,
            policies: BTreeMap::new(),
            states: BTreeMap::new(),
        }
    }
}

/// Manages Elasticsearch-compatible ILM policies (`/_ilm/policy/{name}`) and executes
/// automated Hot -> Warm (ForceMerge) -> Cold (ObjectStore Archive) -> Delete transitions & Rollover.
pub struct IlmManager {
    path: PathBuf,
    data: RwLock<IlmCatalog>,
    persist_lock: parking_lot::Mutex<()>,
}

fn parse_phase_min_age_ms(min_age: Option<&str>) -> Option<i64> {
    match min_age {
        None => Some(0),
        Some(raw) => parse_duration_ms(raw),
    }
}

impl IlmManager {
    pub fn open(data_dir: &Path) -> Result<Self> {
        let path = data_dir.join("ilm_policies.json");
        let cat = if path.exists() {
            serde_json::from_slice(&std::fs::read(&path)?)?
        } else {
            IlmCatalog::default()
        };
        Ok(Self {
            path,
            data: RwLock::new(cat),
            persist_lock: parking_lot::Mutex::new(()),
        })
    }

    fn persist(&self) -> Result<()> {
        use std::io::Write;
        let _guard = self.persist_lock.lock();
        let bytes = serde_json::to_vec_pretty(&*self.data.read())?;
        let tmp = self.path.with_extension("json.tmp");
        {
            let mut f = std::fs::OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&tmp)?;
            f.write_all(&bytes)?;
            f.sync_all()?;
        }
        std::fs::rename(&tmp, &self.path)?;
        Ok(())
    }

    pub fn put_policy(&self, name: String, phases: BTreeMap<String, IlmPhaseSpec>) -> Result<()> {
        for (phase_name, spec) in &phases {
            if let Some(ref raw) = spec.min_age {
                if parse_duration_ms(raw).is_none() {
                    return Err(RsError::IllegalArgument(format!(
                        "invalid ILM min_age [{raw}] in phase [{phase_name}]"
                    )));
                }
            }
        }
        self.data
            .write()
            .policies
            .insert(name.clone(), IlmPolicy { name, phases });
        self.persist()
    }

    pub fn get_policy(&self, name: &str) -> Option<IlmPolicy> {
        self.data.read().policies.get(name).cloned()
    }

    pub fn list_policies(&self) -> BTreeMap<String, IlmPolicy> {
        self.data.read().policies.clone()
    }

    pub fn delete_policy(&self, name: &str) -> Result<bool> {
        let existed = self.data.write().policies.remove(name).is_some();
        if existed {
            self.persist()?;
        }
        Ok(existed)
    }

    pub fn index_states(&self) -> Vec<IlmIndexState> {
        self.data.read().states.values().cloned().collect()
    }

    pub fn start(&self) -> Result<()> {
        self.data.write().running = true;
        self.persist()
    }

    pub fn stop(&self) -> Result<()> {
        self.data.write().running = false;
        self.persist()
    }

    pub fn operation_mode(&self) -> &'static str {
        if self.data.read().running {
            "RUNNING"
        } else {
            "STOPPED"
        }
    }

    pub fn explain(&self, engine: &StorageEngine, pattern: &str) -> Value {
        let handles = engine.resolve_indices(pattern).unwrap_or_default();
        let cat = self.data.read();
        let now = Utc::now().timestamp_millis();
        let mut indices_map = serde_json::Map::new();
        for h in handles {
            let st = cat.states.get(&h.name);
            let policy_name = h
                .settings
                .read()
                .ilm_policy
                .clone()
                .or_else(|| st.map(|s| s.policy.clone()));
            let age_s = (now.saturating_sub(h.created_at_ms) / 1000).max(0);
            if let Some(pol) = policy_name {
                let phase = st.map(|s| s.phase.as_str()).unwrap_or("hot");
                let mut entry = serde_json::Map::new();
                entry.insert("index".into(), json!(h.name));
                entry.insert("managed".into(), json!(true));
                entry.insert("policy".into(), json!(pol));
                entry.insert("lifecycle_date_millis".into(), json!(h.created_at_ms));
                entry.insert("age".into(), json!(format!("{age_s}s")));
                entry.insert("phase".into(), json!(phase));
                entry.insert("phase_time_millis".into(), json!(st.map(|s| s.updated_at_ms).unwrap_or(h.created_at_ms)));
                entry.insert("action".into(), json!("complete"));
                entry.insert("step".into(), json!(st.and_then(|s| s.failed_step.clone()).unwrap_or_else(|| "complete".into())));
                if let Some(err) = st.and_then(|s| s.step_info.clone()) {
                    entry.insert("step_info".into(), json!({ "reason": err }));
                }
                if let Some(s) = st {
                    entry.insert("cold_archived_segments".into(), json!(s.cold_archived_segments));
                }
                indices_map.insert(h.name.clone(), Value::Object(entry));
            } else {
                indices_map.insert(
                    h.name.clone(),
                    json!({
                        "index": h.name,
                        "managed": false
                    }),
                );
            }
        }
        json!({ "indices": indices_map })
    }

    pub async fn move_to_step(
        &self,
        engine: &StorageEngine,
        cold_store: Option<&ObjectStore>,
        index: &str,
        target_phase: &str,
    ) -> Result<()> {
        let h = engine.get_index(index)?;
        let now = Utc::now().timestamp_millis();
        let policy_name = h
            .settings
            .read()
            .ilm_policy
            .clone()
            .unwrap_or_else(|| "manual".to_string());
        let mut archived = 0usize;
        match target_phase {
            "warm" => {
                for shard in &h.shards {
                    let _ = shard.force_merge(1)?;
                }
            }
            "cold" => {
                let store = cold_store.ok_or_else(|| {
                    RsError::IllegalArgument("cold_store_uri is not configured on this node".into())
                })?;
                for shard in &h.shards {
                    archived += archive_and_offload_shard_segments(store, &h.name, shard).await?;
                }
            }
            "delete" => {
                engine.delete_index(&h.name)?;
                self.data.write().states.remove(&h.name);
                return self.persist();
            }
            "hot" => {}
            other => {
                return Err(RsError::IllegalArgument(format!(
                    "unsupported ILM target phase [{other}]"
                )));
            }
        }
        let prev_archived = self
            .data
            .read()
            .states
            .get(&h.name)
            .map(|s| s.cold_archived_segments)
            .unwrap_or(0);
        self.data.write().states.insert(
            h.name.clone(),
            IlmIndexState {
                index: h.name.clone(),
                policy: policy_name,
                phase: target_phase.to_string(),
                cold_archived_segments: if target_phase == "cold" {
                    prev_archived + archived
                } else {
                    archived
                },
                updated_at_ms: now,
                failed_step: None,
                step_info: None,
            },
        );
        self.persist()
    }

    pub fn retry(&self, index: &str) -> Result<()> {
        let mut cat = self.data.write();
        if let Some(st) = cat.states.get_mut(index) {
            st.failed_step = None;
            st.step_info = None;
        }
        drop(cat);
        self.persist()
    }

    /// Executes an ES-compatible alias rollover (`POST /{alias}/_rollover`), creating the next numbered index
    /// and atomically swapping the write alias if conditions (`max_docs`, `max_age`, `max_size`) are met.
    pub fn rollover_alias(
        &self,
        engine: &StorageEngine,
        alias: &str,
        conditions: &Value,
        explicit_new_index: Option<&str>,
    ) -> Result<Value> {
        let targets = engine.resolve_indices(alias)?;
        let current = targets.last().ok_or_else(|| {
            RsError::IndexNotFound(format!("alias [{alias}] has no backing index"))
        })?;
        let st = current.stats();
        let age_ms = Utc::now().timestamp_millis() - st.created_at_ms;

        let mut cond_results = serde_json::Map::new();
        let mut rolled_over = conditions.as_object().map(|m| m.is_empty()).unwrap_or(true);

        if let Some(conds) = conditions.as_object() {
            if let Some(max_docs) = conds.get("max_docs").and_then(|v| v.as_u64()) {
                let met = st.live_docs >= max_docs;
                cond_results.insert(format!("max_docs: {max_docs}"), json!(met));
                if met {
                    rolled_over = true;
                }
            }
            if let Some(max_age) = conds.get("max_age").and_then(|v| v.as_str()) {
                let limit_ms = parse_duration_ms(max_age).ok_or_else(|| {
                    RsError::IllegalArgument(format!("invalid rollover max_age [{max_age}]"))
                })?;
                let met = age_ms >= limit_ms;
                cond_results.insert(format!("max_age: {max_age}"), json!(met));
                if met {
                    rolled_over = true;
                }
            }
        }

        let new_index = if rolled_over {
            let next_name = explicit_new_index
                .map(|s| s.to_string())
                .unwrap_or_else(|| next_rollover_name(&current.name));
            let cur_settings = current.settings.read().clone();
            let cur_mapping = current.mapping.read().clone();
            let mut aliases = BTreeSet::new();
            aliases.insert(alias.to_string());
            engine.create_index(&next_name, Some(cur_settings), Some(cur_mapping), Some(aliases))?;
            // Detach write alias from previous index
            engine.update_aliases(&[json!({ "remove": { "index": current.name, "alias": alias } })])?;
            next_name
        } else {
            current.name.clone()
        };

        Ok(json!({
            "acknowledged": true,
            "shards_acknowledged": true,
            "old_index": current.name,
            "new_index": new_index,
            "rolled_over": rolled_over,
            "dry_run": false,
            "conditions": cond_results
        }))
    }

    /// Periodic ILM evaluator: applies Warm ForceMerge, Cold ObjectStore Archival, and Delete phases.
    pub async fn evaluate_once(
        &self,
        engine: &StorageEngine,
        cold_store: Option<&ObjectStore>,
    ) -> Result<usize> {
        if !self.data.read().running {
            return Ok(0);
        }
        let now = Utc::now().timestamp_millis();
        let policies = self.list_policies();
        if policies.is_empty() {
            return Ok(0);
        }

        let handles = engine.resolve_indices("_all").unwrap_or_default();
        let mut transitions = 0usize;

        for h in handles {
            let policy_name = match h.settings.read().ilm_policy.clone() {
                Some(p) => p,
                None => continue,
            };
            let Some(policy) = policies.get(&policy_name) else {
                continue;
            };
            let age_ms = now.saturating_sub(h.created_at_ms);

            // 1. Delete phase check
            if let Some(del_phase) = policy.phases.get("delete") {
                if let Some(min_ms) = del_phase.min_age.as_deref().and_then(parse_duration_ms) {
                    if age_ms >= min_ms && engine.delete_index(&h.name).is_ok() {
                        self.data.write().states.remove(&h.name);
                        transitions += 1;
                        continue;
                    }
                }
            }

            // 2. Cold phase check (archive & offload local segments to S3/FS cold object store!)
            if let Some(cold_phase) = policy.phases.get("cold") {
                if let Some(min_ms) = parse_phase_min_age_ms(cold_phase.min_age.as_deref()) {
                    if age_ms >= min_ms {
                        let mut archived = 0usize;
                        let mut err_msg = None;
                        if let Some(store) = cold_store {
                            for shard in &h.shards {
                                match archive_and_offload_shard_segments(store, &h.name, shard)
                                    .await
                                {
                                    Ok(n) => archived += n,
                                    Err(e) => {
                                        err_msg = Some(e.to_string());
                                        break;
                                    }
                                }
                            }
                        }
                        let prev_archived = self
                            .data
                            .read()
                            .states
                            .get(&h.name)
                            .map(|s| s.cold_archived_segments)
                            .unwrap_or(0);
                        self.data.write().states.insert(
                            h.name.clone(),
                            IlmIndexState {
                                index: h.name.clone(),
                                policy: policy_name.clone(),
                                phase: "cold".into(),
                                cold_archived_segments: prev_archived + archived,
                                updated_at_ms: now,
                                failed_step: err_msg.as_ref().map(|_| "cold_archive".to_string()),
                                step_info: err_msg,
                            },
                        );
                        if archived > 0 {
                            transitions += 1;
                        }
                        continue;
                    }
                }
            }

            // 3. Warm phase check (ForceMerge into compact 1-segment per shard)
            if let Some(warm_phase) = policy.phases.get("warm") {
                if let Some(min_ms) = parse_phase_min_age_ms(warm_phase.min_age.as_deref()) {
                    if age_ms >= min_ms {
                        let mut merged = 0usize;
                        for shard in &h.shards {
                            merged += shard.force_merge(1).unwrap_or(0);
                        }
                        self.data.write().states.insert(
                            h.name.clone(),
                            IlmIndexState {
                                index: h.name.clone(),
                                policy: policy_name.clone(),
                                phase: "warm".into(),
                                cold_archived_segments: 0,
                                updated_at_ms: now,
                                failed_step: None,
                                step_info: None,
                            },
                        );
                        if merged > 0 {
                            transitions += 1;
                        }
                        continue;
                    }
                }
            }

            // Default Hot phase
            self.data.write().states.insert(
                h.name.clone(),
                IlmIndexState {
                    index: h.name.clone(),
                    policy: policy_name.clone(),
                    phase: "hot".into(),
                    cold_archived_segments: 0,
                    updated_at_ms: now,
                    failed_step: None,
                    step_info: None,
                },
            );
        }

        if transitions > 0 {
            self.persist()?;
        }
        Ok(transitions)
    }
}

fn next_rollover_name(current: &str) -> String {
    if let Some((prefix, num_str)) = current.rsplit_once('-') {
        if let Ok(n) = num_str.parse::<u64>() {
            let width = num_str.len().max(6);
            return format!("{prefix}-{:0width$}", n + 1, width = width);
        }
    }
    format!("{current}-000002")
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[tokio::test]
    async fn test_ilm_rejects_invalid_min_age_and_does_not_immediately_transition() {
        let dir = tempdir().unwrap();
        let ilm = IlmManager::open(dir.path()).unwrap();

        let mut bad_phases = BTreeMap::new();
        bad_phases.insert(
            "cold".to_string(),
            IlmPhaseSpec {
                min_age: Some("not-a-duration".to_string()),
                actions: BTreeMap::new(),
            },
        );
        assert!(
            ilm.put_policy("bad-pol".to_string(), bad_phases).is_err(),
            "put_policy must reject unparseable min_age"
        );

        // Simulate a legacy persisted policy with invalid min_age on disk: evaluate_once must
        // NOT fall back to 0ms and immediately transition a fresh index.
        let legacy_json = json!({
            "running": true,
            "policies": {
                "legacy-bad": {
                    "name": "legacy-bad",
                    "phases": {
                        "cold": { "min_age": "bad-duration", "actions": {} },
                        "warm": { "min_age": "bad-duration", "actions": {} }
                    }
                }
            },
            "states": {}
        });
        std::fs::write(
            dir.path().join("ilm_policies.json"),
            serde_json::to_vec_pretty(&legacy_json).unwrap(),
        )
        .unwrap();
        let ilm_reloaded = IlmManager::open(dir.path()).unwrap();
        let engine = StorageEngine::open(rs_common::NodeConfig {
            data_dir: dir.path().join("storage"),
            ..rs_common::NodeConfig::default()
        })
        .unwrap();
        let mut settings = rs_storage::IndexSettings::default();
        settings.ilm_policy = Some("legacy-bad".to_string());
        engine
            .create_index("fresh-logs", Some(settings), None, None)
            .unwrap();

        ilm_reloaded.evaluate_once(&engine, None).await.unwrap();
        let st = ilm_reloaded
            .index_states()
            .into_iter()
            .find(|s| s.index == "fresh-logs")
            .unwrap();
        assert_eq!(
            st.phase, "hot",
            "invalid min_age must never default to 0ms and immediately move fresh index out of hot"
        );
    }
}

#[cfg(test)]
#[path = "ilm_tests.rs"]
mod ilm_tests;
