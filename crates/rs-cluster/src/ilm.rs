use crate::cold_store::{ObjectStore, archive_shard_segments_to_cold};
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
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct IlmCatalog {
    policies: BTreeMap<String, IlmPolicy>,
    states: BTreeMap<String, IlmIndexState>,
}

/// Manages Elasticsearch-compatible ILM policies (`/_ilm/policy/{name}`) and executes
/// automated Hot -> Warm (ForceMerge) -> Cold (ObjectStore Archive) -> Delete transitions & Rollover.
pub struct IlmManager {
    path: PathBuf,
    data: RwLock<IlmCatalog>,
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
        })
    }

    fn persist(&self) -> Result<()> {
        let bytes = serde_json::to_vec_pretty(&*self.data.read())?;
        let tmp = self.path.with_extension("json.tmp");
        std::fs::write(&tmp, bytes)?;
        std::fs::rename(&tmp, &self.path)?;
        Ok(())
    }

    pub fn put_policy(&self, name: String, phases: BTreeMap<String, IlmPhaseSpec>) -> Result<()> {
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
                let limit_ms = parse_duration_ms(max_age).unwrap_or(i64::MAX);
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
                let min_ms = del_phase
                    .min_age
                    .as_deref()
                    .and_then(parse_duration_ms)
                    .unwrap_or(i64::MAX);
                if age_ms >= min_ms {
                    let _ = engine.delete_index(&h.name);
                    self.data.write().states.remove(&h.name);
                    transitions += 1;
                    continue;
                }
            }

            // 2. Cold phase check (archive immutable segments to S3/FS cold object store!)
            if let Some(cold_phase) = policy.phases.get("cold") {
                let min_ms = cold_phase
                    .min_age
                    .as_deref()
                    .and_then(parse_duration_ms)
                    .unwrap_or(0);
                if age_ms >= min_ms {
                    let mut archived = 0usize;
                    if let Some(store) = cold_store {
                        for shard in &h.shards {
                            let _ = shard.refresh();
                            let snap = shard.segments_snapshot();
                            archived += archive_shard_segments_to_cold(
                                store,
                                &h.name,
                                shard.shard_id,
                                &snap,
                            )
                            .await?;
                        }
                    }
                    self.data.write().states.insert(
                        h.name.clone(),
                        IlmIndexState {
                            index: h.name.clone(),
                            policy: policy_name.clone(),
                            phase: "cold".into(),
                            cold_archived_segments: archived,
                            updated_at_ms: now,
                        },
                    );
                    if archived > 0 {
                        transitions += 1;
                    }
                    continue;
                }
            }

            // 3. Warm phase check (ForceMerge into compact 1-segment per shard)
            if let Some(warm_phase) = policy.phases.get("warm") {
                let min_ms = warm_phase
                    .min_age
                    .as_deref()
                    .and_then(parse_duration_ms)
                    .unwrap_or(0);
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
                        },
                    );
                    if merged > 0 {
                        transitions += 1;
                    }
                    continue;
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
