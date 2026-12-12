use crate::cold_store::ObjectStore;
use chrono::Utc;
use parking_lot::RwLock;
use regex::Regex;
use rs_common::{Result, RsError};
use rs_storage::{BulkAction, IndexMetadata, ShardWriteRequest, StorageEngine, WriteOpType};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SnapshotRepoSpec {
    pub name: String,
    pub repo_type: String, // "fs" | "s3"
    pub location: String,
    #[serde(default)]
    pub endpoint: Option<String>,
    #[serde(default)]
    pub region: Option<String>,
    #[serde(default)]
    pub access_key: Option<String>,
    #[serde(default)]
    pub secret_key: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SnapshotRecord {
    pub repo: String,
    pub snapshot: String,
    pub state: String, // "SUCCESS" | "FAILED"
    pub start_time_ms: i64,
    pub end_time_ms: i64,
    pub indices: Vec<String>,
    pub total_docs: u64,
}

#[derive(Debug, Serialize, Deserialize)]
struct SnapshotIndexBundle {
    metadata: IndexMetadata,
    /// All live documents `(id, source_bytes)` backed up cleanly across segments.
    docs: Vec<(String, Vec<u8>)>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct SnapshotCatalog {
    repos: BTreeMap<String, SnapshotRepoSpec>,
    snapshots: BTreeMap<String, SnapshotRecord>, // key = "{repo}/{snapshot}"
}

/// Elasticsearch-compatible `_snapshot` Repository, Backup, and Restore manager (supports FS and S3).
pub struct SnapshotManager {
    path: PathBuf,
    data: RwLock<SnapshotCatalog>,
}

impl SnapshotManager {
    pub fn open(data_dir: &Path) -> Result<Self> {
        let path = data_dir.join("snapshots_meta.json");
        let cat = if path.exists() {
            serde_json::from_slice(&std::fs::read(&path)?)?
        } else {
            SnapshotCatalog::default()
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

    pub fn put_repository(&self, spec: SnapshotRepoSpec) -> Result<()> {
        // Validate backend immediately
        let _ = build_repo_store(&spec)?;
        self.data.write().repos.insert(spec.name.clone(), spec);
        self.persist()
    }

    pub fn list_repositories(&self) -> BTreeMap<String, SnapshotRepoSpec> {
        self.data.read().repos.clone()
    }

    pub fn delete_repository(&self, name: &str) -> Result<bool> {
        let existed = self.data.write().repos.remove(name).is_some();
        if existed {
            self.persist()?;
        }
        Ok(existed)
    }

    pub fn list_snapshots(&self, repo: Option<&str>) -> Vec<SnapshotRecord> {
        self.data
            .read()
            .snapshots
            .values()
            .filter(|s| repo.map(|r| s.repo == r).unwrap_or(true))
            .cloned()
            .collect()
    }

    pub async fn create_snapshot(
        &self,
        engine: &StorageEngine,
        repo_name: &str,
        snap_name: &str,
        indices_pattern: Option<&str>,
    ) -> Result<SnapshotRecord> {
        let repo = self
            .data
            .read()
            .repos
            .get(repo_name)
            .cloned()
            .ok_or_else(|| {
                RsError::IllegalArgument(format!("snapshot repository [{repo_name}] not found"))
            })?;
        let store = build_repo_store(&repo)?;
        let start = Utc::now().timestamp_millis();

        let pattern = indices_pattern.unwrap_or("_all");
        let _ = engine.refresh_indices(Some(pattern));
        let handles = engine.resolve_indices(pattern)?;

        let mut snap_indices = Vec::with_capacity(handles.len());
        let mut total_docs = 0u64;

        for h in handles {
            let mut docs = Vec::new();
            for shard in &h.shards {
                for seg in shard.segments_snapshot().iter() {
                    let del = seg.deleted_bitmap_clone();
                    for doc_id in 0..seg.doc_count {
                        if del.contains(doc_id) {
                            continue;
                        }
                        if let Some(id) = seg.doc_id_str(doc_id) {
                            let src = seg.doc_source_bytes(doc_id)?;
                            docs.push((id.to_string(), src));
                        }
                    }
                }
            }
            total_docs += docs.len() as u64;
            let bundle = SnapshotIndexBundle {
                metadata: IndexMetadata {
                    name: h.name.clone(),
                    uuid: h.uuid.clone(),
                    created_at_ms: h.created_at_ms,
                    settings: h.settings.read().clone(),
                    mapping: h.mapping.read().clone(),
                    aliases: h.aliases.read().clone(),
                },
                docs,
            };
            let raw = serde_json::to_vec(&bundle)
                .map_err(|e| RsError::Internal(format!("snapshot serialize: {e}")))?;
            let compressed = zstd::bulk::compress(&raw, 3)
                .map_err(|e| RsError::Internal(format!("snapshot zstd: {e}")))?;
            let key = format!("snapshots/{snap_name}/{}.snap.zst", h.name);
            store.put(&key, compressed).await?;
            snap_indices.push(h.name.clone());
        }

        let record = SnapshotRecord {
            repo: repo_name.to_string(),
            snapshot: snap_name.to_string(),
            state: "SUCCESS".into(),
            start_time_ms: start,
            end_time_ms: Utc::now().timestamp_millis(),
            indices: snap_indices,
            total_docs,
        };
        store
            .put(
                &format!("snapshots/{snap_name}/manifest.json"),
                serde_json::to_vec_pretty(&record)?,
            )
            .await?;

        self.data
            .write()
            .snapshots
            .insert(format!("{repo_name}/{snap_name}"), record.clone());
        self.persist()?;
        Ok(record)
    }

    pub async fn restore_snapshot(
        &self,
        engine: &StorageEngine,
        repo_name: &str,
        snap_name: &str,
        rename_pattern: Option<&str>,
        rename_replacement: Option<&str>,
    ) -> Result<Value> {
        let repo = self
            .data
            .read()
            .repos
            .get(repo_name)
            .cloned()
            .ok_or_else(|| {
                RsError::IllegalArgument(format!("snapshot repository [{repo_name}] not found"))
            })?;
        let store = build_repo_store(&repo)?;
        let manifest_bytes = store
            .get(&format!("snapshots/{snap_name}/manifest.json"))
            .await?;
        let record: SnapshotRecord = serde_json::from_slice(&manifest_bytes)?;

        let rename_re = match rename_pattern {
            Some(pat) => Some(
                Regex::new(pat)
                    .map_err(|e| RsError::IllegalArgument(format!("invalid rename_pattern: {e}")))?,
            ),
            None => None,
        };

        let mut restored_indices = Vec::new();
        let mut restored_docs = 0usize;

        for orig_idx in &record.indices {
            let key = format!("snapshots/{snap_name}/{orig_idx}.snap.zst");
            let compressed = store.get(&key).await?;
            let raw = zstd::stream::decode_all(compressed.as_slice())
                .map_err(|e| RsError::CorruptData(format!("snapshot decode: {e}")))?;
            let bundle: SnapshotIndexBundle = serde_json::from_slice(&raw)
                .map_err(|e| RsError::CorruptData(format!("snapshot deserialize: {e}")))?;

            let target_idx = match (&rename_re, rename_replacement) {
                (Some(re), Some(rep)) => re.replace(orig_idx, rep).to_string(),
                _ => orig_idx.clone(),
            };

            if !engine.index_exists(&target_idx) {
                engine.create_index(
                    &target_idx,
                    Some(bundle.metadata.settings),
                    Some(bundle.metadata.mapping),
                    Some(bundle.metadata.aliases),
                )?;
            }

            let actions: Vec<BulkAction> = bundle
                .docs
                .into_iter()
                .map(|(id, source)| BulkAction {
                    index: target_idx.clone(),
                    id: id.clone(),
                    routing: None,
                    request: ShardWriteRequest::Put {
                        id,
                        source,
                        op_type: WriteOpType::Index,
                        if_seq_no: None,
                        if_primary_term: None,
                    },
                })
                .collect();
            restored_docs += actions.len();
            engine.bulk(actions, true)?;
            restored_indices.push(target_idx);
        }

        Ok(json!({
            "snapshot": {
                "snapshot": snap_name,
                "indices": restored_indices,
                "restored_docs": restored_docs,
                "shards": { "total": restored_indices.len(), "failed": 0, "successful": restored_indices.len() }
            }
        }))
    }

    pub async fn delete_snapshot(&self, repo_name: &str, snap_name: &str) -> Result<bool> {
        let existed = self
            .data
            .write()
            .snapshots
            .remove(&format!("{repo_name}/{snap_name}"))
            .is_some();
        if existed {
            self.persist()?;
        }
        Ok(existed)
    }
}

fn build_repo_store(spec: &SnapshotRepoSpec) -> Result<ObjectStore> {
    let uri = if spec.repo_type.eq_ignore_ascii_case("s3") {
        if spec.location.starts_with("s3://") {
            spec.location.clone()
        } else {
            format!("s3://{}", spec.location)
        }
    } else if spec.location.starts_with("fs://") {
        spec.location.clone()
    } else {
        format!("fs://{}", spec.location)
    };
    ObjectStore::from_uri(
        &uri,
        spec.endpoint.as_deref(),
        spec.region.as_deref(),
        spec.access_key.as_deref(),
        spec.secret_key.as_deref(),
    )
}
