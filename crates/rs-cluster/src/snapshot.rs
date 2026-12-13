use crate::cold_store::ObjectStore;
use chrono::Utc;
use parking_lot::{Mutex, RwLock};
use regex::RegexBuilder;
use rs_common::{Result, RsError};
use rs_storage::{BulkAction, IndexMetadata, ShardWriteRequest, StorageEngine, WriteOpType};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::OpenOptions;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

/// Hard cap on uncompressed snapshot index bundle size (512 MiB) to defend against zstd bombs.
const MAX_SNAPSHOT_UNCOMPRESSED_BYTES: u64 = 512 * 1024 * 1024;

fn validate_snapshot_ident(kind: &str, name: &str) -> Result<()> {
    if name.is_empty()
        || name.len() > 128
        || name == "."
        || name == ".."
        || name.contains("..")
        || !name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
    {
        return Err(RsError::IllegalArgument(format!(
            "invalid {kind} name [{name}]: only [a-zA-Z0-9._-] without '..' are allowed"
        )));
    }
    Ok(())
}

#[derive(Clone, Serialize, Deserialize)]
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

impl std::fmt::Debug for SnapshotRepoSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SnapshotRepoSpec")
            .field("name", &self.name)
            .field("repo_type", &self.repo_type)
            .field("location", &self.location)
            .field("endpoint", &self.endpoint)
            .field("region", &self.region)
            .field("access_key", &self.access_key.as_ref().map(|_| "<redacted>"))
            .field("secret_key", &self.secret_key.as_ref().map(|_| "<redacted>"))
            .finish()
    }
}

impl SnapshotRepoSpec {
    /// Returns a copy safe for external API/UI serialization with credentials redacted.
    pub fn redacted(&self) -> Self {
        let mut copy = self.clone();
        if copy.secret_key.as_deref().is_some_and(|s| !s.is_empty()) {
            copy.secret_key = Some("***".into());
        }
        if copy.access_key.as_deref().is_some_and(|s| !s.is_empty()) {
            copy.access_key = Some("***".into());
        }
        copy
    }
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
    persist_lock: Mutex<()>,
}

impl SnapshotManager {
    pub fn open(data_dir: &Path) -> Result<Self> {
        let path = data_dir.join("snapshots_meta.json");
        let cat = if path.exists() {
            serde_json::from_slice(&std::fs::read(&path)?)
                .map_err(|e| RsError::CorruptData(format!("snapshots_meta.json corrupt: {e}")))?
        } else {
            SnapshotCatalog::default()
        };
        Ok(Self {
            path,
            data: RwLock::new(cat),
            persist_lock: Mutex::new(()),
        })
    }

    fn persist(&self) -> Result<()> {
        let _guard = self.persist_lock.lock();
        let bytes = serde_json::to_vec_pretty(&*self.data.read())?;
        let tmp = self.path.with_extension("json.tmp");
        {
            let mut f = OpenOptions::new()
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

    pub fn put_repository(&self, spec: SnapshotRepoSpec) -> Result<()> {
        validate_snapshot_ident("repository", &spec.name)?;
        // Validate backend immediately
        let _ = build_repo_store(&spec)?;
        self.data.write().repos.insert(spec.name.clone(), spec);
        self.persist()
    }

    /// Returns all registered repositories with S3 credentials redacted.
    pub fn list_repositories(&self) -> BTreeMap<String, SnapshotRepoSpec> {
        self.data
            .read()
            .repos
            .iter()
            .map(|(k, v)| (k.clone(), v.redacted()))
            .collect()
    }

    pub fn delete_repository(&self, name: &str) -> Result<bool> {
        let existed = {
            let mut guard = self.data.write();
            let removed = guard.repos.remove(name).is_some();
            if removed {
                guard.snapshots.retain(|_, rec| rec.repo != name);
            }
            removed
        };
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
        validate_snapshot_ident("repository", repo_name)?;
        validate_snapshot_ident("snapshot", snap_name)?;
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
        validate_snapshot_ident("repository", repo_name)?;
        validate_snapshot_ident("snapshot", snap_name)?;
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
        let record: SnapshotRecord = serde_json::from_slice(&manifest_bytes)
            .map_err(|e| RsError::CorruptData(format!("snapshot manifest corrupt: {e}")))?;

        let rename_re = match rename_pattern {
            Some(pat) => {
                if pat.len() > 256 {
                    return Err(RsError::IllegalArgument(
                        "rename_pattern exceeds maximum length of 256 characters".into(),
                    ));
                }
                Some(
                    RegexBuilder::new(pat)
                        .size_limit(1 << 20)
                        .build()
                        .map_err(|e| {
                            RsError::IllegalArgument(format!("invalid rename_pattern: {e}"))
                        })?,
                )
            }
            None => None,
        };

        let mut restored_indices = Vec::new();
        let mut restored_docs = 0usize;
        let mut failed_docs = 0usize;

        for orig_idx in &record.indices {
            let key = format!("snapshots/{snap_name}/{orig_idx}.snap.zst");
            let compressed = store.get(&key).await?;
            let decoder = zstd::stream::Decoder::new(compressed.as_slice())
                .map_err(|e| RsError::CorruptData(format!("snapshot decoder init: {e}")))?;
            let mut raw = Vec::new();
            decoder
                .take(MAX_SNAPSHOT_UNCOMPRESSED_BYTES + 1)
                .read_to_end(&mut raw)
                .map_err(|e| RsError::CorruptData(format!("snapshot decode: {e}")))?;
            if raw.len() as u64 > MAX_SNAPSHOT_UNCOMPRESSED_BYTES {
                return Err(RsError::CorruptData(
                    "snapshot uncompressed payload exceeds safety limit".into(),
                ));
            }
            let bundle: SnapshotIndexBundle = serde_json::from_slice(&raw)
                .map_err(|e| RsError::CorruptData(format!("snapshot deserialize: {e}")))?;

            let target_idx = match (&rename_re, rename_replacement) {
                (Some(re), Some(rep)) => re.replace(orig_idx, rep).to_string(),
                _ => orig_idx.clone(),
            };
            let restored_aliases = if target_idx != *orig_idx {
                BTreeSet::new()
            } else {
                bundle.metadata.aliases
            };

            if !engine.index_exists(&target_idx) {
                engine.create_index(
                    &target_idx,
                    Some(bundle.metadata.settings),
                    Some(bundle.metadata.mapping),
                    Some(restored_aliases),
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
            let results = engine.bulk(actions, true)?;
            for item in &results {
                if item.outcome.is_ok() {
                    restored_docs += 1;
                } else {
                    failed_docs += 1;
                }
            }
            restored_indices.push(target_idx);
        }

        Ok(json!({
            "snapshot": {
                "snapshot": snap_name,
                "indices": restored_indices,
                "restored_docs": restored_docs,
                "failed_docs": failed_docs,
                "shards": {
                    "total": restored_indices.len(),
                    "failed": if failed_docs > 0 { 1 } else { 0 },
                    "successful": if failed_docs > 0 { restored_indices.len().saturating_sub(1) } else { restored_indices.len() }
                }
            }
        }))
    }

    pub async fn delete_snapshot(&self, repo_name: &str, snap_name: &str) -> Result<bool> {
        validate_snapshot_ident("repository", repo_name)?;
        validate_snapshot_ident("snapshot", snap_name)?;
        let (repo_opt, removed_rec) = {
            let mut guard = self.data.write();
            let repo = guard.repos.get(repo_name).cloned();
            let rec = guard.snapshots.remove(&format!("{repo_name}/{snap_name}"));
            (repo, rec)
        };
        let Some(rec) = removed_rec else {
            return Ok(false);
        };
        if let Some(repo) = repo_opt {
            if let Ok(store) = build_repo_store(&repo) {
                for idx in &rec.indices {
                    let _ = store
                        .delete(&format!("snapshots/{snap_name}/{idx}.snap.zst"))
                        .await;
                }
                let _ = store
                    .delete(&format!("snapshots/{snap_name}/manifest.json"))
                    .await;
            }
        }
        self.persist()?;
        Ok(true)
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

#[cfg(test)]
mod tests {
    use super::*;
    use rs_common::NodeConfig;
    use tempfile::tempdir;

    #[tokio::test]
    async fn test_snapshot_redacts_secrets_blocks_traversal_and_deletes_backing_objects() {
        let dir = tempdir().unwrap();
        let repo_dir = dir.path().join("repo");
        let mgr = SnapshotManager::open(dir.path()).unwrap();

        // 1. S3 repo secret_key must be redacted in list_repositories()
        mgr.put_repository(SnapshotRepoSpec {
            name: "s3_repo".into(),
            repo_type: "s3".into(),
            location: "my-bucket/snaps".into(),
            endpoint: Some("https://s3.us-east-1.amazonaws.com".into()),
            region: Some("us-east-1".into()),
            access_key: Some("AKIA_TEST".into()),
            secret_key: Some("PLAIN_SECRET_LEAK".into()),
        })
        .unwrap();
        let listed = mgr.list_repositories();
        let s3_json = serde_json::to_string(&listed["s3_repo"]).unwrap();
        assert!(!s3_json.contains("PLAIN_SECRET_LEAK"));

        // 2. FS repo + traversal snapshot name rejected + delete_snapshot removes backing files
        mgr.put_repository(SnapshotRepoSpec {
            name: "fs_repo".into(),
            repo_type: "fs".into(),
            location: repo_dir.to_string_lossy().to_string(),
            endpoint: None,
            region: None,
            access_key: None,
            secret_key: None,
        })
        .unwrap();
        let cfg = NodeConfig {
            data_dir: dir.path().join("data"),
            ..Default::default()
        };
        let engine = StorageEngine::open(cfg).unwrap();
        engine
            .index_doc("idx1", "1".into(), br#"{"a":1}"#.to_vec(), None, WriteOpType::Index, None, None, true)
            .unwrap();

        assert!(
            mgr.create_snapshot(&engine, "fs_repo", "../escape", None)
                .await
                .is_err()
        );
        let rec = mgr
            .create_snapshot(&engine, "fs_repo", "snap_1", None)
            .await
            .unwrap();
        assert_eq!(rec.total_docs, 1);
        let manifest_path = repo_dir.join("snapshots/snap_1/manifest.json");
        let idx_snap_path = repo_dir.join("snapshots/snap_1/idx1.snap.zst");
        assert!(manifest_path.exists());
        assert!(idx_snap_path.exists());

        assert!(mgr.delete_snapshot("fs_repo", "snap_1").await.unwrap());
        assert!(!manifest_path.exists());
        assert!(!idx_snap_path.exists());
    }
}

#[cfg(test)]
#[path = "snapshot_tests.rs"]
mod snapshot_tests;
