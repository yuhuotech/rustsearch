use crate::segment::{
    DocMeta, SegmentReader, StagedDoc, build_segment_with_analysis,
};
use crate::wal::{Wal, WalOp};
use arc_swap::ArcSwap;
use dashmap::DashMap;
use hashbrown::HashMap;
use parking_lot::{Mutex, RwLock};
use rs_common::{
    DocId, PrimaryTerm, Result, RsError, SegmentId, SeqNo, ShardId, WalSyncMode,
};
use rs_schema::{
    AnalysisSettings, IndexMapping, ScriptOp, ScriptSpec, execute_doc_script_with_op,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// Abstraction allowing `rs-storage` shards to transparently hydrate cold-archived `.rseg` segments
/// through `rs-cluster`'s `ColdSegmentCache` + `ObjectStore` without cyclic crate dependencies.
pub trait ColdSegmentFetcher: Send + Sync {
    fn fetch_segment(&self, remote_key: &str) -> Result<Vec<u8>>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteOpType {
    Index,
    Create,
}

#[derive(Debug, Clone)]
pub enum ShardWriteRequest {
    Put {
        id: String,
        source: Vec<u8>,
        op_type: WriteOpType,
        if_seq_no: Option<SeqNo>,
        if_primary_term: Option<PrimaryTerm>,
    },
    Delete {
        id: String,
        if_seq_no: Option<SeqNo>,
        if_primary_term: Option<PrimaryTerm>,
    },
    Update {
        id: String,
        doc_patch: Value,
        doc_as_upsert: bool,
        if_seq_no: Option<SeqNo>,
        if_primary_term: Option<PrimaryTerm>,
    },
    ScriptUpdate {
        id: String,
        script: ScriptSpec,
        upsert: Option<Value>,
        if_seq_no: Option<SeqNo>,
        if_primary_term: Option<PrimaryTerm>,
    },
}

#[derive(Debug, Clone)]
pub struct WriteOutcome {
    pub id: String,
    pub version: u64,
    pub seq_no: SeqNo,
    pub primary_term: PrimaryTerm,
    pub result: &'static str, // "created" | "updated" | "deleted" | "not_found"
}

#[derive(Debug, Clone)]
pub struct RetrievedDoc {
    pub id: String,
    pub meta: DocMeta,
    pub source: Vec<u8>,
}

#[derive(Debug, Clone, Copy)]
enum DocLocation {
    /// Lives in active MemTable (index into memtable vec).
    MemTable {
        wal_gen: u64,
        slot: usize,
        meta: DocMeta,
    },
    /// Lives in an in-flight flushing batch.
    Flushing {
        wal_gen: u64,
        meta: DocMeta,
    },
    /// Lives in an immutable `.rseg` segment.
    Segment {
        segment_id: SegmentId,
        doc_id: DocId,
        meta: DocMeta,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ShardManifest {
    checkpoint_seq_no: SeqNo,
    primary_term: PrimaryTerm,
    next_segment_id: SegmentId,
    next_wal_gen: u64,
    active_segments: Vec<SegmentId>,
    #[serde(default)]
    cold_segments: BTreeMap<SegmentId, String>,
}

struct WriteState {
    wal_gen: u64,
    wal_path: PathBuf,
    wal: Wal,
    mem_docs: Vec<StagedDoc>,
    /// Tracks latest slot in `mem_docs` for deduping updates to the same `_id` within one batch/memtable.
    mem_live_slots: HashMap<String, usize>,
    mem_bytes: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShardStats {
    pub shard_id: ShardId,
    pub live_docs: u64,
    pub deleted_docs: u64,
    pub memtable_docs: u64,
    pub segment_count: usize,
    pub disk_size_bytes: u64,
    pub primary_term: PrimaryTerm,
    pub max_seq_no: SeqNo,
}

pub struct Shard {
    pub index_name: String,
    pub shard_id: ShardId,
    dir: PathBuf,
    mapping: Arc<RwLock<IndexMapping>>,
    analysis: Arc<RwLock<AnalysisSettings>>,
    sync_mode: WalSyncMode,
    flush_docs_threshold: usize,
    flush_bytes_threshold: usize,
    write_state: Mutex<WriteState>,
    flushing_docs: RwLock<Option<(u64, HashMap<String, StagedDoc>)>>,
    flush_lock: Mutex<()>,
    segments: ArcSwap<Vec<Arc<SegmentReader>>>,
    cold_segments: RwLock<BTreeMap<SegmentId, String>>,
    cold_fetcher: RwLock<Option<Arc<dyn ColdSegmentFetcher>>>,
    primary_index: DashMap<String, DocLocation>,
    next_seq_no: AtomicU64,
    primary_term: AtomicU64,
    next_segment_id: AtomicU64,
    checkpoint_seq_no: AtomicU64,
}

impl Shard {
    pub fn open(
        index_name: String,
        shard_id: ShardId,
        dir: PathBuf,
        mapping: Arc<RwLock<IndexMapping>>,
        sync_mode: WalSyncMode,
        flush_docs_threshold: usize,
        flush_bytes_threshold: usize,
    ) -> Result<Self> {
        Self::open_with_analysis(
            index_name,
            shard_id,
            dir,
            mapping,
            Arc::new(RwLock::new(AnalysisSettings::default())),
            sync_mode,
            flush_docs_threshold,
            flush_bytes_threshold,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn open_with_analysis(
        index_name: String,
        shard_id: ShardId,
        dir: PathBuf,
        mapping: Arc<RwLock<IndexMapping>>,
        analysis: Arc<RwLock<AnalysisSettings>>,
        sync_mode: WalSyncMode,
        flush_docs_threshold: usize,
        flush_bytes_threshold: usize,
    ) -> Result<Self> {
        std::fs::create_dir_all(&dir)?;
        let manifest_path = dir.join("manifest.json");
        let manifest = if manifest_path.exists() {
            let bytes = std::fs::read(&manifest_path)?;
            serde_json::from_slice::<ShardManifest>(&bytes)?
        } else {
            ShardManifest {
                checkpoint_seq_no: 0,
                primary_term: 1,
                next_segment_id: 1,
                next_wal_gen: 1,
                active_segments: Vec::new(),
                cold_segments: BTreeMap::new(),
            }
        };

        // Load immutable segments referenced by manifest and rebuild primary_index.
        let mut loaded_segments = Vec::with_capacity(manifest.active_segments.len());
        let primary_index: DashMap<String, DocLocation> = DashMap::new();
        let mut max_seq = manifest.checkpoint_seq_no;

        for &seg_id in &manifest.active_segments {
            let seg_path = segment_file_path(&dir, seg_id);
            if !seg_path.exists() {
                if manifest.cold_segments.contains_key(&seg_id) {
                    // Cold-archived segment: will be hydrated lazily via `cold_fetcher` on query/get.
                    continue;
                }
                return Err(RsError::CorruptData(format!(
                    "manifest references missing segment {}",
                    seg_path.display()
                )));
            }
            let reader = Arc::new(SegmentReader::open(&seg_path)?);
            let del_bm = reader.deleted_bitmap_clone();
            for doc_id in 0..reader.doc_count {
                if del_bm.contains(doc_id) {
                    continue;
                }
                if let (Some(id), Some(meta)) = (reader.doc_id_str(doc_id), reader.doc_meta(doc_id)) {
                    max_seq = max_seq.max(meta.seq_no);
                    primary_index.insert(
                        id.to_string(),
                        DocLocation::Segment {
                            segment_id: seg_id,
                            doc_id,
                            meta,
                        },
                    );
                }
            }
            loaded_segments.push(reader);
        }

        // Discover and replay all WAL generations in ascending order.
        let mut wal_files: Vec<(u64, PathBuf)> = Vec::new();
        for entry in std::fs::read_dir(&dir)? {
            let entry = entry?;
            let fname = entry.file_name();
            let Some(name_str) = fname.to_str() else { continue };
            if let Some(hex) = name_str
                .strip_prefix("wal_")
                .and_then(|s| s.strip_suffix(".log"))
            {
                if let Ok(gen_id) = u64::from_str_radix(hex, 16) {
                    wal_files.push((gen_id, entry.path()));
                }
            }
        }
        wal_files.sort_by_key(|(g, _)| *g);

        let mut recovered_ops = Vec::new();
        let mut highest_wal_gen = manifest.next_wal_gen;
        for (gen_id, path) in &wal_files {
            highest_wal_gen = highest_wal_gen.max(*gen_id);
            let (_w, ops) = Wal::open(path, sync_mode)?;
            for op in ops {
                if op.seq_no() > manifest.checkpoint_seq_no {
                    max_seq = max_seq.max(op.seq_no());
                    recovered_ops.push(op);
                }
            }
        }

        // Open fresh WAL generation for subsequent writes.
        let active_wal_gen = highest_wal_gen + 1;
        let active_wal_path = wal_file_path(&dir, active_wal_gen);
        let (active_wal, _) = Wal::open(&active_wal_path, sync_mode)?;

        let shard = Self {
            index_name,
            shard_id,
            dir,
            mapping,
            analysis,
            sync_mode,
            flush_docs_threshold,
            flush_bytes_threshold,
            write_state: Mutex::new(WriteState {
                wal_gen: active_wal_gen,
                wal_path: active_wal_path,
                wal: active_wal,
                mem_docs: Vec::new(),
                mem_live_slots: HashMap::new(),
                mem_bytes: 0,
            }),
            flushing_docs: RwLock::new(None),
            flush_lock: Mutex::new(()),
            segments: ArcSwap::from_pointee(loaded_segments),
            cold_segments: RwLock::new(manifest.cold_segments),
            cold_fetcher: RwLock::new(None),
            primary_index,
            next_seq_no: AtomicU64::new(max_seq + 1),
            primary_term: AtomicU64::new(manifest.primary_term.max(1)),
            next_segment_id: AtomicU64::new(manifest.next_segment_id.max(1)),
            checkpoint_seq_no: AtomicU64::new(manifest.checkpoint_seq_no),
        };

        // Replay recovered WAL operations into MemTable, then immediately flush them to durable `.rseg`.
        if !recovered_ops.is_empty() {
            tracing::info!(
                index = %shard.index_name,
                shard = shard.shard_id,
                ops = recovered_ops.len(),
                "replaying uncommitted WAL operations"
            );
            shard.replay_ops(recovered_ops)?;
            shard.refresh()?;
        }

        // Clean up any obsolete old WAL files left before active_wal_gen.
        for (gen_id, path) in wal_files {
            if gen_id < active_wal_gen {
                let _ = std::fs::remove_file(path);
            }
        }

        Ok(shard)
    }

    fn replay_ops(&self, ops: Vec<WalOp>) -> Result<()> {
        let mut ws = self.write_state.lock();
        let segs = self.segments.load();

        for op in ops {
            match op {
                WalOp::Put {
                    id,
                    seq_no,
                    primary_term,
                    version,
                    source,
                } => {
                    let val: Value = serde_json::from_slice(&source)?;
                    let (extracted, patch) = {
                        let m = self.mapping.read();
                        let a = self.analysis.read();
                        m.extract_document_with_analysis(&val, Some(&a))?
                    };
                    if let Some(p) = patch {
                        let _ = self.mapping.write().merge_mapping(&p);
                    }
                    let meta = DocMeta {
                        seq_no,
                        primary_term,
                        version,
                    };
                    self.mark_previous_deleted_in_segs(&id, &segs);
                    let slot = ws.mem_docs.len();
                    ws.mem_bytes += source.len() + id.len() + 64;
                    ws.mem_docs.push(StagedDoc {
                        id: id.clone(),
                        meta,
                        source,
                        extracted,
                    });
                    ws.mem_live_slots.insert(id.clone(), slot);
                    self.primary_index.insert(
                        id,
                        DocLocation::MemTable {
                            wal_gen: ws.wal_gen,
                            slot,
                            meta,
                        },
                    );
                }
                WalOp::Delete { id, .. } => {
                    self.mark_previous_deleted_in_segs(&id, &segs);
                    ws.mem_live_slots.remove(&id);
                    self.primary_index.remove(&id);
                }
            }
        }
        Ok(())
    }

    fn mark_previous_deleted_in_segs(&self, id: &str, segs: &[Arc<SegmentReader>]) {
        if let Some(loc) = self.primary_index.get(id) {
            if let DocLocation::Segment {
                segment_id, doc_id, ..
            } = *loc
            {
                if let Some(seg) = segs.iter().find(|s| s.segment_id == segment_id) {
                    seg.mark_deleted(doc_id);
                }
            }
        }
    }

    /// Applies a batch of write requests atomically on this shard using a single WAL group commit.
    /// Returns outcomes and a boolean indicating whether dynamic mapping changed.
    pub fn apply_batch(
        &self,
        requests: Vec<ShardWriteRequest>,
    ) -> Result<(Vec<Result<WriteOutcome>>, bool)> {
        if requests.is_empty() {
            return Ok((Vec::new(), false));
        }

        let mut mapping_changed = false;
        let mut outcomes: Vec<Result<WriteOutcome>> = Vec::with_capacity(requests.len());
        let mut wal_ops: Vec<WalOp> = Vec::with_capacity(requests.len());
        let mut pending_puts: Vec<(String, StagedDoc)> = Vec::new();
        let mut pending_deletes: Vec<String> = Vec::new();

        let needs_flush;
        {
            let mut ws = self.write_state.lock();
            let segs = self.segments.load();
            let term = self.primary_term.load(Ordering::Relaxed);

            // Overlay map to see prior mutations within the same batch (e.g. create then update).
            let mut batch_latest: HashMap<String, Option<(DocMeta, Vec<u8>)>> = HashMap::new();

            for req in requests {
                match req {
                    ShardWriteRequest::Put {
                        id,
                        source,
                        op_type,
                        if_seq_no,
                        if_primary_term,
                    } => {
                        let existing_meta = self.lookup_meta_locked(&id, &batch_latest);
                        if op_type == WriteOpType::Create && existing_meta.is_some() {
                            outcomes.push(Err(RsError::VersionConflict {
                                id,
                                reason: "document already exists".into(),
                            }));
                            continue;
                        }
                        if let Err(e) = check_occ(&id, existing_meta, if_seq_no, if_primary_term) {
                            outcomes.push(Err(e));
                            continue;
                        }
                        let val: Value = match serde_json::from_slice(&source) {
                            Ok(v) => v,
                            Err(e) => {
                                outcomes.push(Err(RsError::MapperParsing(format!(
                                    "invalid document JSON: {e}"
                                ))));
                                continue;
                            }
                        };
                        let extracted = {
                            let m = self.mapping.read();
                            let a = self.analysis.read();
                            match m.extract_document_with_analysis(&val, Some(&a)) {
                                Ok((ext, patch)) => {
                                    drop(m);
                                    if let Some(p) = patch {
                                        if let Err(e) = self.mapping.write().merge_mapping(&p) {
                                            outcomes.push(Err(e));
                                            continue;
                                        }
                                        mapping_changed = true;
                                    }
                                    ext
                                }
                                Err(e) => {
                                    outcomes.push(Err(e));
                                    continue;
                                }
                            }
                        };

                        let seq_no = self.next_seq_no.fetch_add(1, Ordering::Relaxed);
                        let version = existing_meta.map(|m| m.version + 1).unwrap_or(1);
                        let result_str = if existing_meta.is_some() {
                            "updated"
                        } else {
                            "created"
                        };
                        let meta = DocMeta {
                            seq_no,
                            primary_term: term,
                            version,
                        };

                        wal_ops.push(WalOp::Put {
                            id: id.clone(),
                            seq_no,
                            primary_term: term,
                            version,
                            source: source.clone(),
                        });
                        batch_latest.insert(id.clone(), Some((meta, source.clone())));
                        pending_puts.push((
                            id.clone(),
                            StagedDoc {
                                id: id.clone(),
                                meta,
                                source,
                                extracted,
                            },
                        ));
                        outcomes.push(Ok(WriteOutcome {
                            id,
                            version,
                            seq_no,
                            primary_term: term,
                            result: result_str,
                        }));
                    }
                    ShardWriteRequest::Delete {
                        id,
                        if_seq_no,
                        if_primary_term,
                    } => {
                        let existing_meta = self.lookup_meta_locked(&id, &batch_latest);
                        if let Err(e) = check_occ(&id, existing_meta, if_seq_no, if_primary_term) {
                            outcomes.push(Err(e));
                            continue;
                        }
                        let seq_no = self.next_seq_no.fetch_add(1, Ordering::Relaxed);
                        let version = existing_meta.map(|m| m.version + 1).unwrap_or(1);
                        let result_str = if existing_meta.is_some() {
                            "deleted"
                        } else {
                            "not_found"
                        };

                        if existing_meta.is_some() {
                            wal_ops.push(WalOp::Delete {
                                id: id.clone(),
                                seq_no,
                                primary_term: term,
                                version,
                            });
                            batch_latest.insert(id.clone(), None);
                            pending_deletes.push(id.clone());
                        }
                        outcomes.push(Ok(WriteOutcome {
                            id,
                            version,
                            seq_no,
                            primary_term: term,
                            result: result_str,
                        }));
                    }
                    ShardWriteRequest::Update {
                        id,
                        doc_patch,
                        doc_as_upsert,
                        if_seq_no,
                        if_primary_term,
                    } => {
                        let existing = self.lookup_doc_locked(&id, &ws, &segs, &batch_latest)?;
                        let existing_meta = existing.as_ref().map(|(m, _)| *m);
                        if existing.is_none() && !doc_as_upsert {
                            outcomes.push(Err(RsError::DocumentMissing {
                                index: self.index_name.clone(),
                                id,
                            }));
                            continue;
                        }
                        if let Err(e) = check_occ(&id, existing_meta, if_seq_no, if_primary_term) {
                            outcomes.push(Err(e));
                            continue;
                        }

                        let mut merged_val = if let Some((_, raw)) = existing {
                            serde_json::from_slice::<Value>(&raw)?
                        } else {
                            Value::Object(serde_json::Map::new())
                        };
                        merge_json_patch(&mut merged_val, &doc_patch);
                        let source = serde_json::to_vec(&merged_val)?;

                        let extracted = {
                            let m = self.mapping.read();
                            let a = self.analysis.read();
                            match m.extract_document_with_analysis(&merged_val, Some(&a)) {
                                Ok((ext, patch)) => {
                                    drop(m);
                                    if let Some(p) = patch {
                                        if let Err(e) = self.mapping.write().merge_mapping(&p) {
                                            outcomes.push(Err(e));
                                            continue;
                                        }
                                        mapping_changed = true;
                                    }
                                    ext
                                }
                                Err(e) => {
                                    outcomes.push(Err(e));
                                    continue;
                                }
                            }
                        };

                        let seq_no = self.next_seq_no.fetch_add(1, Ordering::Relaxed);
                        let version = existing_meta.map(|m| m.version + 1).unwrap_or(1);
                        let result_str = if existing_meta.is_some() {
                            "updated"
                        } else {
                            "created"
                        };
                        let meta = DocMeta {
                            seq_no,
                            primary_term: term,
                            version,
                        };

                        wal_ops.push(WalOp::Put {
                            id: id.clone(),
                            seq_no,
                            primary_term: term,
                            version,
                            source: source.clone(),
                        });
                        batch_latest.insert(id.clone(), Some((meta, source.clone())));
                        pending_puts.push((
                            id.clone(),
                            StagedDoc {
                                id: id.clone(),
                                meta,
                                source,
                                extracted,
                            },
                        ));
                        outcomes.push(Ok(WriteOutcome {
                            id,
                            version,
                            seq_no,
                            primary_term: term,
                            result: result_str,
                        }));
                    }
                    ShardWriteRequest::ScriptUpdate {
                        id,
                        script,
                        upsert,
                        if_seq_no,
                        if_primary_term,
                    } => {
                        let existing = self.lookup_doc_locked(&id, &ws, &segs, &batch_latest)?;
                        let existing_meta = existing.as_ref().map(|(m, _)| *m);
                        if let Err(e) = check_occ(&id, existing_meta, if_seq_no, if_primary_term) {
                            outcomes.push(Err(e));
                            continue;
                        }
                        let mut script_op = ScriptOp::Index;
                        let mut target_val = if let Some((_, raw)) = existing {
                            let mut v = serde_json::from_slice::<Value>(&raw)?;
                            match execute_doc_script_with_op(&mut v, &script) {
                                Ok(out) => {
                                    script_op = out.op;
                                }
                                Err(e) => {
                                    outcomes.push(Err(e));
                                    continue;
                                }
                            }
                            v
                        } else if let Some(u) = upsert {
                            u
                        } else {
                            outcomes.push(Err(RsError::DocumentMissing {
                                index: self.index_name.clone(),
                                id,
                            }));
                            continue;
                        };
                        if script_op == ScriptOp::Noop {
                            let meta = existing_meta.unwrap_or(DocMeta {
                                seq_no: self.next_seq_no.load(Ordering::Relaxed).saturating_sub(1),
                                primary_term: term,
                                version: 1,
                            });
                            outcomes.push(Ok(WriteOutcome {
                                id,
                                version: meta.version,
                                seq_no: meta.seq_no,
                                primary_term: meta.primary_term,
                                result: "noop",
                            }));
                            continue;
                        }
                        if script_op == ScriptOp::Delete {
                            let seq_no = self.next_seq_no.fetch_add(1, Ordering::Relaxed);
                            let version = existing_meta.map(|m| m.version + 1).unwrap_or(1);
                            wal_ops.push(WalOp::Delete {
                                id: id.clone(),
                                seq_no,
                                primary_term: term,
                                version,
                            });
                            batch_latest.insert(id.clone(), None);
                            pending_deletes.push(id.clone());
                            outcomes.push(Ok(WriteOutcome {
                                id,
                                version,
                                seq_no,
                                primary_term: term,
                                result: "deleted",
                            }));
                            continue;
                        }
                        let source = serde_json::to_vec(&target_val)?;
                        let extracted = {
                            let m = self.mapping.read();
                            let a = self.analysis.read();
                            match m.extract_document_with_analysis(&target_val, Some(&a)) {
                                Ok((ext, patch)) => {
                                    drop(m);
                                    if let Some(p) = patch {
                                        if let Err(e) = self.mapping.write().merge_mapping(&p) {
                                            outcomes.push(Err(e));
                                            continue;
                                        }
                                        mapping_changed = true;
                                    }
                                    ext
                                }
                                Err(e) => {
                                    outcomes.push(Err(e));
                                    continue;
                                }
                            }
                        };
                        let _ = &mut target_val;
                        let seq_no = self.next_seq_no.fetch_add(1, Ordering::Relaxed);
                        let version = existing_meta.map(|m| m.version + 1).unwrap_or(1);
                        let result_str = if existing_meta.is_some() {
                            "updated"
                        } else {
                            "created"
                        };
                        let meta = DocMeta {
                            seq_no,
                            primary_term: term,
                            version,
                        };
                        wal_ops.push(WalOp::Put {
                            id: id.clone(),
                            seq_no,
                            primary_term: term,
                            version,
                            source: source.clone(),
                        });
                        batch_latest.insert(id.clone(), Some((meta, source.clone())));
                        pending_puts.push((
                            id.clone(),
                            StagedDoc {
                                id: id.clone(),
                                meta,
                                source,
                                extracted,
                            },
                        ));
                        outcomes.push(Ok(WriteOutcome {
                            id,
                            version,
                            seq_no,
                            primary_term: term,
                            result: result_str,
                        }));
                    }
                }
            }

            // Durable WAL Group Commit before exposing writes to memory/readers.
            if !wal_ops.is_empty() {
                ws.wal.append_batch(&wal_ops)?;
            }

            // Apply mutations into MemTable and mark tombstones on superseded segments.
            for del_id in pending_deletes {
                self.mark_previous_deleted_in_segs(&del_id, &segs);
                ws.mem_live_slots.remove(&del_id);
                self.primary_index.remove(&del_id);
            }
            for (id, staged) in pending_puts {
                self.mark_previous_deleted_in_segs(&id, &segs);
                let meta = staged.meta;
                let slot = ws.mem_docs.len();
                ws.mem_bytes += staged.source.len() + id.len() + 64;
                ws.mem_docs.push(staged);
                ws.mem_live_slots.insert(id.clone(), slot);
                self.primary_index.insert(
                    id,
                    DocLocation::MemTable {
                        wal_gen: ws.wal_gen,
                        slot,
                        meta,
                    },
                );
            }

            needs_flush = ws.mem_docs.len() >= self.flush_docs_threshold
                || ws.mem_bytes >= self.flush_bytes_threshold;
        }

        if needs_flush {
            self.refresh()?;
        }

        Ok((outcomes, mapping_changed))
    }

    fn lookup_meta_locked(
        &self,
        id: &str,
        batch_latest: &HashMap<String, Option<(DocMeta, Vec<u8>)>>,
    ) -> Option<DocMeta> {
        if let Some(entry) = batch_latest.get(id) {
            return entry.as_ref().map(|(m, _)| *m);
        }
        self.primary_index.get(id).map(|loc| match *loc {
            DocLocation::MemTable { meta, .. }
            | DocLocation::Flushing { meta, .. }
            | DocLocation::Segment { meta, .. } => meta,
        })
    }

    fn lookup_doc_locked(
        &self,
        id: &str,
        ws: &WriteState,
        segs: &[Arc<SegmentReader>],
        batch_latest: &HashMap<String, Option<(DocMeta, Vec<u8>)>>,
    ) -> Result<Option<(DocMeta, Vec<u8>)>> {
        if let Some(entry) = batch_latest.get(id) {
            return Ok(entry.clone());
        }
        let Some(loc) = self.primary_index.get(id).map(|v| *v) else {
            return Ok(None);
        };
        match loc {
            DocLocation::MemTable { slot, meta, .. } => {
                if let Some(d) = ws.mem_docs.get(slot) {
                    Ok(Some((meta, d.source.clone())))
                } else {
                    Ok(None)
                }
            }
            DocLocation::Flushing { meta, .. } => {
                let guard = self.flushing_docs.read();
                if let Some((_, map)) = guard.as_ref() {
                    if let Some(d) = map.get(id) {
                        return Ok(Some((meta, d.source.clone())));
                    }
                }
                Ok(None)
            }
            DocLocation::Segment {
                segment_id,
                doc_id,
                meta,
            } => {
                if let Some(seg) = segs.iter().find(|s| s.segment_id == segment_id) {
                    if !seg.is_deleted(doc_id) {
                        return Ok(Some((meta, seg.doc_source_bytes(doc_id)?)));
                    }
                }
                Ok(None)
            }
        }
    }

    /// Real-time GET by document `_id` (reads MemTable, Flushing buffer, or Immutable/Cold Segment).
    pub fn get_doc(&self, id: &str) -> Result<Option<RetrievedDoc>> {
        self.ensure_cold_segments_loaded();
        let Some(loc) = self.primary_index.get(id).map(|v| *v) else {
            return Ok(None);
        };
        match loc {
            DocLocation::MemTable { wal_gen, slot, meta } => {
                let ws = self.write_state.lock();
                if ws.wal_gen == wal_gen {
                    if let Some(d) = ws.mem_docs.get(slot) {
                        return Ok(Some(RetrievedDoc {
                            id: id.to_string(),
                            meta,
                            source: d.source.clone(),
                        }));
                    }
                }
                drop(ws);
                // Re-read in case concurrent refresh moved it.
                self.get_doc_fallback(id)
            }
            DocLocation::Flushing { .. } => self.get_doc_fallback(id),
            DocLocation::Segment {
                segment_id,
                doc_id,
                meta,
            } => {
                let segs = self.segments.load();
                if let Some(seg) = segs.iter().find(|s| s.segment_id == segment_id) {
                    if !seg.is_deleted(doc_id) {
                        let source = seg.doc_source_bytes(doc_id)?;
                        return Ok(Some(RetrievedDoc {
                            id: id.to_string(),
                            meta,
                            source,
                        }));
                    }
                }
                Ok(None)
            }
        }
    }

    fn get_doc_fallback(&self, id: &str) -> Result<Option<RetrievedDoc>> {
        {
            let guard = self.flushing_docs.read();
            if let Some((_, map)) = guard.as_ref() {
                if let Some(d) = map.get(id) {
                    return Ok(Some(RetrievedDoc {
                        id: d.id.clone(),
                        meta: d.meta,
                        source: d.source.clone(),
                    }));
                }
            }
        }
        let Some(loc) = self.primary_index.get(id).map(|v| *v) else {
            return Ok(None);
        };
        if let DocLocation::Segment {
            segment_id,
            doc_id,
            meta,
        } = loc
        {
            let segs = self.segments.load();
            if let Some(seg) = segs.iter().find(|s| s.segment_id == segment_id) {
                if !seg.is_deleted(doc_id) {
                    return Ok(Some(RetrievedDoc {
                        id: id.to_string(),
                        meta,
                        source: seg.doc_source_bytes(doc_id)?,
                    }));
                }
            }
        }
        Ok(None)
    }

    /// Flushes active MemTable into an immutable `.rseg` segment, atomically rotates WAL, and makes docs searchable.
    pub fn refresh(&self) -> Result<bool> {
        let _flush_guard = self.flush_lock.lock();

        // 1. Short lock: swap MemTable & rotate WAL generation so concurrent writes don't block.
        let (old_wal_gen, old_wal_path, staged_docs, max_seq_in_batch) = {
            let mut ws = self.write_state.lock();
            if ws.mem_docs.is_empty() {
                // Still persist any newly added tombstones if deletes happened without puts.
                drop(ws);
                let segs = self.segments.load();
                for s in segs.iter() {
                    s.persist_deletes()?;
                }
                return Ok(false);
            }

            let old_gen = ws.wal_gen;
            let old_path = ws.wal_path.clone();
            let new_gen = old_gen + 1;
            let new_path = wal_file_path(&self.dir, new_gen);
            let (new_wal, _) = Wal::open(&new_path, self.sync_mode)?;

            let raw_docs = std::mem::take(&mut ws.mem_docs);
            let live_slots = std::mem::take(&mut ws.mem_live_slots);
            ws.mem_bytes = 0;
            ws.wal_gen = new_gen;
            ws.wal_path = new_path;
            ws.wal = new_wal;

            // Keep only the latest live version per `_id` inside this memtable.
            let mut max_seq = self.checkpoint_seq_no.load(Ordering::Relaxed);
            let mut deduped: Vec<StagedDoc> = Vec::with_capacity(live_slots.len());
            let mut flushing_map: HashMap<String, StagedDoc> =
                HashMap::with_capacity(live_slots.len());

            for (idx, doc) in raw_docs.into_iter().enumerate() {
                max_seq = max_seq.max(doc.meta.seq_no);
                if live_slots.get(&doc.id).copied() == Some(idx) {
                    flushing_map.insert(doc.id.clone(), doc.clone());
                    // Transition primary_index to Flushing while still under write lock.
                    if let Some(mut loc) = self.primary_index.get_mut(&doc.id) {
                        if matches!(*loc, DocLocation::MemTable { wal_gen, .. } if wal_gen == old_gen)
                        {
                            *loc = DocLocation::Flushing {
                                wal_gen: old_gen,
                                meta: doc.meta,
                            };
                        }
                    }
                    deduped.push(doc);
                }
            }

            *self.flushing_docs.write() = Some((old_gen, flushing_map));
            (old_gen, old_path, deduped, max_seq)
        };

        // 2. Build immutable `.rseg` segment outside write lock.
        let mut new_reader_opt: Option<Arc<SegmentReader>> = None;
        if !staged_docs.is_empty() {
            let seg_id = self.next_segment_id.fetch_add(1, Ordering::Relaxed);
            let seg_path = segment_file_path(&self.dir, seg_id);
            let analysis_snap = self.analysis.read().clone();
            build_segment_with_analysis(seg_id, &staged_docs, &seg_path, Some(&analysis_snap))?;
            let reader = Arc::new(SegmentReader::open(&seg_path)?);
            new_reader_opt = Some(reader);
        }

        // 3. Install new segment into ArcSwap snapshot and update primary_index carefully.
        {
            let current = self.segments.load();
            let mut next_segs: Vec<Arc<SegmentReader>> = (**current).clone();
            if let Some(reader) = &new_reader_opt {
                for (doc_id, doc) in staged_docs.iter().enumerate() {
                    let doc_id = doc_id as DocId;
                    let mut should_delete_in_new = false;
                    if let Some(mut entry) = self.primary_index.get_mut(&doc.id) {
                        match *entry {
                            DocLocation::Flushing { wal_gen, .. } if wal_gen == old_wal_gen => {
                                *entry = DocLocation::Segment {
                                    segment_id: reader.segment_id,
                                    doc_id,
                                    meta: doc.meta,
                                };
                            }
                            _ => {
                                // A newer write overwrote this doc during flush -> tombstone in new seg!
                                should_delete_in_new = true;
                            }
                        }
                    } else {
                        // Document was deleted during flush -> tombstone in new seg!
                        should_delete_in_new = true;
                    }
                    if should_delete_in_new {
                        reader.mark_deleted(doc_id);
                    }
                }
                next_segs.push(reader.clone());
            }

            for s in &next_segs {
                s.persist_deletes()?;
            }
            self.segments.store(Arc::new(next_segs.clone()));
            *self.flushing_docs.write() = None;

            // 4. Atomically update manifest and drop obsolete WAL generation.
            self.checkpoint_seq_no.fetch_max(max_seq_in_batch, Ordering::SeqCst);
            self.write_manifest(&next_segs)?;
            let _ = std::fs::remove_file(&old_wal_path);
        }

        Ok(true)
    }

    /// Merges multiple immutable segments into at most `max_segments` compact segments, purging deleted docs.
    pub fn force_merge(&self, max_segments: usize) -> Result<usize> {
        let _flush_guard = self.flush_lock.lock();
        let target = max_segments.max(1);
        let current = self.segments.load();
        if current.len() <= target {
            return Ok(0);
        }

        let segs_to_merge: Vec<Arc<SegmentReader>> = (**current).clone();
        let merged_count = segs_to_merge.len();
        let mapping_snapshot = self.mapping.read().clone();
        let analysis_snapshot = self.analysis.read().clone();

        // Collect all live documents across segments to merge.
        let mut live_staged: Vec<(SegmentId, DocId, StagedDoc)> = Vec::new();
        for seg in &segs_to_merge {
            let del = seg.deleted_bitmap_clone();
            for doc_id in 0..seg.doc_count {
                if del.contains(doc_id) {
                    continue;
                }
                let Some(id) = seg.doc_id_str(doc_id) else { continue };
                let Some(meta) = seg.doc_meta(doc_id) else { continue };
                let source = seg.doc_source_bytes(doc_id)?;
                let val: Value = serde_json::from_slice(&source)?;
                let (extracted, _) =
                    mapping_snapshot.extract_document_with_analysis(&val, Some(&analysis_snapshot))?;
                live_staged.push((
                    seg.segment_id,
                    doc_id,
                    StagedDoc {
                        id: id.to_string(),
                        meta,
                        source,
                        extracted,
                    },
                ));
            }
        }

        let new_reader = if !live_staged.is_empty() {
            let new_seg_id = self.next_segment_id.fetch_add(1, Ordering::Relaxed);
            let new_path = segment_file_path(&self.dir, new_seg_id);
            let staged_only: Vec<StagedDoc> =
                live_staged.iter().map(|(_, _, d)| d.clone()).collect();
            build_segment_with_analysis(
                new_seg_id,
                &staged_only,
                &new_path,
                Some(&analysis_snapshot),
            )?;
            Some(Arc::new(SegmentReader::open(&new_path)?))
        } else {
            None
        };

        // Atomically swap merged segments in the live snapshot, preserving any concurrent newer segments.
        let latest = self.segments.load();
        let merged_ids: hashbrown::HashSet<SegmentId> =
            segs_to_merge.iter().map(|s| s.segment_id).collect();
        let mut next_segs: Vec<Arc<SegmentReader>> = latest
            .iter()
            .filter(|s| !merged_ids.contains(&s.segment_id))
            .cloned()
            .collect();

        if let Some(reader) = new_reader {
            for (new_doc_id, (old_seg_id, old_doc_id, doc)) in live_staged.iter().enumerate() {
                let new_doc_id = new_doc_id as DocId;
                let mut deleted_during_merge = false;
                if let Some(mut loc) = self.primary_index.get_mut(&doc.id) {
                    match *loc {
                        DocLocation::Segment {
                            segment_id, doc_id, ..
                        } if segment_id == *old_seg_id && doc_id == *old_doc_id => {
                            *loc = DocLocation::Segment {
                                segment_id: reader.segment_id,
                                doc_id: new_doc_id,
                                meta: doc.meta,
                            };
                        }
                        _ => {
                            deleted_during_merge = true;
                        }
                    }
                } else {
                    deleted_during_merge = true;
                }
                if deleted_during_merge {
                    reader.mark_deleted(new_doc_id);
                }
            }
            reader.persist_deletes()?;
            next_segs.push(reader);
        }

        self.segments.store(Arc::new(next_segs.clone()));
        self.write_manifest(&next_segs)?;

        // Drop old files from disk.
        for old_seg in segs_to_merge {
            let _ = std::fs::remove_file(&old_seg.path);
            let _ = std::fs::remove_file(&old_seg.deletes_path);
        }

        Ok(merged_count)
    }

    /// Background tiered merge trigger: runs only when segment count >= 8.
    pub fn maybe_background_merge(&self) -> Result<usize> {
        if self.segments.load().len() >= 8 {
            self.force_merge(1)
        } else {
            Ok(0)
        }
    }

    fn write_manifest(&self, segs: &[Arc<SegmentReader>]) -> Result<()> {
        let ws_gen = self.write_state.lock().wal_gen;
        let cold_map = self.cold_segments.read().clone();
        let mut active: Vec<SegmentId> = segs.iter().map(|s| s.segment_id).collect();
        for &cid in cold_map.keys() {
            if !active.contains(&cid) {
                active.push(cid);
            }
        }
        let manifest = ShardManifest {
            checkpoint_seq_no: self.checkpoint_seq_no.load(Ordering::SeqCst),
            primary_term: self.primary_term.load(Ordering::Relaxed),
            next_segment_id: self.next_segment_id.load(Ordering::Relaxed),
            next_wal_gen: ws_gen,
            active_segments: active,
            cold_segments: cold_map,
        };
        let bytes = serde_json::to_vec_pretty(&manifest)?;
        let path = self.dir.join("manifest.json");
        let tmp = self.dir.join("manifest.json.tmp");
        {
            let mut f: File = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&tmp)?;
            f.write_all(&bytes)?;
            f.sync_all()?;
        }
        std::fs::rename(&tmp, &path)?;
        Ok(())
    }

    pub fn set_cold_fetcher(&self, fetcher: Arc<dyn ColdSegmentFetcher>) {
        *self.cold_fetcher.write() = Some(fetcher);
    }

    /// Marks a local hot segment as archived in cold object storage, frees its local `.rseg` file,
    /// and evicts its hot mmap. Subsequent searches transparently hydrate it via `ColdSegmentFetcher`.
    pub fn offload_segment_to_cold(&self, seg_id: SegmentId, remote_key: String) -> Result<bool> {
        let _flush_guard = self.flush_lock.lock();
        let seg_path = segment_file_path(&self.dir, seg_id);
        {
            let mut cold = self.cold_segments.write();
            cold.insert(seg_id, remote_key);
        }
        let current = self.segments.load();
        let remaining: Vec<Arc<SegmentReader>> = current
            .iter()
            .filter(|s| s.segment_id != seg_id)
            .cloned()
            .collect();
        self.segments.store(Arc::new(remaining.clone()));
        self.write_manifest(&remaining)?;
        if seg_path.exists() {
            let _ = std::fs::remove_file(&seg_path);
        }
        Ok(true)
    }

    /// Evicts in-memory cold-hydrated segment buffers (used by `/_cache/clear`) while keeping cold references intact.
    pub fn clear_cold_loaded_segments(&self) -> usize {
        let cold_ids: hashbrown::HashSet<SegmentId> =
            self.cold_segments.read().keys().copied().collect();
        if cold_ids.is_empty() {
            return 0;
        }
        let current = self.segments.load();
        let before = current.len();
        let kept: Vec<Arc<SegmentReader>> = current
            .iter()
            .filter(|s| !cold_ids.contains(&s.segment_id))
            .cloned()
            .collect();
        let evicted = before.saturating_sub(kept.len());
        self.segments.store(Arc::new(kept));
        evicted
    }

    /// Lazily hydrates any cold-archived segments missing from the live ArcSwap snapshot using `ColdSegmentFetcher`.
    pub fn ensure_cold_segments_loaded(&self) {
        let missing: Vec<(SegmentId, String)> = {
            let cold = self.cold_segments.read();
            if cold.is_empty() {
                return;
            }
            let current = self.segments.load();
            cold.iter()
                .filter(|(cid, _)| !current.iter().any(|s| s.segment_id == **cid))
                .map(|(cid, key)| (*cid, key.clone()))
                .collect()
        };
        if missing.is_empty() {
            return;
        }
        let Some(fetcher) = self.cold_fetcher.read().clone() else {
            return;
        };

        let mut newly_loaded = Vec::new();
        for (seg_id, remote_key) in missing {
            match fetcher.fetch_segment(&remote_key) {
                Ok(bytes) => {
                    let logical_path = segment_file_path(&self.dir, seg_id);
                    match SegmentReader::open_from_bytes(bytes, logical_path) {
                        Ok(reader) => {
                            let reader = Arc::new(reader);
                            let del_bm = reader.deleted_bitmap_clone();
                            for doc_id in 0..reader.doc_count {
                                if del_bm.contains(doc_id) {
                                    continue;
                                }
                                if let (Some(id), Some(meta)) =
                                    (reader.doc_id_str(doc_id), reader.doc_meta(doc_id))
                                {
                                    self.primary_index.entry(id.to_string()).or_insert(
                                        DocLocation::Segment {
                                            segment_id: seg_id,
                                            doc_id,
                                            meta,
                                        },
                                    );
                                }
                            }
                            newly_loaded.push(reader);
                        }
                        Err(e) => {
                            tracing::warn!(
                                index = %self.index_name,
                                shard = self.shard_id,
                                seg_id,
                                error = %e,
                                "failed to open cold segment bytes"
                            );
                        }
                    }
                }
                Err(e) => {
                    tracing::warn!(
                        index = %self.index_name,
                        shard = self.shard_id,
                        seg_id,
                        key = %remote_key,
                        error = %e,
                        "failed to fetch cold segment from object store"
                    );
                }
            }
        }

        if !newly_loaded.is_empty() {
            let _guard = self.flush_lock.lock();
            let current = self.segments.load();
            let mut merged: Vec<Arc<SegmentReader>> = (**current).clone();
            for r in newly_loaded {
                if !merged.iter().any(|s| s.segment_id == r.segment_id) {
                    merged.push(r);
                }
            }
            self.segments.store(Arc::new(merged));
        }
    }

    pub fn cold_segment_keys(&self) -> BTreeMap<SegmentId, String> {
        self.cold_segments.read().clone()
    }

    pub fn set_primary_term(&self, term: PrimaryTerm) {
        self.primary_term.fetch_max(term.max(1), Ordering::SeqCst);
    }

    pub fn current_primary_term(&self) -> PrimaryTerm {
        self.primary_term.load(Ordering::Relaxed)
    }

    pub fn max_seq_no(&self) -> SeqNo {
        self.next_seq_no.load(Ordering::Relaxed).saturating_sub(1)
    }

    /// Exports all live documents with `seq_no > after_seq_no` for replica Peer Recovery catch-up.
    pub fn export_ops_since(&self, after_seq_no: SeqNo) -> Result<Vec<(String, DocMeta, Vec<u8>)>> {
        self.ensure_cold_segments_loaded();
        let mut by_id: HashMap<String, (DocMeta, Vec<u8>)> = HashMap::new();
        let segs = self.segments.load();
        for seg in segs.iter() {
            let del = seg.deleted_bitmap_clone();
            for doc_id in 0..seg.doc_count {
                if del.contains(doc_id) {
                    continue;
                }
                if let (Some(id), Some(meta)) = (seg.doc_id_str(doc_id), seg.doc_meta(doc_id)) {
                    if meta.seq_no > after_seq_no {
                        let src = seg.doc_source_bytes(doc_id)?;
                        by_id.insert(id.to_string(), (meta, src));
                    }
                }
            }
        }
        {
            let ws = self.write_state.lock();
            for (id, &slot) in &ws.mem_live_slots {
                if let Some(d) = ws.mem_docs.get(slot) {
                    if d.meta.seq_no > after_seq_no {
                        by_id.insert(id.clone(), (d.meta, d.source.clone()));
                    }
                }
            }
        }
        let mut out: Vec<(String, DocMeta, Vec<u8>)> = by_id
            .into_iter()
            .map(|(id, (meta, src))| (id, meta, src))
            .collect();
        out.sort_by_key(|(_, meta, _)| meta.seq_no);
        Ok(out)
    }

    /// Exports every live `(id, source)` document on this shard (used for `_clone`, `_shrink`, `_split`).
    pub fn export_all_live_docs(&self) -> Result<Vec<(String, Vec<u8>)>> {
        self.ensure_cold_segments_loaded();
        let mut out = Vec::new();
        let mut seen = hashbrown::HashSet::new();
        {
            let ws = self.write_state.lock();
            for (id, &slot) in &ws.mem_live_slots {
                if let Some(d) = ws.mem_docs.get(slot) {
                    seen.insert(id.clone());
                    out.push((id.clone(), d.source.clone()));
                }
            }
        }
        let segs = self.segments.load();
        for seg in segs.iter() {
            let del = seg.deleted_bitmap_clone();
            for doc_id in 0..seg.doc_count {
                if del.contains(doc_id) {
                    continue;
                }
                if let Some(id) = seg.doc_id_str(doc_id) {
                    if seen.insert(id.to_string()) {
                        out.push((id.to_string(), seg.doc_source_bytes(doc_id)?));
                    }
                }
            }
        }
        Ok(out)
    }

    /// Lock-free immutable snapshot of all readable segments (transparently hydrating any cold segments).
    pub fn segments_snapshot(&self) -> Arc<Vec<Arc<SegmentReader>>> {
        self.ensure_cold_segments_loaded();
        self.segments.load_full()
    }

    pub fn stats(&self) -> ShardStats {
        let segs = self.segments.load();
        let mut live = 0u64;
        let mut deleted = 0u64;
        let mut disk = 0u64;
        for s in segs.iter() {
            live += s.live_docs_count() as u64;
            deleted += s.deleted_docs_count() as u64;
            disk += s.file_size_bytes;
        }
        let mem_docs = self.write_state.lock().mem_live_slots.len() as u64;
        ShardStats {
            shard_id: self.shard_id,
            live_docs: live + mem_docs,
            deleted_docs: deleted,
            memtable_docs: mem_docs,
            segment_count: segs.len(),
            disk_size_bytes: disk,
            primary_term: self.primary_term.load(Ordering::Relaxed),
            max_seq_no: self.next_seq_no.load(Ordering::Relaxed).saturating_sub(1),
        }
    }
}

fn check_occ(
    id: &str,
    existing: Option<DocMeta>,
    if_seq_no: Option<SeqNo>,
    if_primary_term: Option<PrimaryTerm>,
) -> Result<()> {
    if let (Some(req_seq), Some(req_term)) = (if_seq_no, if_primary_term) {
        match existing {
            Some(meta) if meta.seq_no == req_seq && meta.primary_term == req_term => Ok(()),
            Some(meta) => Err(RsError::VersionConflict {
                id: id.to_string(),
                reason: format!(
                    "required seqNo [{req_seq}], primary term [{req_term}], but current is [{}, {}]",
                    meta.seq_no, meta.primary_term
                ),
            }),
            None => Err(RsError::VersionConflict {
                id: id.to_string(),
                reason: "document does not exist".into(),
            }),
        }
    } else {
        Ok(())
    }
}

fn merge_json_patch(target: &mut Value, patch: &Value) {
    match (target, patch) {
        (Value::Object(t_map), Value::Object(p_map)) => {
            for (k, v) in p_map {
                merge_json_patch(t_map.entry(k.clone()).or_insert(Value::Null), v);
            }
        }
        (t, p) => {
            *t = p.clone();
        }
    }
}

fn segment_file_path(dir: &Path, seg_id: SegmentId) -> PathBuf {
    dir.join(format!("seg_{seg_id:016x}.rseg"))
}

fn wal_file_path(dir: &Path, wal_gen: u64) -> PathBuf {
    dir.join(format!("wal_{wal_gen:016x}.log"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tempfile::tempdir;

    #[test]
    fn test_shard_write_refresh_crash_recovery_and_merge() {
        let dir = tempdir().unwrap();
        let mapping = Arc::new(RwLock::new(IndexMapping::default()));

        // Phase 1: Write docs, refresh some, leave one uncommitted in WAL to test crash recovery.
        {
            let shard = Shard::open(
                "logs".into(),
                0,
                dir.path().to_path_buf(),
                mapping.clone(),
                WalSyncMode::Always,
                10_000,
                64 * 1024 * 1024,
            )
            .unwrap();

            let (res, changed) = shard
                .apply_batch(vec![
                    ShardWriteRequest::Put {
                        id: "1".into(),
                        source: serde_json::to_vec(&json!({"msg": "hello rustsearch", "code": 200})).unwrap(),
                        op_type: WriteOpType::Index,
                        if_seq_no: None,
                        if_primary_term: None,
                    },
                    ShardWriteRequest::Put {
                        id: "2".into(),
                        source: serde_json::to_vec(&json!({"msg": "error timeout", "code": 500})).unwrap(),
                        op_type: WriteOpType::Index,
                        if_seq_no: None,
                        if_primary_term: None,
                    },
                ])
                .unwrap();
            assert!(changed);
            assert_eq!(res[0].as_ref().unwrap().result, "created");
            assert_eq!(res[1].as_ref().unwrap().result, "created");

            shard.refresh().unwrap();

            // Write doc 3 and update doc 1 WITHOUT calling refresh() (WAL-only crash test!).
            shard
                .apply_batch(vec![
                    ShardWriteRequest::Put {
                        id: "3".into(),
                        source: serde_json::to_vec(&json!({"msg": "unflushed wal doc", "code": 201})).unwrap(),
                        op_type: WriteOpType::Index,
                        if_seq_no: None,
                        if_primary_term: None,
                    },
                    ShardWriteRequest::Update {
                        id: "1".into(),
                        doc_patch: json!({"code": 202}),
                        doc_as_upsert: false,
                        if_seq_no: None,
                        if_primary_term: None,
                    },
                    ShardWriteRequest::Delete {
                        id: "2".into(),
                        if_seq_no: None,
                        if_primary_term: None,
                    },
                ])
                .unwrap();
            // Simulate hard crash (drop without flushing).
        }

        // Phase 2: Reopen shard -> WAL must automatically recover doc 3, updated doc 1, deleted doc 2.
        {
            let shard = Shard::open(
                "logs".into(),
                0,
                dir.path().to_path_buf(),
                mapping.clone(),
                WalSyncMode::Always,
                10_000,
                64 * 1024 * 1024,
            )
            .unwrap();

            let d1 = shard.get_doc("1").unwrap().expect("doc 1 must exist");
            let v1: Value = serde_json::from_slice(&d1.source).unwrap();
            assert_eq!(v1["code"], 202);
            assert_eq!(v1["msg"], "hello rustsearch");
            assert!(shard.get_doc("2").unwrap().is_none(), "doc 2 must be deleted");
            let d3 = shard.get_doc("3").unwrap().expect("doc 3 must be recovered from WAL");
            let v3: Value = serde_json::from_slice(&d3.source).unwrap();
            assert_eq!(v3["code"], 201);

            // Force merge into 1 segment and verify integrity.
            shard.force_merge(1).unwrap();
            let stats = shard.stats();
            assert_eq!(stats.segment_count, 1);
            assert_eq!(stats.live_docs, 2);
            assert_eq!(stats.deleted_docs, 0);
        }
    }
}
