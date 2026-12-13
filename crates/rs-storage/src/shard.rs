use crate::segment::{
    DocMeta, MergedDocMapEntry, SegmentReader, StagedDoc, build_segment_with_analysis,
    merge_segments_direct,
};
use crate::wal::{Wal, WalOp};
use arc_swap::ArcSwap;
use dashmap::DashMap;
use hashbrown::HashMap;
use parking_lot::{Mutex, RwLock};
use rayon::prelude::*;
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

enum PendingMemOp {
    Put(String, StagedDoc),
    Delete(String, SeqNo),
}

struct WriteState {
    wal_gen: u64,
    wal_path: PathBuf,
    wal: Wal,
    mem_docs: Vec<StagedDoc>,
    /// Tracks latest slot in `mem_docs` for deduping updates to the same `_id` within one batch/memtable.
    mem_live_slots: HashMap<String, usize>,
    mem_bytes: usize,
    /// Tracks highest seq_no written (including Deletes) since last manifest checkpoint.
    max_seq_in_mem: SeqNo,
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

struct FlushingBatch {
    docs: Arc<Vec<StagedDoc>>,
    id_to_slot: HashMap<String, usize>,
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
    flushing_docs: RwLock<Option<FlushingBatch>>,
    flush_lock: Mutex<()>,
    merge_lock: Mutex<()>,
    manifest_lock: Mutex<()>,
    cold_load_lock: Mutex<()>,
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
        let mut max_term = manifest.primary_term.max(1);
        for (gen_id, path) in &wal_files {
            highest_wal_gen = highest_wal_gen.max(*gen_id);
            let (_w, ops) = Wal::open(path, sync_mode)?;
            for op in ops {
                max_term = max_term.max(op.primary_term());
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
                max_seq_in_mem: max_seq,
            }),
            flushing_docs: RwLock::new(None),
            flush_lock: Mutex::new(()),
            merge_lock: Mutex::new(()),
            manifest_lock: Mutex::new(()),
            cold_load_lock: Mutex::new(()),
            segments: ArcSwap::from_pointee(loaded_segments),
            cold_segments: RwLock::new(manifest.cold_segments),
            cold_fetcher: RwLock::new(None),
            primary_index,
            next_seq_no: AtomicU64::new(max_seq + 1),
            primary_term: AtomicU64::new(max_term),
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

    fn extract_and_merge_mapping(&self, val: &Value) -> Result<(rs_schema::ExtractedDoc, bool)> {
        let res = {
            let m = self.mapping.read();
            let a = self.analysis.read();
            m.extract_document_with_analysis(val, Some(&a))
        };
        let (ext, patch) = res?;
        let Some(p) = patch else {
            return Ok((ext, false));
        };

        // Fast path: merge newly inferred dynamic fields under mapping write lock.
        // If another shard concurrently committed a different dynamic type for the same field
        // (e.g. Double vs Long), re-extract under the write lock against the latest mapping so
        // ES-compatible coercion applies consistently instead of failing with a stale patch.
        let mut mw = self.mapping.write();
        if mw.merge_mapping(&p).is_ok() {
            return Ok((ext, true));
        }
        let a = self.analysis.read();
        let (re_ext, re_patch) = mw.extract_document_with_analysis(val, Some(&a))?;
        let mut changed = false;
        if let Some(rp) = re_patch {
            mw.merge_mapping(&rp)?;
            changed = true;
        }
        Ok((re_ext, changed))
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

        // Hydrate any cold-archived segments before mutations so updates/deletes see existing docs
        // and mark tombstones on cold segments instead of silently losing them.
        if !self.cold_segments.read().is_empty() {
            self.ensure_cold_segments_loaded();
        }

        let mut mapping_changed = false;
        let mut outcomes: Vec<Result<WriteOutcome>> = Vec::with_capacity(requests.len());
        let mut wal_ops: Vec<WalOp> = Vec::with_capacity(requests.len());
        let mut pending_ops: Vec<PendingMemOp> = Vec::with_capacity(requests.len());

        // Pre-parse JSON & extract fields for `Put` requests in parallel outside `write_state` lock!
        // This moves CPU-intensive JSON parsing and schema extraction off the shard write critical section.
        let put_count = requests
            .iter()
            .filter(|r| matches!(r, ShardWriteRequest::Put { .. }))
            .count();
        let pre_extracted: Vec<Option<Result<(rs_schema::ExtractedDoc, Option<IndexMapping>)>>> =
            if put_count >= 4 {
                let mapping_snap = self.mapping.read().clone();
                let analysis_snap = self.analysis.read().clone();
                crate::compute_pool().install(|| {
                    requests
                        .par_iter()
                        .map(|req| match req {
                            ShardWriteRequest::Put { source, .. } => Some(
                                serde_json::from_slice::<Value>(source)
                                    .map_err(|e| {
                                        RsError::MapperParsing(format!(
                                            "invalid document JSON: {e}"
                                        ))
                                    })
                                    .and_then(|val| {
                                        mapping_snap.extract_document_with_analysis(
                                            &val,
                                            Some(&analysis_snap),
                                        )
                                    }),
                            ),
                            _ => None,
                        })
                        .collect()
                })
            } else {
                Vec::new()
            };

        // Check if batch contains any non-Put ops or duplicate IDs; when all ops are unique Puts,
        // we skip cloning every `_source` into `batch_latest`.
        let track_batch_overlay = if put_count < requests.len() {
            true
        } else {
            let mut seen_ids = hashbrown::HashSet::with_capacity(requests.len());
            requests.iter().any(|r| match r {
                ShardWriteRequest::Put { id, .. } => !seen_ids.insert(id.as_str()),
                _ => true,
            })
        };

        let needs_flush;
        let must_block_flush;
        {
            let mut ws = self.write_state.lock();
            let segs = self.segments.load();
            let term = self.primary_term.load(Ordering::Relaxed);

            // Overlay map to see prior mutations within the same batch (e.g. create then update).
            let mut batch_latest: HashMap<String, Option<(DocMeta, Vec<u8>)>> =
                if track_batch_overlay {
                    HashMap::with_capacity(requests.len())
                } else {
                    HashMap::new()
                };

            let mut pre_iter = pre_extracted.into_iter();
            for req in requests {
                let pre_opt = pre_iter.next().flatten();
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
                        let extracted = if let Some(pre_res) = pre_opt {
                            match pre_res {
                                Ok((ext, None)) => ext,
                                Ok((ext, Some(patch))) => {
                                    let mut mw = self.mapping.write();
                                    if mw.merge_mapping(&patch).is_ok() {
                                        mapping_changed = true;
                                        ext
                                    } else {
                                        drop(mw);
                                        match serde_json::from_slice::<Value>(&source)
                                            .map_err(|e| {
                                                RsError::MapperParsing(format!(
                                                    "invalid document JSON: {e}"
                                                ))
                                            })
                                            .and_then(|v| self.extract_and_merge_mapping(&v))
                                        {
                                            Ok((re_ext, ch)) => {
                                                mapping_changed |= ch;
                                                re_ext
                                            }
                                            Err(e) => {
                                                outcomes.push(Err(e));
                                                continue;
                                            }
                                        }
                                    }
                                }
                                Err(e) => {
                                    outcomes.push(Err(e));
                                    continue;
                                }
                            }
                        } else {
                            let val: Value = match serde_json::from_slice(&source) {
                                Ok(v) => v,
                                Err(e) => {
                                    outcomes.push(Err(RsError::MapperParsing(format!(
                                        "invalid document JSON: {e}"
                                    ))));
                                    continue;
                                }
                            };
                            match self.extract_and_merge_mapping(&val) {
                                Ok((ext, changed)) => {
                                    mapping_changed |= changed;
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
                        if track_batch_overlay {
                            batch_latest.insert(id.clone(), Some((meta, source.clone())));
                        }
                        pending_ops.push(PendingMemOp::Put(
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
                            pending_ops.push(PendingMemOp::Delete(id.clone(), seq_no));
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

                        let (orig_val, mut merged_val) = if let Some((_, raw)) = existing {
                            let orig = serde_json::from_slice::<Value>(&raw)?;
                            let cloned = orig.clone();
                            (Some(orig), cloned)
                        } else {
                            (None, Value::Object(serde_json::Map::new()))
                        };
                        merge_json_patch(&mut merged_val, &doc_patch);

                        // ES 8.x default `detect_noop: true`: skip rewrite & version bump when patch makes no change.
                        if let (Some(orig), Some(em)) = (&orig_val, existing_meta) {
                            if orig == &merged_val {
                                outcomes.push(Ok(WriteOutcome {
                                    id,
                                    version: em.version,
                                    seq_no: em.seq_no,
                                    primary_term: em.primary_term,
                                    result: "noop",
                                }));
                                continue;
                            }
                        }
                        let source = serde_json::to_vec(&merged_val)?;

                        let extracted = match self.extract_and_merge_mapping(&merged_val) {
                            Ok((ext, changed)) => {
                                mapping_changed |= changed;
                                ext
                            }
                            Err(e) => {
                                outcomes.push(Err(e));
                                continue;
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
                        pending_ops.push(PendingMemOp::Put(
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
                            pending_ops.push(PendingMemOp::Delete(id.clone(), seq_no));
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
                        let extracted = match self.extract_and_merge_mapping(&target_val) {
                            Ok((ext, changed)) => {
                                mapping_changed |= changed;
                                ext
                            }
                            Err(e) => {
                                outcomes.push(Err(e));
                                continue;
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
                        pending_ops.push(PendingMemOp::Put(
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

            // Apply mutations into MemTable in exact request order so `[Put(id), Delete(id)]`
            // never resurrects a deleted document.
            for op in pending_ops {
                match op {
                    PendingMemOp::Delete(del_id, seq_no) => {
                        ws.max_seq_in_mem = ws.max_seq_in_mem.max(seq_no);
                        self.mark_previous_deleted_in_segs(&del_id, &segs);
                        ws.mem_live_slots.remove(&del_id);
                        self.primary_index.remove(&del_id);
                    }
                    PendingMemOp::Put(id, staged) => {
                        let meta = staged.meta;
                        ws.max_seq_in_mem = ws.max_seq_in_mem.max(meta.seq_no);
                        self.mark_previous_deleted_in_segs(&id, &segs);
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
                }
            }

            needs_flush = ws.mem_docs.len() >= self.flush_docs_threshold
                || ws.mem_bytes >= self.flush_bytes_threshold;
            must_block_flush = ws.mem_docs.len() >= self.flush_docs_threshold.saturating_mul(3)
                || ws.mem_bytes >= self.flush_bytes_threshold.saturating_mul(3);
        }

        if must_block_flush {
            self.refresh_if_over_threshold()?;
        } else if needs_flush {
            self.try_refresh()?;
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
                if let Some(batch) = guard.as_ref() {
                    if let Some(&slot) = batch.id_to_slot.get(id) {
                        if let Some(d) = batch.docs.get(slot) {
                            return Ok(Some((meta, d.source.clone())));
                        }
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
                    // Concurrent update may have just tombstoned this old segment copy and moved
                    // the live document into MemTable/Flushing/new segment -> re-resolve!
                    return self.get_doc_fallback(id);
                }
                // Concurrent merge/refresh may have just swapped segments; re-resolve cleanly.
                self.get_doc_fallback(id)
            }
        }
    }

    fn get_doc_fallback(&self, id: &str) -> Result<Option<RetrievedDoc>> {
        for _ in 0..3 {
            {
                let guard = self.flushing_docs.read();
                if let Some(batch) = guard.as_ref() {
                    if let Some(&slot) = batch.id_to_slot.get(id) {
                        if let Some(d) = batch.docs.get(slot) {
                            return Ok(Some(RetrievedDoc {
                                id: id.to_string(),
                                meta: d.meta,
                                source: d.source.clone(),
                            }));
                        }
                    }
                }
            }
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
                }
                DocLocation::Segment {
                    segment_id,
                    doc_id,
                    meta,
                } => {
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
                DocLocation::Flushing { .. } => {}
            }
            std::thread::yield_now();
        }
        Ok(None)
    }

    /// Non-blocking refresh for background timers and automatic threshold flushes:
    /// skips immediately if another thread already holds `flush_lock` so bulk writers never pile up.
    pub fn try_refresh(&self) -> Result<bool> {
        let Some(guard) = self.flush_lock.try_lock() else {
            return Ok(false);
        };
        self.refresh_with_guard(guard)
    }

    /// Backpressure refresh: waits for any active flush to complete, then only flushes if
    /// MemTable is still above threshold — preventing thundering-herd empty flushes & fsyncs.
    fn refresh_if_over_threshold(&self) -> Result<bool> {
        let guard = self.flush_lock.lock();
        let still_over = {
            let ws = self.write_state.lock();
            ws.mem_docs.len() >= self.flush_docs_threshold
                || ws.mem_bytes >= self.flush_bytes_threshold
        };
        if !still_over {
            return Ok(false);
        }
        self.refresh_with_guard(guard)
    }

    /// Flushes active MemTable into an immutable `.rseg` segment, atomically rotates WAL, and makes docs searchable.
    pub fn refresh(&self) -> Result<bool> {
        let guard = self.flush_lock.lock();
        self.refresh_with_guard(guard)
    }

    fn refresh_with_guard(&self, _flush_guard: parking_lot::MutexGuard<'_, ()>) -> Result<bool> {

        // 1. Short lock: swap MemTable & rotate WAL generation so concurrent writes don't block.
        let (old_wal_gen, old_wal_path, staged_docs, max_seq_in_batch) = {
            let mut ws = self.write_state.lock();
            if ws.mem_docs.is_empty() {
                // Still persist any newly added tombstones and advance checkpoint_seq_no if deletes happened.
                let pending_seq = ws.max_seq_in_mem;
                drop(ws);
                let segs = self.segments.load();
                for s in segs.iter() {
                    s.persist_deletes()?;
                }
                let prev_ckpt = self.checkpoint_seq_no.fetch_max(pending_seq, Ordering::SeqCst);
                if pending_seq > prev_ckpt {
                    self.write_manifest(&segs)?;
                    return Ok(true);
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
            let mem_max_seq = ws.max_seq_in_mem;
            ws.mem_bytes = 0;
            ws.wal_gen = new_gen;
            ws.wal_path = new_path;
            ws.wal = new_wal;

            // Keep only the latest live version per `_id` inside this memtable.
            let mut max_seq = self
                .checkpoint_seq_no
                .load(Ordering::Relaxed)
                .max(mem_max_seq);
            let mut deduped: Vec<StagedDoc> = Vec::with_capacity(live_slots.len());
            let mut id_to_slot: HashMap<String, usize> = HashMap::with_capacity(live_slots.len());

            for (idx, doc) in raw_docs.into_iter().enumerate() {
                max_seq = max_seq.max(doc.meta.seq_no);
                if live_slots.get(&doc.id).copied() == Some(idx) {
                    let new_slot = deduped.len();
                    id_to_slot.insert(doc.id.clone(), new_slot);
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

            let staged_arc = Arc::new(deduped);
            *self.flushing_docs.write() = Some(FlushingBatch {
                docs: staged_arc.clone(),
                id_to_slot,
            });
            (old_gen, old_path, staged_arc, max_seq)
        };

        // 2. Build immutable `.rseg` segment outside write lock; on failure, restore docs back
        // into active MemTable so a transient build/IO error never loses committed data.
        let build_res: Result<Option<Arc<SegmentReader>>> = if !staged_docs.is_empty() {
            let seg_id = self.next_segment_id.fetch_add(1, Ordering::Relaxed);
            let seg_path = segment_file_path(&self.dir, seg_id);
            let analysis_snap = self.analysis.read().clone();
            match build_segment_with_analysis(seg_id, &staged_docs, &seg_path, Some(&analysis_snap))
                .and_then(|_| SegmentReader::open(&seg_path))
            {
                Ok(reader) => Ok(Some(Arc::new(reader))),
                Err(e) => {
                    let _ = std::fs::remove_file(&seg_path);
                    Err(e)
                }
            }
        } else {
            Ok(None)
        };

        let new_reader_opt = match build_res {
            Ok(r) => r,
            Err(err) => {
                // Drop flushing_docs reference first so Arc::try_unwrap reclaims staged docs zero-copy.
                *self.flushing_docs.write() = None;
                let restored_docs = Arc::try_unwrap(staged_docs)
                    .unwrap_or_else(|arc| (*arc).clone());
                let mut ws = self.write_state.lock();
                for doc in restored_docs {
                    let is_still_flushing = self.primary_index.get(&doc.id).is_some_and(|e| {
                        matches!(*e, DocLocation::Flushing { wal_gen, .. } if wal_gen == old_wal_gen)
                    });
                    if is_still_flushing {
                        let meta = doc.meta;
                        let id = doc.id.clone();
                        let slot = ws.mem_docs.len();
                        ws.mem_bytes += doc.source.len() + id.len() + 64;
                        ws.mem_docs.push(doc);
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
                }
                return Err(err);
            }
        };

        // 3. Publish new segment and update primary_index atomically under write_state lock
        // so concurrent background merges cannot interleave segment list updates.
        let next_segs: Vec<Arc<SegmentReader>>;
        {
            let _ws_guard = self.write_state.lock();
            let current = self.segments.load();
            let mut updated_segs: Vec<Arc<SegmentReader>> = (**current).clone();
            if let Some(reader) = &new_reader_opt {
                updated_segs.push(reader.clone());
                self.segments.store(Arc::new(updated_segs.clone()));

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
            }
            next_segs = updated_segs;
            *self.flushing_docs.write() = None;
        }
        drop(staged_docs);

        for s in &next_segs {
            s.persist_deletes()?;
        }

        // 4. Atomically update manifest and drop obsolete WAL generation.
        self.checkpoint_seq_no.fetch_max(max_seq_in_batch, Ordering::SeqCst);
        self.write_manifest_current()?;
        let _ = std::fs::remove_file(&old_wal_path);

        Ok(true)
    }

    /// Merges a selected subset of immutable segments directly (zero JSON re-parsing, zero
    /// re-tokenization, zero `flush_lock` contention so concurrent writes and flushes never stall).
    fn merge_segments_subset(&self, segs_to_merge: Vec<Arc<SegmentReader>>) -> Result<usize> {
        let merged_count = segs_to_merge.len();
        if merged_count == 0 {
            return Ok(0);
        }

        let new_seg_id = self.next_segment_id.fetch_add(1, Ordering::Relaxed);
        let new_path = segment_file_path(&self.dir, new_seg_id);
        let live_entries: Vec<MergedDocMapEntry> =
            merge_segments_direct(new_seg_id, &segs_to_merge, &new_path)?;

        let new_reader = if !live_entries.is_empty() {
            Some(Arc::new(SegmentReader::open(&new_path)?))
        } else {
            let _ = std::fs::remove_file(&new_path);
            None
        };

        // Atomically swap merged segments under brief write_state lock so concurrent deletes/puts/flushes
        // cannot miss tombstones on the new segment, and remove merged cold entries.
        let merged_ids: hashbrown::HashSet<SegmentId> =
            segs_to_merge.iter().map(|s| s.segment_id).collect();
        {
            let _ws_guard = self.write_state.lock();
            let latest = self.segments.load();
            let mut updated_segs: Vec<Arc<SegmentReader>> = latest
                .iter()
                .filter(|s| !merged_ids.contains(&s.segment_id))
                .cloned()
                .collect();

            if let Some(ref reader) = new_reader {
                for entry in &live_entries {
                    let mut deleted_during_merge = false;
                    if let Some(mut loc) = self.primary_index.get_mut(&entry.id) {
                        match *loc {
                            DocLocation::Segment {
                                segment_id, doc_id, ..
                            } if segment_id == entry.old_seg_id && doc_id == entry.old_doc_id => {
                                *loc = DocLocation::Segment {
                                    segment_id: reader.segment_id,
                                    doc_id: entry.new_doc_id,
                                    meta: entry.meta,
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
                        reader.mark_deleted(entry.new_doc_id);
                    }
                }
                updated_segs.push(reader.clone());
            }

            {
                let mut cold = self.cold_segments.write();
                for mid in &merged_ids {
                    cold.remove(mid);
                }
            }
            self.segments.store(Arc::new(updated_segs));
        }

        if let Some(ref reader) = new_reader {
            reader.persist_deletes()?;
        }
        self.write_manifest_current()?;

        // Drop old merged segment files from disk.
        for old_seg in segs_to_merge {
            let _ = std::fs::remove_file(&old_seg.path);
            let _ = std::fs::remove_file(&old_seg.deletes_path);
        }

        Ok(merged_count)
    }

    /// Merges multiple immutable segments into at most `max_segments` compact segments, purging deleted docs.
    pub fn force_merge(&self, max_segments: usize) -> Result<usize> {
        let _merge_guard = self.merge_lock.lock();
        let target = max_segments.max(1);
        let current = self.segments.load();
        if current.len() <= target {
            return Ok(0);
        }

        let mut sorted: Vec<Arc<SegmentReader>> = (**current).clone();
        if target == 1 {
            return self.merge_segments_subset(sorted);
        }
        // Keep the `target - 1` largest segments untouched and merge the remaining smaller ones into 1.
        sorted.sort_by_key(|s| s.file_size_bytes);
        let excess = sorted.len() - (target - 1);
        let to_merge: Vec<Arc<SegmentReader>> = sorted.into_iter().take(excess).collect();
        self.merge_segments_subset(to_merge)
    }

    /// True Lucene-style **Tiered Merge Policy** (O(N log N) bounded background compaction):
    /// - Non-blocking (`try_lock` on `merge_lock`) and decoupled from `flush_lock` so writes NEVER stall.
    /// - Caps merged segment size at 1 GiB so historical large segments are NOT re-merged repeatedly.
    /// - Strictly groups similar-sized segments into balanced tiers (`seg <= max(2 MiB, base) * 8`),
    ///   preventing O(N²) merge storms where tiny 20 KB soak segments pull in a 400 MiB segment.
    pub fn maybe_background_merge(&self) -> Result<usize> {
        const MAX_MERGED_SEGMENT_BYTES: u64 = 1024 * 1024 * 1024;
        const FLOOR_SEGMENT_BYTES: u64 = 2 * 1024 * 1024;
        const MAX_TIER_SIZE_RATIO: u64 = 8;
        const MIN_TIER_MERGE_SEGMENTS: usize = 6;
        const MAX_MERGE_AT_ONCE: usize = 8;

        let Some(_merge_guard) = self.merge_lock.try_lock() else {
            return Ok(0);
        };
        let current = self.segments.load();
        if current.is_empty() {
            return Ok(0);
        }

        // 1. Immediately reclaim any segment with >= 50% tombstones (even single-segment shards)
        //    so deleted disk space & memory never stay leaked forever.
        let reclaimable: Vec<Arc<SegmentReader>> = current
            .iter()
            .filter(|s| {
                s.doc_count > 0 && (s.deleted_docs_count() as u64) * 2 >= s.doc_count as u64
            })
            .cloned()
            .collect();
        if !reclaimable.is_empty() {
            return self.merge_segments_subset(reclaimable);
        }

        // 2. Collect segments below the 1 GiB ceiling (or with >= 30% tombstones).
        let mut eligible: Vec<Arc<SegmentReader>> = current
            .iter()
            .filter(|s| {
                let del = s.deleted_docs_count();
                let high_deletes = s.doc_count > 0 && (del as u64) * 10 >= (s.doc_count as u64) * 3;
                s.file_size_bytes < MAX_MERGED_SEGMENT_BYTES || high_deletes
            })
            .cloned()
            .collect();

        if eligible.len() < MIN_TIER_MERGE_SEGMENTS {
            return Ok(0);
        }

        // 3. Sort ascending by size and pick the first balanced tier of >= MIN_TIER_MERGE_SEGMENTS
        //    similar-sized segments (sum <= 1 GiB, every member within 8x of the tier floor).
        eligible.sort_by_key(|s| s.file_size_bytes);
        for start in 0..eligible.len() {
            if eligible.len() - start < MIN_TIER_MERGE_SEGMENTS {
                break;
            }
            let base_floor = eligible[start].file_size_bytes.max(FLOOR_SEGMENT_BYTES);
            let tier_cap = base_floor.saturating_mul(MAX_TIER_SIZE_RATIO);

            let mut batch: Vec<Arc<SegmentReader>> = Vec::with_capacity(MAX_MERGE_AT_ONCE);
            let mut batch_bytes = 0u64;
            for seg in &eligible[start..] {
                if batch.len() >= MAX_MERGE_AT_ONCE {
                    break;
                }
                if seg.file_size_bytes > tier_cap {
                    break;
                }
                if !batch.is_empty()
                    && batch_bytes + seg.file_size_bytes > MAX_MERGED_SEGMENT_BYTES
                {
                    break;
                }
                batch_bytes += seg.file_size_bytes;
                batch.push(seg.clone());
            }
            if batch.len() >= MIN_TIER_MERGE_SEGMENTS {
                return self.merge_segments_subset(batch);
            }
        }
        Ok(0)
    }

    fn write_manifest_current(&self) -> Result<()> {
        let _mg = self.manifest_lock.lock();
        let segs = self.segments.load();
        self.write_manifest_locked(&segs)
    }

    fn write_manifest(&self, segs: &[Arc<SegmentReader>]) -> Result<()> {
        let _mg = self.manifest_lock.lock();
        self.write_manifest_locked(segs)
    }

    fn write_manifest_locked(&self, segs: &[Arc<SegmentReader>]) -> Result<()> {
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
        let current = self.segments.load();
        // Flush any in-memory tombstones before evicting the hot segment reader.
        if let Some(target_seg) = current.iter().find(|s| s.segment_id == seg_id) {
            target_seg.persist_deletes()?;
        }
        {
            let mut cold = self.cold_segments.write();
            cold.insert(seg_id, remote_key);
        }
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
        // Fast path without taking cold_load_lock when nothing is missing.
        {
            let cold = self.cold_segments.read();
            if cold.is_empty() {
                return;
            }
            let current = self.segments.load();
            if cold
                .keys()
                .all(|cid| current.iter().any(|s| s.segment_id == *cid))
            {
                return;
            }
        }
        let _load_guard = self.cold_load_lock.lock();
        let mut missing: Vec<(SegmentId, String)> = {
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
        // Hydrate newest segments first so newer doc versions win in primary_index.
        missing.sort_by(|a, b| b.0.cmp(&a.0));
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
                                    self.primary_index
                                        .entry(id.to_string())
                                        .and_modify(|existing| {
                                            let cur_seq = match *existing {
                                                DocLocation::MemTable { meta: m, .. }
                                                | DocLocation::Flushing { meta: m, .. }
                                                | DocLocation::Segment { meta: m, .. } => m.seq_no,
                                            };
                                            if meta.seq_no > cur_seq {
                                                *existing = DocLocation::Segment {
                                                    segment_id: seg_id,
                                                    doc_id,
                                                    meta,
                                                };
                                            }
                                        })
                                        .or_insert(DocLocation::Segment {
                                            segment_id: seg_id,
                                            doc_id,
                                            meta,
                                        });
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
            merged.sort_by_key(|s| s.segment_id);
            self.segments.store(Arc::new(merged));
        }
    }

    /// Returns currently loaded hot/in-memory segments WITHOUT triggering cold hydration (for ILM offload).
    pub fn hot_segments_snapshot(&self) -> Arc<Vec<Arc<SegmentReader>>> {
        self.segments.load_full()
    }

    pub fn cold_segment_keys(&self) -> BTreeMap<SegmentId, String> {
        self.cold_segments.read().clone()
    }

    pub fn set_primary_term(&self, term: PrimaryTerm) {
        let target = term.max(1);
        let prev = self.primary_term.fetch_max(target, Ordering::SeqCst);
        if target > prev {
            let segs = self.segments.load();
            let _ = self.write_manifest(&segs);
        }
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
        let mut record_if_newer = |id: String, meta: DocMeta, src: Vec<u8>| {
            by_id
                .entry(id)
                .and_modify(|cur| {
                    if meta.seq_no > cur.0.seq_no {
                        *cur = (meta, src.clone());
                    }
                })
                .or_insert((meta, src));
        };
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
                        record_if_newer(id.to_string(), meta, src);
                    }
                }
            }
        }
        {
            let guard = self.flushing_docs.read();
            if let Some(batch) = guard.as_ref() {
                for doc in batch.docs.iter() {
                    if doc.meta.seq_no > after_seq_no {
                        record_if_newer(doc.id.clone(), doc.meta, doc.source.clone());
                    }
                }
            }
        }
        {
            let ws = self.write_state.lock();
            for (id, &slot) in &ws.mem_live_slots {
                if let Some(d) = ws.mem_docs.get(slot) {
                    if d.meta.seq_no > after_seq_no {
                        record_if_newer(id.clone(), d.meta, d.source.clone());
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
        let mut by_id: HashMap<String, (SeqNo, Vec<u8>)> = HashMap::new();
        let mut record_if_newer = |id: String, seq: SeqNo, src: Vec<u8>| {
            by_id
                .entry(id)
                .and_modify(|cur| {
                    if seq >= cur.0 {
                        *cur = (seq, src.clone());
                    }
                })
                .or_insert((seq, src));
        };
        let segs = self.segments.load();
        for seg in segs.iter() {
            let del = seg.deleted_bitmap_clone();
            for doc_id in 0..seg.doc_count {
                if del.contains(doc_id) {
                    continue;
                }
                if let (Some(id), Some(meta)) = (seg.doc_id_str(doc_id), seg.doc_meta(doc_id)) {
                    record_if_newer(id.to_string(), meta.seq_no, seg.doc_source_bytes(doc_id)?);
                }
            }
        }
        {
            let guard = self.flushing_docs.read();
            if let Some(batch) = guard.as_ref() {
                for doc in batch.docs.iter() {
                    record_if_newer(doc.id.clone(), doc.meta.seq_no, doc.source.clone());
                }
            }
        }
        {
            let ws = self.write_state.lock();
            for (id, &slot) in &ws.mem_live_slots {
                if let Some(d) = ws.mem_docs.get(slot) {
                    record_if_newer(id.clone(), d.meta.seq_no, d.source.clone());
                }
            }
        }
        Ok(by_id.into_iter().map(|(id, (_, src))| (id, src)).collect())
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
    match (if_seq_no, if_primary_term) {
        (Some(req_seq), Some(req_term)) => match existing {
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
        },
        (None, None) => Ok(()),
        _ => Err(RsError::IllegalArgument(
            "if_seq_no and if_primary_term must both be specified together".into(),
        )),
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

    #[test]
    fn test_shard_batch_order_occ_delete_seqno_and_cold_merge_consistency() {
        struct MemColdFetcher(parking_lot::Mutex<HashMap<String, Vec<u8>>>);
        impl ColdSegmentFetcher for MemColdFetcher {
            fn fetch_segment(&self, remote_key: &str) -> Result<Vec<u8>> {
                self.0
                    .lock()
                    .get(remote_key)
                    .cloned()
                    .ok_or_else(|| RsError::Internal(format!("missing cold key {remote_key}")))
            }
        }

        let dir = tempdir().unwrap();
        let mapping = Arc::new(RwLock::new(IndexMapping::default()));
        let shard = Shard::open(
            "test_cons".into(),
            0,
            dir.path().to_path_buf(),
            mapping.clone(),
            WalSyncMode::Always,
            1000,
            1024 * 1024,
        )
        .unwrap();

        // 1. Same-batch Put followed by Delete must NOT resurrect the deleted document
        let (res, _) = shard
            .apply_batch(vec![
                ShardWriteRequest::Put {
                    id: "d1".into(),
                    source: br#"{"title":"temp"}"#.to_vec(),
                    op_type: WriteOpType::Index,
                    if_seq_no: None,
                    if_primary_term: None,
                },
                ShardWriteRequest::Delete {
                    id: "d1".into(),
                    if_seq_no: None,
                    if_primary_term: None,
                },
            ])
            .unwrap();
        assert_eq!(res[0].as_ref().unwrap().result, "created");
        assert_eq!(res[1].as_ref().unwrap().result, "deleted");
        assert!(shard.get_doc("d1").unwrap().is_none(), "deleted doc resurrected in MemTable");
        shard.refresh().unwrap();
        assert!(shard.get_doc("d1").unwrap().is_none(), "deleted doc resurrected after refresh");

        // 2. Partial OCC (only if_seq_no without if_primary_term) must be rejected
        shard
            .apply_batch(vec![ShardWriteRequest::Put {
                id: "d2".into(),
                source: br#"{"v":1}"#.to_vec(),
                op_type: WriteOpType::Index,
                if_seq_no: None,
                if_primary_term: None,
            }])
            .unwrap();
        let (occ_res, _) = shard
            .apply_batch(vec![ShardWriteRequest::Put {
                id: "d2".into(),
                source: br#"{"v":2}"#.to_vec(),
                op_type: WriteOpType::Index,
                if_seq_no: Some(999),
                if_primary_term: None,
            }])
            .unwrap();
        assert!(occ_res[0].is_err(), "partial OCC should fail with IllegalArgument");

        // 3. Delete-only refresh + restart must not regress seq_no or primary_term
        shard.refresh().unwrap();
        shard.set_primary_term(5);
        let (del_res, _) = shard
            .apply_batch(vec![ShardWriteRequest::Delete {
                id: "d2".into(),
                if_seq_no: None,
                if_primary_term: None,
            }])
            .unwrap();
        let del_seq = del_res[0].as_ref().unwrap().seq_no;
        shard.refresh().unwrap();
        drop(shard);

        let shard_reopen1 = Shard::open(
            "test_cons".into(),
            0,
            dir.path().to_path_buf(),
            mapping.clone(),
            WalSyncMode::Always,
            1000,
            1024 * 1024,
        )
        .unwrap();
        assert!(shard_reopen1.max_seq_no() >= del_seq, "seq_no regressed after delete-only refresh");
        assert!(shard_reopen1.current_primary_term() >= 5, "primary_term regressed on restart");

        // 4. Cold segment hydrate + force_merge must clean cold_segments (no 2x doc duplication)
        let fetcher = Arc::new(MemColdFetcher(parking_lot::Mutex::new(HashMap::new())));
        shard_reopen1.set_cold_fetcher(fetcher.clone());
        shard_reopen1
            .apply_batch(vec![ShardWriteRequest::Put {
                id: "c1".into(),
                source: br#"{"k":"v1"}"#.to_vec(),
                op_type: WriteOpType::Index,
                if_seq_no: None,
                if_primary_term: None,
            }])
            .unwrap();
        shard_reopen1.refresh().unwrap();
        let seg1 = shard_reopen1.segments_snapshot().last().unwrap().clone();
        let seg1_bytes = std::fs::read(&seg1.path).unwrap();
        fetcher.0.lock().insert("cold/seg1".into(), seg1_bytes);
        shard_reopen1
            .offload_segment_to_cold(seg1.segment_id, "cold/seg1".into())
            .unwrap();

        shard_reopen1
            .apply_batch(vec![ShardWriteRequest::Put {
                id: "c2".into(),
                source: br#"{"k":"v2"}"#.to_vec(),
                op_type: WriteOpType::Index,
                if_seq_no: None,
                if_primary_term: None,
            }])
            .unwrap();
        shard_reopen1.refresh().unwrap();
        assert!(shard_reopen1.segments_snapshot().len() >= 2);
        shard_reopen1.force_merge(1).unwrap();
        let after_merge = shard_reopen1.segments_snapshot();
        assert_eq!(after_merge.len(), 1, "merged cold segment was re-hydrated and duplicated docs");
        let total_live: u32 = after_merge.iter().map(|s| s.live_docs_count()).sum();
        assert_eq!(total_live, 2);
    }
}

#[cfg(test)]
#[path = "shard_tests.rs"]
mod shard_tests;
