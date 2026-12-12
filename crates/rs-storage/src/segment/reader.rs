use crate::segment::format::*;
use fst::Map;
use hashbrown::HashMap;
use memmap2::Mmap;
use parking_lot::RwLock;
use roaring::RoaringBitmap;
use rs_common::{
    DocId, Result, RsError, SegmentId, decode_u32_bitpack, decode_u32_delta_block,
};
use rs_vector::HnswIndex;
use serde::Deserialize;
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use xxhash_rust::xxh3::xxh3_64;

#[derive(Debug, Deserialize)]
struct FieldDirItem {
    name: String,
    fst_off: u64,
    fst_len: u64,
    postings_off: u64,
    postings_len: u64,
    norms_off: u64,
    norms_len: u64,
}

#[derive(Debug, Deserialize)]
struct ColDirItem {
    name: String,
    kind: u8,
    data_off: u64,
    data_len: u64,
}

struct FieldInvertedMeta {
    fst_range: (usize, usize),
    postings_range: (usize, usize),
    norms_range: (usize, usize),
}

struct ColumnMeta {
    kind: u8,
    range: (usize, usize),
}

struct StoreOffsets {
    meta_off: usize,
    id_offsets_off: usize,
    id_blob_off: usize,
    blocks_count: usize,
    block_offsets_off: usize,
    block_data_off: usize,
}

/// Decoded 128-doc posting block with Block-Max metadata for WAND/skipping.
#[derive(Debug, Clone)]
pub struct PostingBlockHeader {
    pub num_docs: u8,
    pub last_doc_id: DocId,
    pub max_tf: u32,
    pub min_norm: u16,
    pub doc_bytes_len: u32,
    pub tf_bytes_len: u32,
    pub pos_bytes_len: u32,
}

/// Streaming cursor over a term's 128-doc Block-Max posting list (zero-copy over mmap).
pub struct PostingCursor<'a> {
    data: &'a [u8],
    pos: usize,
    pub doc_freq: u32,
    pub remaining_blocks: u32,
    prev_last_doc: DocId,
    pub current_header: Option<PostingBlockHeader>,
    current_doc_slice: &'a [u8],
    current_tf_slice: &'a [u8],
    current_pos_slice: &'a [u8],
}

impl<'a> PostingCursor<'a> {
    fn new(data: &'a [u8]) -> Option<Self> {
        if data.len() < 8 {
            return None;
        }
        let doc_freq = u32::from_le_bytes(data[0..4].try_into().ok()?);
        let block_count = u32::from_le_bytes(data[4..8].try_into().ok()?);
        Some(Self {
            data,
            pos: 8,
            doc_freq,
            remaining_blocks: block_count,
            prev_last_doc: 0,
            current_header: None,
            current_doc_slice: &[],
            current_tf_slice: &[],
            current_pos_slice: &[],
        })
    }

    /// Advances to the next 128-doc block header without decoding its payload (enables Block-Max skip!).
    pub fn next_block(&mut self) -> Option<&PostingBlockHeader> {
        if self.remaining_blocks == 0 || self.pos + 23 > self.data.len() {
            self.current_header = None;
            return None;
        }
        if let Some(prev) = &self.current_header {
            self.prev_last_doc = prev.last_doc_id;
        }
        let d = &self.data[self.pos..];
        let num_docs = d[0];
        let last_doc_id = u32::from_le_bytes(d[1..5].try_into().unwrap());
        let max_tf = u32::from_le_bytes(d[5..9].try_into().unwrap());
        let min_norm = u16::from_le_bytes(d[9..11].try_into().unwrap());
        let doc_bytes_len = u32::from_le_bytes(d[11..15].try_into().unwrap());
        let tf_bytes_len = u32::from_le_bytes(d[15..19].try_into().unwrap());
        let pos_bytes_len = u32::from_le_bytes(d[19..23].try_into().unwrap());

        let doc_start = self.pos + 23;
        let tf_start = doc_start + doc_bytes_len as usize;
        let pos_start = tf_start + tf_bytes_len as usize;
        let block_end = pos_start + pos_bytes_len as usize;

        self.current_doc_slice = &self.data[doc_start..tf_start];
        self.current_tf_slice = &self.data[tf_start..pos_start];
        self.current_pos_slice = &self.data[pos_start..block_end];
        self.pos = block_end;
        self.remaining_blocks -= 1;

        self.current_header = Some(PostingBlockHeader {
            num_docs,
            last_doc_id,
            max_tf,
            min_norm,
            doc_bytes_len,
            tf_bytes_len,
            pos_bytes_len,
        });
        self.current_header.as_ref()
    }

    /// Advances over blocks without decoding until `last_doc_id >= target_doc`.
    /// Returns the number of skipped blocks (for Block-Max WAND telemetry).
    pub fn advance_to_block_ge(&mut self, target_doc: DocId) -> (bool, usize) {
        let mut skipped = 0usize;
        if let Some(hdr) = &self.current_header {
            if hdr.last_doc_id >= target_doc {
                return (true, 0);
            }
        }
        while let Some(hdr) = self.next_block() {
            if hdr.last_doc_id >= target_doc {
                return (true, skipped);
            }
            skipped += 1;
        }
        (false, skipped)
    }

    /// Decodes doc_ids of the current block into `out`.
    pub fn decode_docs(&self, out: &mut Vec<DocId>) {
        if let Some(hdr) = &self.current_header {
            decode_u32_delta_block(
                self.current_doc_slice,
                hdr.num_docs as usize,
                self.prev_last_doc,
                out,
            );
        }
    }

    /// Decodes term frequencies of the current block into `out`.
    pub fn decode_tfs(&self, out: &mut Vec<u32>) {
        if let Some(hdr) = &self.current_header {
            decode_u32_bitpack(self.current_tf_slice, hdr.num_docs as usize, out);
        }
    }

    /// Decodes per-document term positions for phrase matching.
    pub fn decode_positions(&self) -> Vec<Vec<u32>> {
        let Some(hdr) = &self.current_header else {
            return Vec::new();
        };
        let n = hdr.num_docs as usize;
        if self.current_pos_slice.is_empty() {
            return vec![Vec::new(); n];
        }
        let mut counts = Vec::with_capacity(n);
        let consumed = decode_u32_bitpack(self.current_pos_slice, n, &mut counts);
        if consumed + 4 > self.current_pos_slice.len() {
            return vec![Vec::new(); n];
        }
        let total_pos = u32::from_le_bytes(
            self.current_pos_slice[consumed..consumed + 4]
                .try_into()
                .unwrap(),
        ) as usize;
        let mut flat = Vec::with_capacity(total_pos);
        decode_u32_bitpack(&self.current_pos_slice[consumed + 4..], total_pos, &mut flat);

        let mut res = Vec::with_capacity(n);
        let mut cursor = 0usize;
        for c in counts {
            let cnt = c as usize;
            let mut list = Vec::with_capacity(cnt);
            let mut prev = 0u32;
            for _ in 0..cnt {
                if cursor < flat.len() {
                    prev += flat[cursor];
                    list.push(prev);
                    cursor += 1;
                }
            }
            res.push(list);
        }
        res
    }
}

/// Zero-copy columnar view over a single numeric `i64` / `date` column.
pub enum I64ColumnView<'a> {
    Single {
        valid_bits: &'a [u8],
        values: &'a [u8], // tightly packed LE i64
        doc_count: usize,
    },
    Multi {
        offsets: &'a [u8],
        values: &'a [u8],
        doc_count: usize,
    },
}

impl<'a> I64ColumnView<'a> {
    #[inline]
    pub fn get_first(&self, doc_id: DocId) -> Option<i64> {
        let idx = doc_id as usize;
        match self {
            I64ColumnView::Single {
                valid_bits,
                values,
                doc_count,
            } => {
                if idx >= *doc_count || (valid_bits[idx / 8] & (1u8 << (idx % 8))) == 0 {
                    return None;
                }
                let o = idx * 8;
                Some(i64::from_le_bytes(values[o..o + 8].try_into().unwrap()))
            }
            I64ColumnView::Multi {
                offsets,
                values,
                doc_count,
            } => {
                if idx >= *doc_count {
                    return None;
                }
                let start = u32::from_le_bytes(offsets[idx * 4..idx * 4 + 4].try_into().unwrap()) as usize;
                let end = u32::from_le_bytes(offsets[(idx + 1) * 4..(idx + 1) * 4 + 4].try_into().unwrap()) as usize;
                if start == end {
                    return None;
                }
                let o = start * 8;
                Some(i64::from_le_bytes(values[o..o + 8].try_into().unwrap()))
            }
        }
    }

    #[inline]
    pub fn for_each_value<F: FnMut(i64)>(&self, doc_id: DocId, mut f: F) {
        let idx = doc_id as usize;
        match self {
            I64ColumnView::Single {
                valid_bits,
                values,
                doc_count,
            } => {
                if idx < *doc_count && (valid_bits[idx / 8] & (1u8 << (idx % 8))) != 0 {
                    let o = idx * 8;
                    f(i64::from_le_bytes(values[o..o + 8].try_into().unwrap()));
                }
            }
            I64ColumnView::Multi {
                offsets,
                values,
                doc_count,
            } => {
                if idx >= *doc_count {
                    return;
                }
                let start = u32::from_le_bytes(offsets[idx * 4..idx * 4 + 4].try_into().unwrap()) as usize;
                let end = u32::from_le_bytes(offsets[(idx + 1) * 4..(idx + 1) * 4 + 4].try_into().unwrap()) as usize;
                for pos in start..end {
                    let o = pos * 8;
                    f(i64::from_le_bytes(values[o..o + 8].try_into().unwrap()));
                }
            }
        }
    }
}

/// Zero-copy columnar view over a single `f64` column.
pub enum F64ColumnView<'a> {
    Single {
        valid_bits: &'a [u8],
        values: &'a [u8],
        doc_count: usize,
    },
    Multi {
        offsets: &'a [u8],
        values: &'a [u8],
        doc_count: usize,
    },
}

impl<'a> F64ColumnView<'a> {
    #[inline]
    pub fn get_first(&self, doc_id: DocId) -> Option<f64> {
        let idx = doc_id as usize;
        match self {
            F64ColumnView::Single {
                valid_bits,
                values,
                doc_count,
            } => {
                if idx >= *doc_count || (valid_bits[idx / 8] & (1u8 << (idx % 8))) == 0 {
                    return None;
                }
                let o = idx * 8;
                Some(f64::from_le_bytes(values[o..o + 8].try_into().unwrap()))
            }
            F64ColumnView::Multi {
                offsets,
                values,
                doc_count,
            } => {
                if idx >= *doc_count {
                    return None;
                }
                let start = u32::from_le_bytes(offsets[idx * 4..idx * 4 + 4].try_into().unwrap()) as usize;
                let end = u32::from_le_bytes(offsets[(idx + 1) * 4..(idx + 1) * 4 + 4].try_into().unwrap()) as usize;
                if start == end {
                    return None;
                }
                let o = start * 8;
                Some(f64::from_le_bytes(values[o..o + 8].try_into().unwrap()))
            }
        }
    }

    #[inline]
    pub fn for_each_value<F: FnMut(f64)>(&self, doc_id: DocId, mut f: F) {
        let idx = doc_id as usize;
        match self {
            F64ColumnView::Single {
                valid_bits,
                values,
                doc_count,
            } => {
                if idx < *doc_count && (valid_bits[idx / 8] & (1u8 << (idx % 8))) != 0 {
                    let o = idx * 8;
                    f(f64::from_le_bytes(values[o..o + 8].try_into().unwrap()));
                }
            }
            F64ColumnView::Multi {
                offsets,
                values,
                doc_count,
            } => {
                if idx >= *doc_count {
                    return;
                }
                let start = u32::from_le_bytes(offsets[idx * 4..idx * 4 + 4].try_into().unwrap()) as usize;
                let end = u32::from_le_bytes(offsets[(idx + 1) * 4..(idx + 1) * 4 + 4].try_into().unwrap()) as usize;
                for pos in start..end {
                    let o = pos * 8;
                    f(f64::from_le_bytes(values[o..o + 8].try_into().unwrap()));
                }
            }
        }
    }
}

/// Zero-copy columnar view over a `bool` column.
pub struct BoolColumnView<'a> {
    valid_bits: &'a [u8],
    value_bits: &'a [u8],
    doc_count: usize,
}

impl<'a> BoolColumnView<'a> {
    #[inline]
    pub fn get(&self, doc_id: DocId) -> Option<bool> {
        let idx = doc_id as usize;
        if idx >= self.doc_count || (self.valid_bits[idx / 8] & (1u8 << (idx % 8))) == 0 {
            return None;
        }
        Some((self.value_bits[idx / 8] & (1u8 << (idx % 8))) != 0)
    }
}

/// Zero-copy dictionary-encoded Keyword column view for direct u32-ordinal aggregations & sorting.
pub struct KeywordColumnView<'a> {
    pub dict_count: usize,
    dict_offsets: &'a [u8],
    dict_blob: &'a [u8],
    kind: u8,
    ords_data: &'a [u8],
    doc_count: usize,
}

impl<'a> KeywordColumnView<'a> {
    #[inline]
    pub fn dict_str(&self, ord: u32) -> &'a str {
        let i = ord as usize;
        let s = u32::from_le_bytes(self.dict_offsets[i * 4..i * 4 + 4].try_into().unwrap()) as usize;
        let e = u32::from_le_bytes(
            self.dict_offsets[(i + 1) * 4..(i + 1) * 4 + 4]
                .try_into()
                .unwrap(),
        ) as usize;
        std::str::from_utf8(&self.dict_blob[s..e]).unwrap_or("")
    }

    #[inline]
    pub fn get_first_ord(&self, doc_id: DocId) -> Option<u32> {
        let idx = doc_id as usize;
        if idx >= self.doc_count {
            return None;
        }
        if self.kind == COL_KIND_KEYWORD_SINGLE {
            let ord = u32::from_le_bytes(
                self.ords_data[idx * 4..idx * 4 + 4].try_into().unwrap(),
            );
            if ord == u32::MAX { None } else { Some(ord) }
        } else {
            let offsets_len = (self.doc_count + 1) * 4;
            let start = u32::from_le_bytes(
                self.ords_data[idx * 4..idx * 4 + 4].try_into().unwrap(),
            ) as usize;
            let end = u32::from_le_bytes(
                self.ords_data[(idx + 1) * 4..(idx + 1) * 4 + 4]
                    .try_into()
                    .unwrap(),
            ) as usize;
            if start == end {
                return None;
            }
            let pos = offsets_len + start * 4;
            Some(u32::from_le_bytes(
                self.ords_data[pos..pos + 4].try_into().unwrap(),
            ))
        }
    }

    #[inline]
    pub fn for_each_ord<F: FnMut(u32)>(&self, doc_id: DocId, mut f: F) {
        let idx = doc_id as usize;
        if idx >= self.doc_count {
            return;
        }
        if self.kind == COL_KIND_KEYWORD_SINGLE {
            let ord = u32::from_le_bytes(
                self.ords_data[idx * 4..idx * 4 + 4].try_into().unwrap(),
            );
            if ord != u32::MAX {
                f(ord);
            }
        } else {
            let offsets_len = (self.doc_count + 1) * 4;
            let start = u32::from_le_bytes(
                self.ords_data[idx * 4..idx * 4 + 4].try_into().unwrap(),
            ) as usize;
            let end = u32::from_le_bytes(
                self.ords_data[(idx + 1) * 4..(idx + 1) * 4 + 4]
                    .try_into()
                    .unwrap(),
            ) as usize;
            for k in start..end {
                let pos = offsets_len + k * 4;
                f(u32::from_le_bytes(
                    self.ords_data[pos..pos + 4].try_into().unwrap(),
                ));
            }
        }
    }
}

/// Storage backing for an immutable `.rseg` segment: hot local `Mmap` or cold-tier fetched `Owned` bytes.
enum SegmentBacking {
    Mmap(Mmap),
    Owned(Vec<u8>),
}

impl std::ops::Deref for SegmentBacking {
    type Target = [u8];
    #[inline]
    fn deref(&self) -> &[u8] {
        match self {
            SegmentBacking::Mmap(m) => m,
            SegmentBacking::Owned(v) => v,
        }
    }
}

/// Memory-mapped (or cold-fetched) reader for an immutable `.rseg` segment paired with a mutable RoaringBitmap tombstone.
pub struct SegmentReader {
    pub segment_id: SegmentId,
    pub path: PathBuf,
    pub deletes_path: PathBuf,
    pub doc_count: u32,
    pub file_size_bytes: u64,
    pub zonemap: SegmentZoneMap,
    pub is_cold_archived: std::sync::atomic::AtomicBool,
    mmap: SegmentBacking,
    inverted_fields: HashMap<String, FieldInvertedMeta>,
    columns: HashMap<String, ColumnMeta>,
    vectors: HashMap<String, Arc<HnswIndex>>,
    store: StoreOffsets,
    deleted_docs: RwLock<RoaringBitmap>,
    deletes_persist_lock: parking_lot::Mutex<()>,
}

impl SegmentReader {
    pub fn open(path: &Path) -> Result<Self> {
        let file = File::open(path)?;
        let file_size_bytes = file.metadata()?.len();
        if file_size_bytes < RSEG_HEADER_SIZE as u64 {
            return Err(RsError::CorruptData(format!(
                "segment {} too small ({} bytes)",
                path.display(),
                file_size_bytes
            )));
        }

        // Safety: `.rseg` files are immutable once renamed into place.
        let mmap = unsafe { Mmap::map(&file)? };
        Self::from_backing(
            SegmentBacking::Mmap(mmap),
            path.to_path_buf(),
            false,
        )
    }

    /// Opens an immutable `.rseg` segment transparently from cold-tier fetched bytes (via ColdSegmentCache).
    pub fn open_from_bytes(bytes: Vec<u8>, logical_path: PathBuf) -> Result<Self> {
        if bytes.len() < RSEG_HEADER_SIZE {
            return Err(RsError::CorruptData(format!(
                "cold segment {} too small ({} bytes)",
                logical_path.display(),
                bytes.len()
            )));
        }
        Self::from_backing(SegmentBacking::Owned(bytes), logical_path, true)
    }

    fn from_backing(
        mmap: SegmentBacking,
        path: PathBuf,
        is_cold: bool,
    ) -> Result<Self> {
        let file_size_bytes = mmap.len() as u64;
        let header = SegmentHeader::from_bytes(&mmap[..RSEG_HEADER_SIZE]).ok_or_else(|| {
            RsError::CorruptData(format!("invalid .rseg header in {}", path.display()))
        })?;

        let actual_hash = xxh3_64(&mmap[RSEG_HEADER_SIZE..]);
        if actual_hash != header.checksum {
            return Err(RsError::CorruptData(format!(
                "checksum mismatch in segment {}",
                path.display()
            )));
        }

        // Parse ZoneMap
        let zm_slice = &mmap[header.zonemap_off as usize
            ..(header.zonemap_off + header.zonemap_len) as usize];
        let zonemap: SegmentZoneMap = serde_json::from_slice(zm_slice)?;

        // Parse Inverted directory
        let inv_base = header.inverted_off as usize;
        let inv_dir_len =
            u32::from_le_bytes(mmap[inv_base..inv_base + 4].try_into().unwrap()) as usize;
        let inv_dir: Vec<FieldDirItem> =
            serde_json::from_slice(&mmap[inv_base + 4..inv_base + 4 + inv_dir_len])?;
        let inv_payload_base = inv_base + 4 + inv_dir_len;
        let mut inverted_fields = HashMap::with_capacity(inv_dir.len());
        for item in inv_dir {
            inverted_fields.insert(
                item.name,
                FieldInvertedMeta {
                    fst_range: (
                        inv_payload_base + item.fst_off as usize,
                        inv_payload_base + (item.fst_off + item.fst_len) as usize,
                    ),
                    postings_range: (
                        inv_payload_base + item.postings_off as usize,
                        inv_payload_base + (item.postings_off + item.postings_len) as usize,
                    ),
                    norms_range: (
                        inv_payload_base + item.norms_off as usize,
                        inv_payload_base + (item.norms_off + item.norms_len) as usize,
                    ),
                },
            );
        }

        // Parse Columnar directory
        let col_base = header.columnar_off as usize;
        let col_dir_len =
            u32::from_le_bytes(mmap[col_base..col_base + 4].try_into().unwrap()) as usize;
        let col_dir: Vec<ColDirItem> =
            serde_json::from_slice(&mmap[col_base + 4..col_base + 4 + col_dir_len])?;
        let col_payload_base = col_base + 4 + col_dir_len;
        let mut columns = HashMap::with_capacity(col_dir.len());
        for item in col_dir {
            columns.insert(
                item.name,
                ColumnMeta {
                    kind: item.kind,
                    range: (
                        col_payload_base + item.data_off as usize,
                        col_payload_base + (item.data_off + item.data_len) as usize,
                    ),
                },
            );
        }

        // Parse Store offsets
        let store_base = header.store_off as usize;
        let n = header.doc_count as usize;
        let meta_off = store_base + 4;
        let id_offsets_off = meta_off + n * 24;
        let id_blob_off = id_offsets_off + (n + 1) * 4;
        let total_id_bytes = u32::from_le_bytes(
            mmap[id_offsets_off + n * 4..id_offsets_off + (n + 1) * 4]
                .try_into()
                .unwrap(),
        ) as usize;
        let blk_cnt_off = id_blob_off + total_id_bytes;
        let blocks_count = u32::from_le_bytes(
            mmap[blk_cnt_off..blk_cnt_off + 4].try_into().unwrap(),
        ) as usize;
        let block_offsets_off = blk_cnt_off + 4;
        let block_data_off = block_offsets_off + (blocks_count + 1) * 8;

        let store = StoreOffsets {
            meta_off,
            id_offsets_off,
            id_blob_off,
            blocks_count,
            block_offsets_off,
            block_data_off,
        };

        // Load optional HNSW + SQ8 vector indices
        let mut vectors = HashMap::new();
        if header.vector_len > 0 {
            let v_slice = &mmap[header.vector_off as usize
                ..(header.vector_off + header.vector_len) as usize];
            let raw_map: BTreeMap<String, Vec<u8>> = bincode::deserialize(v_slice)
                .map_err(|e| RsError::CorruptData(format!("corrupt vector section: {e}")))?;
            for (field, bytes) in raw_map {
                let idx = HnswIndex::from_bytes(&bytes)?;
                vectors.insert(field, Arc::new(idx));
            }
        }

        // Load tombstones if present
        let deletes_path = path.with_extension("del");
        let deleted_docs = if deletes_path.exists() {
            let del_file = File::open(&deletes_path)?;
            RoaringBitmap::deserialize_from(del_file)
                .map_err(|e| RsError::CorruptData(format!("corrupt deletes file: {e}")))?
        } else {
            RoaringBitmap::new()
        };

        Ok(Self {
            segment_id: header.segment_id,
            path: path.to_path_buf(),
            deletes_path,
            doc_count: header.doc_count,
            file_size_bytes,
            zonemap,
            is_cold_archived: std::sync::atomic::AtomicBool::new(is_cold),
            mmap,
            inverted_fields,
            columns,
            vectors,
            store,
            deleted_docs: RwLock::new(deleted_docs),
            deletes_persist_lock: parking_lot::Mutex::new(()),
        })
    }

    pub fn live_docs_count(&self) -> u32 {
        let del = self.deleted_docs.read().len() as u32;
        self.doc_count.saturating_sub(del)
    }

    pub fn deleted_docs_count(&self) -> u32 {
        self.deleted_docs.read().len() as u32
    }

    pub fn is_deleted(&self, doc_id: DocId) -> bool {
        self.deleted_docs.read().contains(doc_id)
    }

    pub fn deleted_bitmap_clone(&self) -> RoaringBitmap {
        self.deleted_docs.read().clone()
    }

    /// Marks `doc_id` as deleted in memory and persists tombstones atomically when requested.
    pub fn mark_deleted(&self, doc_id: DocId) -> bool {
        self.deleted_docs.write().insert(doc_id)
    }

    pub fn persist_deletes(&self) -> Result<()> {
        let _persist_guard = self.deletes_persist_lock.lock();
        // Clone bitmap under brief read lock so disk I/O & fsync never block concurrent writers.
        let snapshot = self.deleted_docs.read().clone();
        if snapshot.is_empty() && !self.deletes_path.exists() {
            return Ok(());
        }
        let tmp = self.deletes_path.with_extension("del.tmp");
        {
            let mut f = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&tmp)?;
            snapshot.serialize_into(&mut f)?;
            f.flush()?;
            f.sync_all()?;
        }
        std::fs::rename(&tmp, &self.deletes_path)?;
        Ok(())
    }

    // ---------- ZoneMap Pruning Helpers ----------

    pub fn may_match_keyword(&self, field: &str, value: &str) -> bool {
        match self.zonemap.keyword_blooms.get(field) {
            Some(bf) => bf.may_contain(value.as_bytes()),
            None => self.inverted_fields.contains_key(field),
        }
    }

    pub fn may_match_i64_range(&self, field: &str, min: Option<i64>, max: Option<i64>) -> bool {
        let Some(zone) = self.zonemap.i64_zones.get(field) else {
            return false;
        };
        if let Some(lo) = min {
            if zone.max < lo {
                return false;
            }
        }
        if let Some(hi) = max {
            if zone.min > hi {
                return false;
            }
        }
        true
    }

    pub fn may_match_f64_range(&self, field: &str, min: Option<f64>, max: Option<f64>) -> bool {
        let Some(zone) = self.zonemap.f64_zones.get(field) else {
            return false;
        };
        if let Some(lo) = min {
            if zone.max < lo {
                return false;
            }
        }
        if let Some(hi) = max {
            if zone.min > hi {
                return false;
            }
        }
        true
    }

    pub fn has_field(&self, field: &str) -> bool {
        self.zonemap.field_doc_counts.get(field).copied().unwrap_or(0) > 0
    }

    pub fn vector_index(&self, field: &str) -> Option<&Arc<HnswIndex>> {
        self.vectors.get(field)
    }

    /// Block-level (4096-doc) mini-zonemap pruning check for intra-segment skipping.
    #[inline]
    pub fn may_match_i64_block(
        &self,
        field: &str,
        block_idx: usize,
        lo_inc: Option<i64>,
        lo_exc: Option<i64>,
        hi_inc: Option<i64>,
        hi_exc: Option<i64>,
    ) -> bool {
        let Some(blks) = self.zonemap.block_i64_zones.get(field) else {
            return true;
        };
        let Some(Some((bmin, bmax))) = blks.get(block_idx) else {
            return false;
        };
        if let Some(lo) = lo_inc {
            if *bmax < lo {
                return false;
            }
        }
        if let Some(lo) = lo_exc {
            if *bmax <= lo {
                return false;
            }
        }
        if let Some(hi) = hi_inc {
            if *bmin > hi {
                return false;
            }
        }
        if let Some(hi) = hi_exc {
            if *bmin >= hi {
                return false;
            }
        }
        true
    }

    #[inline]
    pub fn may_match_f64_block(
        &self,
        field: &str,
        block_idx: usize,
        lo_inc: Option<f64>,
        lo_exc: Option<f64>,
        hi_inc: Option<f64>,
        hi_exc: Option<f64>,
    ) -> bool {
        let Some(blks) = self.zonemap.block_f64_zones.get(field) else {
            return true;
        };
        let Some(Some((bmin, bmax))) = blks.get(block_idx) else {
            return false;
        };
        if let Some(lo) = lo_inc {
            if *bmax < lo {
                return false;
            }
        }
        if let Some(lo) = lo_exc {
            if *bmax <= lo {
                return false;
            }
        }
        if let Some(hi) = hi_inc {
            if *bmin > hi {
                return false;
            }
        }
        if let Some(hi) = hi_exc {
            if *bmin >= hi {
                return false;
            }
        }
        true
    }

    // ---------- Inverted Index Access ----------

    pub fn term_postings(&self, field: &str, term: &str) -> Option<PostingCursor<'_>> {
        let meta = self.inverted_fields.get(field)?;
        let fst_slice = &self.mmap[meta.fst_range.0..meta.fst_range.1];
        let map = Map::new(fst_slice).ok()?;
        let rel_off = map.get(term.as_bytes())? as usize;
        let postings_slice = &self.mmap[meta.postings_range.0 + rel_off..meta.postings_range.1];
        PostingCursor::new(postings_slice)
    }

    /// Scans all terms in `field` matching a prefix using FST automaton streaming.
    pub fn terms_with_prefix(&self, field: &str, prefix: &str) -> Vec<(String, u64)> {
        let Some(meta) = self.inverted_fields.get(field) else {
            return Vec::new();
        };
        let fst_slice = &self.mmap[meta.fst_range.0..meta.fst_range.1];
        let Ok(map) = Map::new(fst_slice) else {
            return Vec::new();
        };
        use fst::{IntoStreamer, Streamer};
        let mut out = Vec::new();
        let mut stream = map.range().ge(prefix.as_bytes()).into_stream();
        while let Some((k, v)) = stream.next() {
            if !k.starts_with(prefix.as_bytes()) {
                break;
            }
            if let Ok(s) = std::str::from_utf8(k) {
                out.push((s.to_string(), v));
            }
        }
        out
    }

    /// Iterates all `(term, posting_offset)` in `field` for wildcard/regex/fuzzy queries.
    pub fn all_terms(&self, field: &str) -> Vec<(String, u64)> {
        let Some(meta) = self.inverted_fields.get(field) else {
            return Vec::new();
        };
        let fst_slice = &self.mmap[meta.fst_range.0..meta.fst_range.1];
        let Ok(map) = Map::new(fst_slice) else {
            return Vec::new();
        };
        use fst::Streamer;
        let mut out = Vec::new();
        let mut stream = map.stream();
        while let Some((k, v)) = stream.next() {
            if let Ok(s) = std::str::from_utf8(k) {
                out.push((s.to_string(), v));
            }
        }
        out
    }

    pub fn postings_at_offset(&self, field: &str, rel_off: u64) -> Option<PostingCursor<'_>> {
        let meta = self.inverted_fields.get(field)?;
        let start = meta.postings_range.0 + rel_off as usize;
        if start >= meta.postings_range.1 {
            return None;
        }
        PostingCursor::new(&self.mmap[start..meta.postings_range.1])
    }

    #[inline]
    pub fn field_norm(&self, field: &str, doc_id: DocId) -> u16 {
        let Some(meta) = self.inverted_fields.get(field) else {
            return 1;
        };
        let off = meta.norms_range.0 + (doc_id as usize) * 2;
        if off + 2 > meta.norms_range.1 {
            return 1;
        }
        u16::from_le_bytes(self.mmap[off..off + 2].try_into().unwrap()).max(1)
    }

    #[inline]
    pub fn field_avg_len(&self, field: &str) -> f32 {
        self.zonemap
            .field_avg_len
            .get(field)
            .copied()
            .unwrap_or(1.0)
            .max(1.0)
    }

    // ---------- Columnar (Fast Fields) Access ----------

    pub fn i64_column(&self, field: &str) -> Option<I64ColumnView<'_>> {
        let meta = self.columns.get(field)?;
        let data = &self.mmap[meta.range.0..meta.range.1];
        let n = self.doc_count as usize;
        match meta.kind {
            COL_KIND_I64_SINGLE => {
                let bitset_len = n.div_ceil(8);
                Some(I64ColumnView::Single {
                    valid_bits: &data[..bitset_len],
                    values: &data[bitset_len..],
                    doc_count: n,
                })
            }
            COL_KIND_I64_MULTI => {
                let offsets_len = (n + 1) * 4;
                Some(I64ColumnView::Multi {
                    offsets: &data[..offsets_len],
                    values: &data[offsets_len..],
                    doc_count: n,
                })
            }
            _ => None,
        }
    }

    pub fn f64_column(&self, field: &str) -> Option<F64ColumnView<'_>> {
        let meta = self.columns.get(field)?;
        let data = &self.mmap[meta.range.0..meta.range.1];
        let n = self.doc_count as usize;
        match meta.kind {
            COL_KIND_F64_SINGLE => {
                let bitset_len = n.div_ceil(8);
                Some(F64ColumnView::Single {
                    valid_bits: &data[..bitset_len],
                    values: &data[bitset_len..],
                    doc_count: n,
                })
            }
            COL_KIND_F64_MULTI => {
                let offsets_len = (n + 1) * 4;
                Some(F64ColumnView::Multi {
                    offsets: &data[..offsets_len],
                    values: &data[offsets_len..],
                    doc_count: n,
                })
            }
            _ => None,
        }
    }

    pub fn bool_column(&self, field: &str) -> Option<BoolColumnView<'_>> {
        let meta = self.columns.get(field)?;
        if meta.kind != COL_KIND_BOOL {
            return None;
        }
        let data = &self.mmap[meta.range.0..meta.range.1];
        let n = self.doc_count as usize;
        let bitset_len = n.div_ceil(8);
        Some(BoolColumnView {
            valid_bits: &data[..bitset_len],
            value_bits: &data[bitset_len..bitset_len * 2],
            doc_count: n,
        })
    }

    pub fn keyword_column(&self, field: &str) -> Option<KeywordColumnView<'_>> {
        let meta = self.columns.get(field)?;
        if meta.kind != COL_KIND_KEYWORD_SINGLE && meta.kind != COL_KIND_KEYWORD_MULTI {
            return None;
        }
        let data = &self.mmap[meta.range.0..meta.range.1];
        let dict_count = u32::from_le_bytes(data[0..4].try_into().unwrap()) as usize;
        let dict_offsets_start = 4;
        let dict_offsets_end = dict_offsets_start + (dict_count + 1) * 4;
        let dict_offsets = &data[dict_offsets_start..dict_offsets_end];
        let dict_blob_len = u32::from_le_bytes(
            dict_offsets[dict_count * 4..(dict_count + 1) * 4]
                .try_into()
                .unwrap(),
        ) as usize;
        let dict_blob_end = dict_offsets_end + dict_blob_len;
        Some(KeywordColumnView {
            dict_count,
            dict_offsets,
            dict_blob: &data[dict_offsets_end..dict_blob_end],
            kind: meta.kind,
            ords_data: &data[dict_blob_end..],
            doc_count: self.doc_count as usize,
        })
    }

    // ---------- Row Store (_source, _id, DocMeta) Access ----------

    pub fn doc_meta(&self, doc_id: DocId) -> Option<DocMeta> {
        if doc_id >= self.doc_count {
            return None;
        }
        let off = self.store.meta_off + (doc_id as usize) * 24;
        Some(DocMeta {
            seq_no: u64::from_le_bytes(self.mmap[off..off + 8].try_into().unwrap()),
            primary_term: u64::from_le_bytes(self.mmap[off + 8..off + 16].try_into().unwrap()),
            version: u64::from_le_bytes(self.mmap[off + 16..off + 24].try_into().unwrap()),
        })
    }

    pub fn doc_id_str(&self, doc_id: DocId) -> Option<&str> {
        if doc_id >= self.doc_count {
            return None;
        }
        let i = doc_id as usize;
        let off_base = self.store.id_offsets_off + i * 4;
        let s = u32::from_le_bytes(self.mmap[off_base..off_base + 4].try_into().unwrap()) as usize;
        let e =
            u32::from_le_bytes(self.mmap[off_base + 4..off_base + 8].try_into().unwrap()) as usize;
        std::str::from_utf8(&self.mmap[self.store.id_blob_off + s..self.store.id_blob_off + e]).ok()
    }

    /// O(1) Zstd block lookup and decompression for a document's raw `_source` JSON bytes.
    pub fn doc_source_bytes(&self, doc_id: DocId) -> Result<Vec<u8>> {
        if doc_id >= self.doc_count {
            return Err(RsError::Internal(format!("doc_id {doc_id} out of bounds")));
        }
        let blk_idx = (doc_id as usize) / STORE_BLOCK_DOCS;
        let in_blk_idx = (doc_id as usize) % STORE_BLOCK_DOCS;
        if blk_idx >= self.store.blocks_count {
            return Err(RsError::CorruptData("store block index out of range".into()));
        }

        let off_pos = self.store.block_offsets_off + blk_idx * 8;
        let b_start =
            u64::from_le_bytes(self.mmap[off_pos..off_pos + 8].try_into().unwrap()) as usize;
        let b_end =
            u64::from_le_bytes(self.mmap[off_pos + 8..off_pos + 16].try_into().unwrap()) as usize;
        let compressed =
            &self.mmap[self.store.block_data_off + b_start..self.store.block_data_off + b_end];
        let raw = zstd::stream::decode_all(compressed)
            .map_err(|e| RsError::CorruptData(format!("zstd decode failed: {e}")))?;

        let cnt = u32::from_le_bytes(raw[0..4].try_into().unwrap()) as usize;
        if in_blk_idx >= cnt {
            return Err(RsError::CorruptData("in-block doc index out of range".into()));
        }

        let mut payload_off = 4 + cnt * 4;
        let mut target_len = 0usize;
        for i in 0..=in_blk_idx {
            let l = u32::from_le_bytes(raw[4 + i * 4..4 + (i + 1) * 4].try_into().unwrap()) as usize;
            if i == in_blk_idx {
                target_len = l;
            } else {
                payload_off += l;
            }
        }
        Ok(raw[payload_off..payload_off + target_len].to_vec())
    }
}
