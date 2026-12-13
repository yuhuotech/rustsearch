use crate::segment::format::*;
use bincode::Options;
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
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use xxhash_rust::xxh3::xxh3_64;

const MAX_STORE_BLOCK_DECOMPRESSED_BYTES: u64 = 128 * 1024 * 1024;
const MAX_VECTOR_SECTION_BYTES: u64 = 512 * 1024 * 1024;
const MAX_DECODE_POSITIONS_PER_BLOCK: usize = 2_000_000;

static NEXT_SEGMENT_CACHE_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

fn checked_section_range(
    total_len: usize,
    off: u64,
    len: u64,
    min_off: usize,
    section: &str,
) -> Result<(usize, usize)> {
    let start = usize::try_from(off)
        .map_err(|_| RsError::CorruptData(format!("{section} offset overflow: {off}")))?;
    let length = usize::try_from(len)
        .map_err(|_| RsError::CorruptData(format!("{section} length overflow: {len}")))?;
    let end = start
        .checked_add(length)
        .ok_or_else(|| RsError::CorruptData(format!("{section} range overflow")))?;
    if (length > 0 && start < min_off) || end > total_len {
        return Err(RsError::CorruptData(format!(
            "{section} range [{start}..{end}] out of bounds (file len {total_len})"
        )));
    }
    Ok((start, end))
}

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

    #[inline]
    pub fn prev_last_doc(&self) -> DocId {
        self.prev_last_doc
    }

    /// Advances blocks without decoding until `header.last_doc_id >= target_doc`, returning `None` if exhausted.
    #[inline]
    pub fn advance_block_to(&mut self, target_doc: DocId) -> Option<&PostingBlockHeader> {
        if let Some(ref h) = self.current_header {
            if h.last_doc_id >= target_doc {
                return self.current_header.as_ref();
            }
        }
        while self.next_block().is_some() {
            if self.current_header.as_ref().unwrap().last_doc_id >= target_doc {
                return self.current_header.as_ref();
            }
        }
        None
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

        let Some(doc_start) = self.pos.checked_add(23) else {
            self.current_header = None;
            return None;
        };
        let Some(tf_start) = doc_start.checked_add(doc_bytes_len as usize) else {
            self.current_header = None;
            return None;
        };
        let Some(pos_start) = tf_start.checked_add(tf_bytes_len as usize) else {
            self.current_header = None;
            return None;
        };
        let Some(block_end) = pos_start.checked_add(pos_bytes_len as usize) else {
            self.current_header = None;
            return None;
        };
        if block_end > self.data.len() {
            self.current_header = None;
            return None;
        }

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
        if consumed == 0 || consumed.saturating_add(4) > self.current_pos_slice.len() {
            return vec![Vec::new(); n];
        }
        let total_pos = u32::from_le_bytes(
            self.current_pos_slice[consumed..consumed + 4]
                .try_into()
                .unwrap(),
        ) as usize;
        if total_pos > MAX_DECODE_POSITIONS_PER_BLOCK {
            return vec![Vec::new(); n];
        }
        let mut flat = Vec::with_capacity(total_pos.min(4096));
        let pos_consumed =
            decode_u32_bitpack(&self.current_pos_slice[consumed + 4..], total_pos, &mut flat);
        if total_pos > 0 && pos_consumed == 0 {
            return vec![Vec::new(); n];
        }

        let mut res = Vec::with_capacity(n);
        let mut cursor = 0usize;
        for c in counts {
            let cnt = (c as usize).min(flat.len().saturating_sub(cursor));
            let mut list = Vec::with_capacity(cnt);
            let mut prev = 0u32;
            for _ in 0..cnt {
                prev = prev.saturating_add(flat[cursor]);
                list.push(prev);
                cursor += 1;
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
                if start >= end || end.saturating_mul(8) > values.len() {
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
                if start > end || end.saturating_mul(8) > values.len() {
                    return;
                }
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
                if start >= end || end.saturating_mul(8) > values.len() {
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
                if start > end || end.saturating_mul(8) > values.len() {
                    return;
                }
                for pos in start..end {
                    let o = pos * 8;
                    f(f64::from_le_bytes(values[o..o + 8].try_into().unwrap()));
                }
            }
        }
    }
}

/// Zero-copy columnar view over a `bool` column (supports both legacy single-value and lossless multi-value sets).
pub struct BoolColumnView<'a> {
    bits_a: &'a [u8],
    bits_b: &'a [u8],
    doc_count: usize,
    is_set_format: bool,
}

impl<'a> BoolColumnView<'a> {
    #[inline]
    pub fn contains(&self, doc_id: DocId, target: bool) -> bool {
        let idx = doc_id as usize;
        if idx >= self.doc_count {
            return false;
        }
        let mask = 1u8 << (idx % 8);
        let byte_idx = idx / 8;
        if self.is_set_format {
            if target {
                (self.bits_b[byte_idx] & mask) != 0
            } else {
                (self.bits_a[byte_idx] & mask) != 0
            }
        } else {
            (self.bits_a[byte_idx] & mask) != 0 && ((self.bits_b[byte_idx] & mask) != 0) == target
        }
    }

    #[inline]
    pub fn for_each_value<F: FnMut(bool)>(&self, doc_id: DocId, mut f: F) {
        let idx = doc_id as usize;
        if idx >= self.doc_count {
            return;
        }
        let mask = 1u8 << (idx % 8);
        let byte_idx = idx / 8;
        if self.is_set_format {
            if (self.bits_b[byte_idx] & mask) != 0 {
                f(true);
            }
            if (self.bits_a[byte_idx] & mask) != 0 {
                f(false);
            }
        } else if (self.bits_a[byte_idx] & mask) != 0 {
            f((self.bits_b[byte_idx] & mask) != 0);
        }
    }

    #[inline]
    pub fn get(&self, doc_id: DocId) -> Option<bool> {
        let idx = doc_id as usize;
        if idx >= self.doc_count {
            return None;
        }
        let mask = 1u8 << (idx % 8);
        let byte_idx = idx / 8;
        if self.is_set_format {
            if (self.bits_b[byte_idx] & mask) != 0 {
                Some(true)
            } else if (self.bits_a[byte_idx] & mask) != 0 {
                Some(false)
            } else {
                None
            }
        } else {
            if (self.bits_a[byte_idx] & mask) == 0 {
                return None;
            }
            Some((self.bits_b[byte_idx] & mask) != 0)
        }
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
        if i >= self.dict_count {
            return "";
        }
        let s = u32::from_le_bytes(self.dict_offsets[i * 4..i * 4 + 4].try_into().unwrap()) as usize;
        let e = u32::from_le_bytes(
            self.dict_offsets[(i + 1) * 4..(i + 1) * 4 + 4]
                .try_into()
                .unwrap(),
        ) as usize;
        if s > e || e > self.dict_blob.len() {
            return "";
        }
        std::str::from_utf8(&self.dict_blob[s..e]).unwrap_or("")
    }

    /// Binary search over the sorted keyword dictionary for O(log D) term-to-ordinal resolution.
    #[inline]
    pub fn lookup_ord(&self, target: &str) -> Option<u32> {
        let mut lo = 0usize;
        let mut hi = self.dict_count;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            match self.dict_str(mid as u32).cmp(target) {
                std::cmp::Ordering::Equal => return Some(mid as u32),
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
            }
        }
        None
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
            if start >= end {
                return None;
            }
            let pos = offsets_len.checked_add(start.checked_mul(4)?)?;
            if pos.checked_add(4)? > self.ords_data.len() {
                return None;
            }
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
            if start > end {
                return;
            }
            let Some(end_byte) = end.checked_mul(4).and_then(|v| offsets_len.checked_add(v)) else {
                return;
            };
            if end_byte > self.ords_data.len() {
                return;
            }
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

const STORE_BLOCK_CACHE_SLOTS: usize = 16;

/// Memory-mapped (or cold-fetched) reader for an immutable `.rseg` segment paired with a mutable RoaringBitmap tombstone.
pub struct SegmentReader {
    /// Process-unique monotonic identifier distinguishing segments across all indices and shards.
    pub cache_id: u64,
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
    store_block_docs: usize,
    deleted_docs: RwLock<RoaringBitmap>,
    deletes_version: std::sync::atomic::AtomicU64,
    persisted_deletes_version: std::sync::atomic::AtomicU64,
    deletes_persist_lock: parking_lot::Mutex<()>,
    store_block_cache: [parking_lot::Mutex<Option<(usize, Arc<Vec<u8>>)>>; STORE_BLOCK_CACHE_SLOTS],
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

        let total_len = mmap.len();

        // Parse ZoneMap
        let (zm_start, zm_end) = checked_section_range(
            total_len,
            header.zonemap_off,
            header.zonemap_len,
            RSEG_HEADER_SIZE,
            "zonemap",
        )?;
        let zonemap: SegmentZoneMap = serde_json::from_slice(&mmap[zm_start..zm_end])
            .map_err(|e| RsError::CorruptData(format!("corrupt zonemap JSON: {e}")))?;
        if zonemap.keyword_blooms.values().any(|bf| !bf.is_valid()) {
            return Err(RsError::CorruptData(format!(
                "corrupt bloom filter in segment {}",
                path.display()
            )));
        }

        // Parse Inverted directory
        let (inv_base, inv_end) = checked_section_range(
            total_len,
            header.inverted_off,
            header.inverted_len,
            RSEG_HEADER_SIZE,
            "inverted",
        )?;
        if inv_end - inv_base < 4 {
            return Err(RsError::CorruptData("truncated inverted section".into()));
        }
        let inv_dir_len =
            u32::from_le_bytes(mmap[inv_base..inv_base + 4].try_into().unwrap()) as usize;
        let inv_payload_base = inv_base
            .checked_add(4)
            .and_then(|v| v.checked_add(inv_dir_len))
            .ok_or_else(|| RsError::CorruptData("inverted dir length overflow".into()))?;
        if inv_payload_base > inv_end {
            return Err(RsError::CorruptData(
                "inverted dir extends past section end".into(),
            ));
        }
        let inv_dir: Vec<FieldDirItem> =
            serde_json::from_slice(&mmap[inv_base + 4..inv_payload_base])
                .map_err(|e| RsError::CorruptData(format!("corrupt inverted directory: {e}")))?;
        let inv_payload_len = inv_end - inv_payload_base;
        let mut inverted_fields = HashMap::with_capacity(inv_dir.len());
        for item in inv_dir {
            let (fst_s, fst_e) =
                checked_section_range(inv_payload_len, item.fst_off, item.fst_len, 0, "fst")?;
            let (post_s, post_e) = checked_section_range(
                inv_payload_len,
                item.postings_off,
                item.postings_len,
                0,
                "postings",
            )?;
            let (norm_s, norm_e) = checked_section_range(
                inv_payload_len,
                item.norms_off,
                item.norms_len,
                0,
                "norms",
            )?;
            inverted_fields.insert(
                item.name,
                FieldInvertedMeta {
                    fst_range: (inv_payload_base + fst_s, inv_payload_base + fst_e),
                    postings_range: (inv_payload_base + post_s, inv_payload_base + post_e),
                    norms_range: (inv_payload_base + norm_s, inv_payload_base + norm_e),
                },
            );
        }

        // Parse Columnar directory
        let (col_base, col_end) = checked_section_range(
            total_len,
            header.columnar_off,
            header.columnar_len,
            RSEG_HEADER_SIZE,
            "columnar",
        )?;
        if col_end - col_base < 4 {
            return Err(RsError::CorruptData("truncated columnar section".into()));
        }
        let col_dir_len =
            u32::from_le_bytes(mmap[col_base..col_base + 4].try_into().unwrap()) as usize;
        let col_payload_base = col_base
            .checked_add(4)
            .and_then(|v| v.checked_add(col_dir_len))
            .ok_or_else(|| RsError::CorruptData("columnar dir length overflow".into()))?;
        if col_payload_base > col_end {
            return Err(RsError::CorruptData(
                "columnar dir extends past section end".into(),
            ));
        }
        let col_dir: Vec<ColDirItem> =
            serde_json::from_slice(&mmap[col_base + 4..col_payload_base])
                .map_err(|e| RsError::CorruptData(format!("corrupt columnar directory: {e}")))?;
        let col_payload_len = col_end - col_payload_base;
        let mut columns = HashMap::with_capacity(col_dir.len());
        for item in col_dir {
            let (cs, ce) = checked_section_range(
                col_payload_len,
                item.data_off,
                item.data_len,
                0,
                "column",
            )?;
            columns.insert(
                item.name,
                ColumnMeta {
                    kind: item.kind,
                    range: (col_payload_base + cs, col_payload_base + ce),
                },
            );
        }

        // Parse Store offsets with full checked bounds
        let (store_base, store_end) = checked_section_range(
            total_len,
            header.store_off,
            header.store_len,
            RSEG_HEADER_SIZE,
            "store",
        )?;
        if store_end - store_base < 4 {
            return Err(RsError::CorruptData("truncated store section".into()));
        }
        let n = header.doc_count as usize;
        let meta_off = store_base + 4;
        let meta_bytes = n
            .checked_mul(24)
            .ok_or_else(|| RsError::CorruptData("store meta size overflow".into()))?;
        let id_offsets_off = meta_off
            .checked_add(meta_bytes)
            .ok_or_else(|| RsError::CorruptData("store id_offsets overflow".into()))?;
        let id_offsets_bytes = n
            .checked_add(1)
            .and_then(|v| v.checked_mul(4))
            .ok_or_else(|| RsError::CorruptData("store id_offsets bytes overflow".into()))?;
        let id_blob_off = id_offsets_off
            .checked_add(id_offsets_bytes)
            .ok_or_else(|| RsError::CorruptData("store id_blob_off overflow".into()))?;
        if id_blob_off > store_end {
            return Err(RsError::CorruptData(
                "store id offsets extend past section end".into(),
            ));
        }
        let total_id_bytes = u32::from_le_bytes(
            mmap[id_offsets_off + n * 4..id_offsets_off + (n + 1) * 4]
                .try_into()
                .unwrap(),
        ) as usize;
        let blk_cnt_off = id_blob_off
            .checked_add(total_id_bytes)
            .ok_or_else(|| RsError::CorruptData("store id blob overflow".into()))?;
        if blk_cnt_off.checked_add(4).is_none_or(|e| e > store_end) {
            return Err(RsError::CorruptData(
                "store block count extends past section end".into(),
            ));
        }
        let blocks_count = u32::from_le_bytes(
            mmap[blk_cnt_off..blk_cnt_off + 4].try_into().unwrap(),
        ) as usize;
        let block_offsets_off = blk_cnt_off + 4;
        let block_offsets_bytes = blocks_count
            .checked_add(1)
            .and_then(|v| v.checked_mul(8))
            .ok_or_else(|| RsError::CorruptData("store block offsets overflow".into()))?;
        let block_data_off = block_offsets_off
            .checked_add(block_offsets_bytes)
            .ok_or_else(|| RsError::CorruptData("store block data offset overflow".into()))?;
        if block_data_off > store_end {
            return Err(RsError::CorruptData(
                "store block offsets extend past section end".into(),
            ));
        }

        let store = StoreOffsets {
            meta_off,
            id_offsets_off,
            id_blob_off,
            blocks_count,
            block_offsets_off,
            block_data_off,
        };

        // Load optional HNSW + SQ8 vector indices with bounded bincode limit
        let mut vectors = HashMap::new();
        if header.vector_len > 0 {
            let (v_start, v_end) = checked_section_range(
                total_len,
                header.vector_off,
                header.vector_len,
                RSEG_HEADER_SIZE,
                "vector",
            )?;
            let v_slice = &mmap[v_start..v_end];
            let raw_map: BTreeMap<String, Vec<u8>> = bincode::DefaultOptions::new()
                .with_fixint_encoding()
                .allow_trailing_bytes()
                .with_limit(MAX_VECTOR_SECTION_BYTES)
                .deserialize(v_slice)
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
            cache_id: NEXT_SEGMENT_CACHE_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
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
            store_block_docs: (header.store_block_docs as usize).max(1),
            deleted_docs: RwLock::new(deleted_docs),
            deletes_version: std::sync::atomic::AtomicU64::new(0),
            persisted_deletes_version: std::sync::atomic::AtomicU64::new(0),
            deletes_persist_lock: parking_lot::Mutex::new(()),
            store_block_cache: std::array::from_fn(|_| parking_lot::Mutex::new(None)),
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

    /// Monotonic counter incremented whenever a tombstone is newly added to this segment.
    #[inline]
    pub fn deletes_version(&self) -> u64 {
        self.deletes_version
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Marks `doc_id` as deleted in memory and persists tombstones atomically when requested.
    pub fn mark_deleted(&self, doc_id: DocId) -> bool {
        let inserted = self.deleted_docs.write().insert(doc_id);
        if inserted {
            self.deletes_version
                .fetch_add(1, std::sync::atomic::Ordering::Release);
        }
        inserted
    }

    pub fn persist_deletes(&self) -> Result<()> {
        // Lock-free fast path: skip disk I/O & fsync completely when no new tombstones arrived.
        let cur_ver = self
            .deletes_version
            .load(std::sync::atomic::Ordering::Acquire);
        if cur_ver
            == self
                .persisted_deletes_version
                .load(std::sync::atomic::Ordering::Acquire)
        {
            return Ok(());
        }

        let _persist_guard = self.deletes_persist_lock.lock();
        // Capture version BEFORE taking the read-lock snapshot so `snapshot` is guaranteed
        // to include every tombstone up to and including `snap_ver`.
        let snap_ver = self
            .deletes_version
            .load(std::sync::atomic::Ordering::Acquire);
        if snap_ver
            == self
                .persisted_deletes_version
                .load(std::sync::atomic::Ordering::Acquire)
        {
            return Ok(());
        }

        // Clone bitmap under brief read lock so disk I/O & fsync never block concurrent writers.
        let snapshot = self.deleted_docs.read().clone();
        if snapshot.is_empty() && !self.deletes_path.exists() {
            self.persisted_deletes_version
                .store(snap_ver, std::sync::atomic::Ordering::Release);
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
        self.persisted_deletes_version
            .store(snap_ver, std::sync::atomic::Ordering::Release);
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
        let rel_off = usize::try_from(map.get(term.as_bytes())?).ok()?;
        let start = meta.postings_range.0.checked_add(rel_off)?;
        if start > meta.postings_range.1 {
            return None;
        }
        PostingCursor::new(&self.mmap[start..meta.postings_range.1])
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
        let rel = usize::try_from(rel_off).ok()?;
        let start = meta.postings_range.0.checked_add(rel)?;
        if start >= meta.postings_range.1 {
            return None;
        }
        PostingCursor::new(&self.mmap[start..meta.postings_range.1])
    }

    #[inline]
    pub fn field_norms_slice(&self, field: &str) -> Option<&[u8]> {
        let meta = self.inverted_fields.get(field)?;
        if meta.norms_range.1 > meta.norms_range.0 {
            Some(&self.mmap[meta.norms_range.0..meta.norms_range.1])
        } else {
            None
        }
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
    pub(crate) fn field_norm_raw(&self, field: &str, doc_id: DocId) -> u16 {
        let Some(meta) = self.inverted_fields.get(field) else {
            return 0;
        };
        let off = meta.norms_range.0 + (doc_id as usize) * 2;
        if off + 2 > meta.norms_range.1 {
            return 0;
        }
        u16::from_le_bytes(self.mmap[off..off + 2].try_into().unwrap())
    }

    pub(crate) fn inverted_field_names(&self) -> Vec<String> {
        self.inverted_fields.keys().cloned().collect()
    }

    pub(crate) fn field_fst_slice(&self, field: &str) -> Option<&[u8]> {
        let meta = self.inverted_fields.get(field)?;
        Some(&self.mmap[meta.fst_range.0..meta.fst_range.1])
    }

    pub(crate) fn has_field_norms(&self, field: &str) -> bool {
        self.inverted_fields
            .get(field)
            .is_some_and(|m| m.norms_range.1 > m.norms_range.0)
    }

    pub(crate) fn column_names_and_kinds(&self) -> Vec<(String, u8)> {
        self.columns
            .iter()
            .map(|(k, v)| (k.clone(), v.kind))
            .collect()
    }

    pub(crate) fn vector_field_names(&self) -> Vec<String> {
        self.vectors.keys().cloned().collect()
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
                let needed = bitset_len.checked_add(n.checked_mul(8)?)?;
                if data.len() < needed {
                    return None;
                }
                Some(I64ColumnView::Single {
                    valid_bits: &data[..bitset_len],
                    values: &data[bitset_len..],
                    doc_count: n,
                })
            }
            COL_KIND_I64_MULTI => {
                let offsets_len = n.checked_add(1)?.checked_mul(4)?;
                if data.len() < offsets_len {
                    return None;
                }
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
                let needed = bitset_len.checked_add(n.checked_mul(8)?)?;
                if data.len() < needed {
                    return None;
                }
                Some(F64ColumnView::Single {
                    valid_bits: &data[..bitset_len],
                    values: &data[bitset_len..],
                    doc_count: n,
                })
            }
            COL_KIND_F64_MULTI => {
                let offsets_len = n.checked_add(1)?.checked_mul(4)?;
                if data.len() < offsets_len {
                    return None;
                }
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
        let is_set_format = match meta.kind {
            COL_KIND_BOOL => false,
            COL_KIND_BOOL_SET => true,
            _ => return None,
        };
        let data = &self.mmap[meta.range.0..meta.range.1];
        let n = self.doc_count as usize;
        let bitset_len = n.div_ceil(8);
        if data.len() < bitset_len.checked_mul(2)? {
            return None;
        }
        Some(BoolColumnView {
            bits_a: &data[..bitset_len],
            bits_b: &data[bitset_len..bitset_len * 2],
            doc_count: n,
            is_set_format,
        })
    }

    pub fn keyword_column(&self, field: &str) -> Option<KeywordColumnView<'_>> {
        let meta = self.columns.get(field)?;
        if meta.kind != COL_KIND_KEYWORD_SINGLE && meta.kind != COL_KIND_KEYWORD_MULTI {
            return None;
        }
        let data = &self.mmap[meta.range.0..meta.range.1];
        if data.len() < 4 {
            return None;
        }
        let dict_count = u32::from_le_bytes(data[0..4].try_into().unwrap()) as usize;
        let dict_offsets_start: usize = 4;
        let dict_offsets_len = dict_count.checked_add(1)?.checked_mul(4)?;
        let dict_offsets_end = dict_offsets_start.checked_add(dict_offsets_len)?;
        if dict_offsets_end > data.len() {
            return None;
        }
        let dict_offsets = &data[dict_offsets_start..dict_offsets_end];
        let dict_blob_len = u32::from_le_bytes(
            dict_offsets[dict_count * 4..(dict_count + 1) * 4]
                .try_into()
                .unwrap(),
        ) as usize;
        let dict_blob_end = dict_offsets_end.checked_add(dict_blob_len)?;
        if dict_blob_end > data.len() {
            return None;
        }
        let ords_data = &data[dict_blob_end..];
        let n = self.doc_count as usize;
        let min_ords_bytes = if meta.kind == COL_KIND_KEYWORD_SINGLE {
            n.checked_mul(4)?
        } else {
            n.checked_add(1)?.checked_mul(4)?
        };
        if ords_data.len() < min_ords_bytes {
            return None;
        }
        Some(KeywordColumnView {
            dict_count,
            dict_offsets,
            dict_blob: &data[dict_offsets_end..dict_blob_end],
            kind: meta.kind,
            ords_data,
            doc_count: n,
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
        if s > e {
            return None;
        }
        let start = self.store.id_blob_off.checked_add(s)?;
        let end = self.store.id_blob_off.checked_add(e)?;
        if end > self.mmap.len() {
            return None;
        }
        std::str::from_utf8(&self.mmap[start..end]).ok()
    }

    /// Decodes a 64-doc Zstd store block using a bounded 16-slot direct-mapped cache.
    pub(crate) fn decode_store_block(&self, blk_idx: usize) -> Result<Arc<Vec<u8>>> {
        if blk_idx >= self.store.blocks_count {
            return Err(RsError::CorruptData("store block index out of range".into()));
        }
        let slot = blk_idx & (STORE_BLOCK_CACHE_SLOTS - 1);
        {
            let guard = self.store_block_cache[slot].lock();
            if let Some((cached_idx, ref data)) = *guard {
                if cached_idx == blk_idx {
                    return Ok(data.clone());
                }
            }
        }

        let off_pos = self.store.block_offsets_off + blk_idx * 8;
        let b_start = usize::try_from(u64::from_le_bytes(
            self.mmap[off_pos..off_pos + 8].try_into().unwrap(),
        ))
        .map_err(|_| RsError::CorruptData("store block start overflow".into()))?;
        let b_end = usize::try_from(u64::from_le_bytes(
            self.mmap[off_pos + 8..off_pos + 16].try_into().unwrap(),
        ))
        .map_err(|_| RsError::CorruptData("store block end overflow".into()))?;
        if b_start > b_end {
            return Err(RsError::CorruptData("inverted store block offsets".into()));
        }
        let abs_start = self
            .store
            .block_data_off
            .checked_add(b_start)
            .ok_or_else(|| RsError::CorruptData("store block start offset overflow".into()))?;
        let abs_end = self
            .store
            .block_data_off
            .checked_add(b_end)
            .ok_or_else(|| RsError::CorruptData("store block end offset overflow".into()))?;
        if abs_end > self.mmap.len() {
            return Err(RsError::CorruptData(
                "store block slice extends past end of segment".into(),
            ));
        }

        let compressed = &self.mmap[abs_start..abs_end];
        let decoder = zstd::stream::read::Decoder::new(compressed)
            .map_err(|e| RsError::CorruptData(format!("zstd decoder init failed: {e}")))?;
        let mut raw = Vec::new();
        decoder
            .take(MAX_STORE_BLOCK_DECOMPRESSED_BYTES + 1)
            .read_to_end(&mut raw)
            .map_err(|e| RsError::CorruptData(format!("zstd decode failed: {e}")))?;
        if raw.len() as u64 > MAX_STORE_BLOCK_DECOMPRESSED_BYTES {
            return Err(RsError::CorruptData(format!(
                "decompressed store block exceeds safety limit ({MAX_STORE_BLOCK_DECOMPRESSED_BYTES} bytes)"
            )));
        }

        let arc = Arc::new(raw);
        *self.store_block_cache[slot].lock() = Some((blk_idx, arc.clone()));
        Ok(arc)
    }

    /// Number of docs packed per Zstd store block in this segment.
    #[inline]
    pub fn store_block_docs(&self) -> usize {
        self.store_block_docs
    }

    /// Returns the raw Zstd-compressed bytes of store block `blk_idx` for zero-decompression
    /// block pass-through during direct segment merges.
    pub fn raw_store_block(&self, blk_idx: usize) -> Option<&[u8]> {
        if blk_idx >= self.store.blocks_count {
            return None;
        }
        let off_pos = self.store.block_offsets_off + blk_idx * 8;
        let b_start = usize::try_from(u64::from_le_bytes(
            self.mmap[off_pos..off_pos + 8].try_into().ok()?,
        ))
        .ok()?;
        let b_end = usize::try_from(u64::from_le_bytes(
            self.mmap[off_pos + 8..off_pos + 16].try_into().ok()?,
        ))
        .ok()?;
        if b_start > b_end {
            return None;
        }
        let abs_start = self.store.block_data_off.checked_add(b_start)?;
        let abs_end = self.store.block_data_off.checked_add(b_end)?;
        if abs_end > self.mmap.len() {
            return None;
        }
        Some(&self.mmap[abs_start..abs_end])
    }

    /// O(1) Zstd block lookup and bounded decompression for a document's raw `_source` JSON bytes.
    pub fn doc_source_bytes(&self, doc_id: DocId) -> Result<Vec<u8>> {
        if doc_id >= self.doc_count {
            return Err(RsError::Internal(format!("doc_id {doc_id} out of bounds")));
        }
        let blk_idx = (doc_id as usize) / self.store_block_docs;
        let in_blk_idx = (doc_id as usize) % self.store_block_docs;
        let raw = self.decode_store_block(blk_idx)?;

        if raw.len() < 4 {
            return Err(RsError::CorruptData("truncated store block header".into()));
        }
        let cnt = u32::from_le_bytes(raw[0..4].try_into().unwrap()) as usize;
        if in_blk_idx >= cnt {
            return Err(RsError::CorruptData("in-block doc index out of range".into()));
        }
        let header_end = cnt
            .checked_mul(4)
            .and_then(|v| v.checked_add(4))
            .ok_or_else(|| RsError::CorruptData("store block doc table overflow".into()))?;
        if header_end > raw.len() {
            return Err(RsError::CorruptData(
                "store block length table truncated".into(),
            ));
        }

        let mut payload_off = header_end;
        let mut target_len = 0usize;
        for i in 0..=in_blk_idx {
            let l =
                u32::from_le_bytes(raw[4 + i * 4..4 + (i + 1) * 4].try_into().unwrap()) as usize;
            if i == in_blk_idx {
                target_len = l;
            } else {
                payload_off = payload_off
                    .checked_add(l)
                    .ok_or_else(|| RsError::CorruptData("store block payload offset overflow".into()))?;
            }
        }
        let payload_end = payload_off
            .checked_add(target_len)
            .ok_or_else(|| RsError::CorruptData("store block payload length overflow".into()))?;
        if payload_end > raw.len() {
            return Err(RsError::CorruptData(
                "store block document payload truncated".into(),
            ));
        }
        Ok(raw[payload_off..payload_end].to_vec())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::segment::builder::{StagedDoc, build_segment};
    use rs_schema::{FieldMapping, FieldType, IndexMapping};
    use serde_json::json;
    use tempfile::tempdir;

    #[test]
    fn test_segment_nonfinite_float_multivalue_text_bool_and_corrupt_bounds() {
        let dir = tempdir().unwrap();

        // 1. Non-finite floats must be rejected by mapping extraction AND skipped by builder
        let mut mapping = IndexMapping::default();
        mapping
            .properties
            .insert("price".into(), FieldMapping::simple(FieldType::Double));
        let val_inf = json!({"price": "inf"});
        assert!(
            mapping.extract_document(&val_inf).is_err(),
            "mapping accepted non-finite float string 'inf'"
        );

        let mut extracted_bad = rs_schema::ExtractedDoc::default();
        extracted_bad.f64_fields.push(("price".into(), f64::INFINITY));
        extracted_bad
            .text_fields
            .push(("body".into(), "hello world".into(), "standard".into()));
        extracted_bad
            .text_fields
            .push(("body".into(), "foo bar".into(), "standard".into()));
        extracted_bad.bool_fields.push(("flags".into(), true));
        extracted_bad.bool_fields.push(("flags".into(), false));
        extracted_bad.present_fields.push("body".into());
        extracted_bad.present_fields.push("flags".into());

        let doc = StagedDoc {
            id: "1".into(),
            meta: DocMeta {
                seq_no: 1,
                primary_term: 1,
                version: 1,
            },
            source: br#"{"body":["hello world","foo bar"],"flags":[true,false]}"#.to_vec(),
            extracted: extracted_bad,
        };
        let seg_path = dir.path().join("seg_0001.rseg");
        build_segment(1, &[doc], &seg_path).unwrap();

        // Opening must succeed even though f64::INFINITY was passed to builder
        let reader = SegmentReader::open(&seg_path).unwrap();

        // 2. Multi-value text must have position_increment_gap between values
        let mut world_cur = reader.term_postings("body", "world").unwrap();
        world_cur.next_block().unwrap();
        let world_pos = world_cur.decode_positions()[0][0];
        let mut foo_cur = reader.term_postings("body", "foo").unwrap();
        foo_cur.next_block().unwrap();
        let foo_pos = foo_cur.decode_positions()[0][0];
        assert!(
            foo_pos > world_pos + 1,
            "multi-value text lacks position gap: world={world_pos}, foo={foo_pos}"
        );

        // 3. Multi-value bool [true, false] must match BOTH true and false
        let bcol = reader.bool_column("flags").unwrap();
        let mut seen = Vec::new();
        // Also verify via get/for_each once supported; right now check false wasn't lost
        if let Some(v) = bcol.get(0) {
            seen.push(v);
        }
        assert!(
            bcol.contains(0, true) && bcol.contains(0, false),
            "multi-value bool lost false value: seen={seen:?}"
        );

        // 4. Corrupted header offsets (with valid checksum) must return CorruptData, never panic
        let mut bad_bytes = std::fs::read(&seg_path).unwrap();
        // Corrupt zonemap_off to 999999 and recompute checksum
        bad_bytes[24..32].copy_from_slice(&999_999u64.to_le_bytes());
        let new_ck = xxh3_64(&bad_bytes[RSEG_HEADER_SIZE..]);
        bad_bytes[88..96].copy_from_slice(&new_ck.to_le_bytes());
        let err = SegmentReader::open_from_bytes(bad_bytes, dir.path().join("corrupt.rseg"))
            .err()
            .expect("corrupt segment should fail");
        assert!(matches!(err, RsError::CorruptData(_)), "expected CorruptData, got {err:?}");
    }
}

#[cfg(test)]
#[path = "reader_tests.rs"]
mod reader_tests;
