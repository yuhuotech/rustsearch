use rs_common::{BloomFilter, SegmentId};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub const RSEG_MAGIC_V1: &[u8; 8] = b"RSEG0001";
pub const RSEG_MAGIC_V2: &[u8; 8] = b"RSEG0002";
pub const RSEG_HEADER_SIZE: usize = 128;
pub const POSTINGS_BLOCK_SIZE: usize = 128;
pub const LEGACY_STORE_BLOCK_DOCS: usize = 64;
pub const STORE_BLOCK_DOCS: usize = 16;
pub const ZONEMAP_BLOCK_DOCS: usize = 4096;

pub const COL_KIND_I64_SINGLE: u8 = 1;
pub const COL_KIND_I64_MULTI: u8 = 2;
pub const COL_KIND_F64_SINGLE: u8 = 3;
pub const COL_KIND_F64_MULTI: u8 = 4;
pub const COL_KIND_BOOL: u8 = 5;
pub const COL_KIND_KEYWORD_SINGLE: u8 = 6;
pub const COL_KIND_KEYWORD_MULTI: u8 = 7;
pub const COL_KIND_BOOL_SET: u8 = 8;

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct SegmentHeader {
    pub segment_id: SegmentId,
    pub doc_count: u32,
    /// Number of documents packed per Zstd store block (`0` in legacy segments maps to `LEGACY_STORE_BLOCK_DOCS = 64`).
    #[serde(default)]
    pub store_block_docs: u32,
    pub zonemap_off: u64,
    pub zonemap_len: u64,
    pub inverted_off: u64,
    pub inverted_len: u64,
    pub columnar_off: u64,
    pub columnar_len: u64,
    pub store_off: u64,
    pub store_len: u64,
    pub vector_off: u64,
    pub vector_len: u64,
    pub checksum: u64,
}

impl SegmentHeader {
    pub fn to_bytes(&self) -> [u8; RSEG_HEADER_SIZE] {
        let mut buf = [0u8; RSEG_HEADER_SIZE];
        buf[0..8].copy_from_slice(RSEG_MAGIC_V2);
        buf[8..16].copy_from_slice(&self.segment_id.to_le_bytes());
        buf[16..20].copy_from_slice(&self.doc_count.to_le_bytes());
        let blk_docs = if self.store_block_docs == 0 {
            STORE_BLOCK_DOCS as u32
        } else {
            self.store_block_docs
        };
        buf[20..24].copy_from_slice(&blk_docs.to_le_bytes());
        buf[24..32].copy_from_slice(&self.zonemap_off.to_le_bytes());
        buf[32..40].copy_from_slice(&self.zonemap_len.to_le_bytes());
        buf[40..48].copy_from_slice(&self.inverted_off.to_le_bytes());
        buf[48..56].copy_from_slice(&self.inverted_len.to_le_bytes());
        buf[56..64].copy_from_slice(&self.columnar_off.to_le_bytes());
        buf[64..72].copy_from_slice(&self.columnar_len.to_le_bytes());
        buf[72..80].copy_from_slice(&self.store_off.to_le_bytes());
        buf[80..88].copy_from_slice(&self.store_len.to_le_bytes());
        buf[88..96].copy_from_slice(&self.checksum.to_le_bytes());
        buf[96..104].copy_from_slice(&self.vector_off.to_le_bytes());
        buf[104..112].copy_from_slice(&self.vector_len.to_le_bytes());
        buf
    }

    pub fn from_bytes(buf: &[u8]) -> Option<Self> {
        if buf.len() < RSEG_HEADER_SIZE {
            return None;
        }
        let is_v1 = &buf[0..8] == RSEG_MAGIC_V1;
        let is_v2 = &buf[0..8] == RSEG_MAGIC_V2;
        if !is_v1 && !is_v2 {
            return None;
        }
        let u64_at = |o: usize| u64::from_le_bytes(buf[o..o + 8].try_into().unwrap());
        let u32_at = |o: usize| u32::from_le_bytes(buf[o..o + 4].try_into().unwrap());
        let raw_blk_docs = u32_at(20);
        let store_block_docs = if raw_blk_docs == 0 {
            LEGACY_STORE_BLOCK_DOCS as u32
        } else {
            raw_blk_docs
        };
        Some(Self {
            segment_id: u64_at(8),
            doc_count: u32_at(16),
            store_block_docs,
            zonemap_off: u64_at(24),
            zonemap_len: u64_at(32),
            inverted_off: u64_at(40),
            inverted_len: u64_at(48),
            columnar_off: u64_at(56),
            columnar_len: u64_at(64),
            store_off: u64_at(72),
            store_len: u64_at(80),
            checksum: u64_at(88),
            vector_off: if is_v2 { u64_at(96) } else { 0 },
            vector_len: if is_v2 { u64_at(104) } else { 0 },
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NumericZone<T> {
    pub min: T,
    pub max: T,
    pub count: u32,
}

/// Segment-level AND 4096-doc block-level pruning metadata (always resident in memory, tiny footprint).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SegmentZoneMap {
    pub i64_zones: BTreeMap<String, NumericZone<i64>>,
    pub f64_zones: BTreeMap<String, NumericZone<f64>>,
    /// Per-4096-doc mini-zonemaps enabling intra-segment block skipping on large segments!
    #[serde(default)]
    pub block_i64_zones: BTreeMap<String, Vec<Option<(i64, i64)>>>,
    #[serde(default)]
    pub block_f64_zones: BTreeMap<String, Vec<Option<(f64, f64)>>>,
    pub keyword_blooms: BTreeMap<String, BloomFilter>,
    pub field_doc_counts: BTreeMap<String, u32>,
    pub field_avg_len: BTreeMap<String, f32>,
    #[serde(default)]
    pub vector_fields: Vec<String>,
}

/// Metadata stored per document in the row-store section.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct DocMeta {
    pub seq_no: u64,
    pub primary_term: u64,
    pub version: u64,
}
