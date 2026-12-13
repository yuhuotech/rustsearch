use crate::segment::format::*;
use byteorder::{LittleEndian, WriteBytesExt};
use hashbrown::HashMap;
use rayon::prelude::*;
use rs_common::{
    BloomFilter, DocId, Result, RsError, SegmentId, encode_u32_bitpack, encode_u32_delta_block,
};
use rs_schema::{AnalysisSettings, AnalyzerRegistry, ExtractedDoc};
use rs_vector::{HnswIndex, SimilarityMetric};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Seek, SeekFrom, Write};
use std::path::Path;
use xxhash_rust::xxh3::Xxh3;

pub(crate) const STORE_ZSTD_LEVEL: i32 = 1;

/// In-memory document staged for flushing into an immutable `.rseg` segment.
#[derive(Debug, Clone)]
pub struct StagedDoc {
    pub id: String,
    pub meta: DocMeta,
    pub source: Vec<u8>,
    pub extracted: ExtractedDoc,
}

#[derive(Default)]
pub(crate) struct PostingAccumulator {
    pub(crate) docs: Vec<DocId>,
    pub(crate) tfs: Vec<u32>,
    pub(crate) positions: Vec<Vec<u32>>,
}

/// Builds a compound `.rseg` segment file atomically (writes `.tmp`, fsyncs, then renames).
pub fn build_segment(
    segment_id: SegmentId,
    docs: &[StagedDoc],
    out_path: &Path,
) -> Result<()> {
    build_segment_with_analysis(segment_id, docs, out_path, None)
}

/// Builds a compound `.rseg` segment file applying optional per-index custom `AnalysisSettings`.
pub fn build_segment_with_analysis(
    segment_id: SegmentId,
    docs: &[StagedDoc],
    out_path: &Path,
    analysis: Option<&AnalysisSettings>,
) -> Result<()> {
    let doc_count = docs.len() as u32;
    let mut zonemap = SegmentZoneMap::default();

    // 1. Collect inverted postings, field norms, columnar buffers, and zone-map stats.
    // field -> term -> postings
    let mut inverted: BTreeMap<String, BTreeMap<String, PostingAccumulator>> = BTreeMap::new();
    // field -> per-doc token length (u16)
    let mut field_norms: BTreeMap<String, Vec<u16>> = BTreeMap::new();
    // field -> total token count across docs (for BM25 avg_len)
    let mut field_total_len: BTreeMap<String, u64> = BTreeMap::new();

    // Columnar collectors: field -> Vec<(doc_id, val)>
    let mut i64_cols: BTreeMap<String, Vec<(DocId, i64)>> = BTreeMap::new();
    let mut f64_cols: BTreeMap<String, Vec<(DocId, f64)>> = BTreeMap::new();
    let mut bool_cols: BTreeMap<String, Vec<(DocId, bool)>> = BTreeMap::new();
    let mut kw_cols: BTreeMap<String, Vec<(DocId, String)>> = BTreeMap::new();
    // Vector collectors: field -> (dims, similarity, Vec<(doc_id, Vec<f32>)>)
    let mut vec_cols: BTreeMap<String, (usize, SimilarityMetric, Vec<(DocId, Vec<f32>)>)> =
        BTreeMap::new();
    let num_zm_blocks = docs.len().div_ceil(ZONEMAP_BLOCK_DOCS);

    // Track distinct keywords per field for Bloom filter sizing.
    let mut kw_distinct: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    // Present fields per doc for `exists` inverted field ("_field_names").
    let mut field_names_postings: BTreeMap<String, PostingAccumulator> = BTreeMap::new();

    // Pre-tokenize text fields in bounded 2048-doc chunks on `compute_pool()` so peak
    // tokenization RAM stays tiny (<40 MiB) even for large 30k-doc flushes.
    const POSITION_INCREMENT_GAP: u32 = 100;
    const TOKENIZE_CHUNK_DOCS: usize = 2048;
    type DocTokenResult = (
        Vec<(String, u32)>,
        Vec<(String, String, Vec<u32>)>,
    );
    let tokenize_doc = |doc: &StagedDoc| -> DocTokenResult {
        if doc.extracted.text_fields.is_empty() {
            return (Vec::new(), Vec::new());
        }
        let mut per_doc_text_terms: HashMap<(&str, String), Vec<u32>> = HashMap::new();
        let mut per_doc_field_lens: HashMap<&str, u32> = HashMap::new();
        let mut per_doc_next_pos: HashMap<&str, u32> = HashMap::new();
        for (field, text, analyzer) in &doc.extracted.text_fields {
            let base_pos = match per_doc_next_pos.get(field.as_str()).copied() {
                Some(next) => next.saturating_add(POSITION_INCREMENT_GAP),
                None => 0,
            };
            let tokens = AnalyzerRegistry::analyze_with_settings(analyzer, text, analysis);
            let tok_len = tokens.len() as u32;
            *per_doc_field_lens.entry(field.as_str()).or_insert(0) += tok_len;
            let mut max_rel_pos: Option<u32> = None;
            for tok in tokens {
                max_rel_pos = Some(match max_rel_pos {
                    Some(m) => m.max(tok.position),
                    None => tok.position,
                });
                per_doc_text_terms
                    .entry((field.as_str(), tok.text))
                    .or_default()
                    .push(base_pos.saturating_add(tok.position));
            }
            let next_pos = match max_rel_pos {
                Some(m) => base_pos.saturating_add(m).saturating_add(1),
                None => base_pos,
            };
            per_doc_next_pos.insert(field.as_str(), next_pos);
        }
        let lens = per_doc_field_lens
            .into_iter()
            .map(|(f, l)| (f.to_string(), l))
            .collect();
        let terms = per_doc_text_terms
            .into_iter()
            .map(|((f, t), pos)| (f.to_string(), t, pos))
            .collect();
        (lens, terms)
    };

    for (chunk_idx, doc_chunk) in docs.chunks(TOKENIZE_CHUNK_DOCS).enumerate() {
        let base_doc_idx = chunk_idx * TOKENIZE_CHUNK_DOCS;
        let mut chunk_tokens: Option<Vec<DocTokenResult>> = if doc_chunk.len() >= 128 {
            Some(crate::compute_pool().install(|| doc_chunk.par_iter().map(tokenize_doc).collect()))
        } else {
            None
        };

        for (local_idx, doc) in doc_chunk.iter().enumerate() {
            let idx = base_doc_idx + local_idx;
            let doc_id = idx as DocId;

            // Track field presence.
            for fname in &doc.extracted.present_fields {
                *zonemap.field_doc_counts.entry(fname.clone()).or_insert(0) += 1;
                let acc = field_names_postings.entry(fname.clone()).or_default();
                acc.docs.push(doc_id);
                acc.tfs.push(1);
                acc.positions.push(Vec::new());
            }

            // Analyze text fields -> inverted postings with positions + norms (zero-clone move!).
            let (lens, terms) = match chunk_tokens.as_mut() {
                Some(pt) => std::mem::take(&mut pt[local_idx]),
                None => tokenize_doc(doc),
            };
            for (field, len) in lens {
                let norms = field_norms
                    .entry(field.clone())
                    .or_insert_with(|| vec![0u16; docs.len()]);
                norms[idx] = len.min(u16::MAX as u32) as u16;
                *field_total_len.entry(field).or_insert(0) += len as u64;
            }
            for (field, term, positions) in terms {
                let tf = positions.len() as u32;
                let acc = inverted
                    .entry(field)
                    .or_default()
                    .entry(term)
                    .or_default();
                acc.docs.push(doc_id);
                acc.tfs.push(tf);
                acc.positions.push(positions);
            }

            // Keyword fields -> both exact inverted postings (no positions) & dictionary columnar store.
            let mut seen_kw_doc: HashMap<(&str, &str), u32> = HashMap::new();
            for (field, val) in &doc.extracted.keyword_fields {
                kw_cols
                    .entry(field.clone())
                    .or_default()
                    .push((doc_id, val.clone()));
                kw_distinct
                    .entry(field.clone())
                    .or_default()
                    .insert(val.clone());
                *seen_kw_doc.entry((field.as_str(), val.as_str())).or_insert(0) += 1;
            }
            for ((field, val), tf) in seen_kw_doc {
                let acc = inverted
                    .entry(field.to_string())
                    .or_default()
                    .entry(val.to_string())
                    .or_default();
                acc.docs.push(doc_id);
                acc.tfs.push(tf);
                acc.positions.push(Vec::new());
                let norms = field_norms
                    .entry(field.to_string())
                    .or_insert_with(|| vec![0u16; docs.len()]);
                norms[idx] = norms[idx].saturating_add(tf.min(u16::MAX as u32) as u16);
            }

            // Numeric i64/date columns + segment & 4096-doc block zone map.
            let zm_blk = idx / ZONEMAP_BLOCK_DOCS;
            for (field, val) in &doc.extracted.i64_fields {
                i64_cols.entry(field.clone()).or_default().push((doc_id, *val));
                zonemap
                    .i64_zones
                    .entry(field.clone())
                    .and_modify(|z| {
                        if *val < z.min {
                            z.min = *val;
                        }
                        if *val > z.max {
                            z.max = *val;
                        }
                        z.count += 1;
                    })
                    .or_insert(NumericZone {
                        min: *val,
                        max: *val,
                        count: 1,
                    });
                let blks = zonemap
                    .block_i64_zones
                    .entry(field.clone())
                    .or_insert_with(|| vec![None; num_zm_blocks]);
                blks[zm_blk] = Some(match blks[zm_blk] {
                    Some((lo, hi)) => (lo.min(*val), hi.max(*val)),
                    None => (*val, *val),
                });
            }

            // Numeric f64 columns + segment & 4096-doc block zone map.
            for (field, val) in &doc.extracted.f64_fields {
                if !val.is_finite() {
                    continue;
                }
                f64_cols.entry(field.clone()).or_default().push((doc_id, *val));
                zonemap
                    .f64_zones
                    .entry(field.clone())
                    .and_modify(|z| {
                        if *val < z.min {
                            z.min = *val;
                        }
                        if *val > z.max {
                            z.max = *val;
                        }
                        z.count += 1;
                    })
                    .or_insert(NumericZone {
                        min: *val,
                        max: *val,
                        count: 1,
                    });
                let blks = zonemap
                    .block_f64_zones
                    .entry(field.clone())
                    .or_insert_with(|| vec![None; num_zm_blocks]);
                blks[zm_blk] = Some(match blks[zm_blk] {
                    Some((lo, hi)) => (lo.min(*val), hi.max(*val)),
                    None => (*val, *val),
                });
            }

            // Bool columns.
            for (field, val) in &doc.extracted.bool_fields {
                bool_cols.entry(field.clone()).or_default().push((doc_id, *val));
            }

            // Dense vector columns (for HNSW + SQ8).
            for (field, vec, sim_str) in &doc.extracted.vector_fields {
                if !vec.is_empty() {
                    let entry = vec_cols.entry(field.clone()).or_insert_with(|| {
                        (vec.len(), SimilarityMetric::from_es_str(sim_str), Vec::new())
                    });
                    if entry.0 == vec.len() {
                        entry.2.push((doc_id, vec.clone()));
                    }
                }
            }
        }
    }

    // Store `_field_names` in inverted index for O(1) `exists` query.
    if !field_names_postings.is_empty() {
        inverted.insert("_field_names".to_string(), field_names_postings);
    }

    // Build Bloom Filters for keyword fields & average field lengths for BM25.
    for (field, terms) in kw_distinct {
        let mut bf = BloomFilter::with_capacity(terms.len());
        for t in terms {
            bf.insert(t.as_bytes());
        }
        zonemap.keyword_blooms.insert(field, bf);
    }
    for (field, total_len) in field_total_len {
        let cnt = *zonemap.field_doc_counts.get(&field).unwrap_or(&1).max(&1);
        zonemap
            .field_avg_len
            .insert(field, total_len as f32 / cnt as f32);
    }

    zonemap.vector_fields = vec_cols.keys().cloned().collect();

    // 2. Stream each section directly to disk and drop its buffer before encoding the next
    //    section, keeping peak segment-build RAM strictly bounded to a single section.
    let mut writer = CompoundSegmentWriter::create(out_path)?;

    let zonemap_bytes = serde_json::to_vec(&zonemap)?;
    let zonemap_span = writer.write_section(&zonemap_bytes)?;
    drop(zonemap_bytes);

    let inverted_bytes = encode_inverted_section(&inverted, &field_norms)?;
    drop(inverted);
    drop(field_norms);
    let inverted_span = writer.write_section(&inverted_bytes)?;
    drop(inverted_bytes);

    let columnar_bytes =
        encode_columnar_section(doc_count, &i64_cols, &f64_cols, &bool_cols, &kw_cols)?;
    drop(i64_cols);
    drop(f64_cols);
    drop(bool_cols);
    drop(kw_cols);
    let columnar_span = writer.write_section(&columnar_bytes)?;
    drop(columnar_bytes);

    let store_bytes = encode_store_section(docs)?;
    let store_span = writer.write_section(&store_bytes)?;
    drop(store_bytes);

    let vector_bytes = encode_vector_section(&vec_cols)?;
    drop(vec_cols);
    let vector_span = writer.write_section(&vector_bytes)?;
    drop(vector_bytes);

    writer.finish(
        segment_id,
        doc_count,
        zonemap_span,
        inverted_span,
        columnar_span,
        store_span,
        vector_span,
    )
}

/// Streaming `.rseg` compound segment writer that computes XXH3 checksum incrementally and
/// aligns each section on 64-byte boundaries, allowing callers to free each section buffer
/// immediately after writing it.
pub(crate) struct CompoundSegmentWriter {
    w: Option<BufWriter<File>>,
    hasher: Xxh3,
    body_len: usize,
    tmp_path: std::path::PathBuf,
    out_path: std::path::PathBuf,
    finished: bool,
}

impl CompoundSegmentWriter {
    pub(crate) fn create(out_path: &Path) -> Result<Self> {
        let tmp_path = out_path.with_extension("rseg.tmp");
        let f: File = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp_path)?;
        let mut w = BufWriter::with_capacity(256 * 1024, f);
        w.write_all(&[0u8; RSEG_HEADER_SIZE])?;
        Ok(Self {
            w: Some(w),
            hasher: Xxh3::new(),
            body_len: 0,
            tmp_path,
            out_path: out_path.to_path_buf(),
            finished: false,
        })
    }

    pub(crate) fn begin_aligned_section(&mut self) -> Result<u64> {
        let w = self.w.as_mut().expect("writer open");
        let rem = (RSEG_HEADER_SIZE + self.body_len) % 64;
        if rem != 0 {
            let pad = 64 - rem;
            let zeros = [0u8; 64];
            w.write_all(&zeros[..pad])?;
            self.hasher.update(&zeros[..pad]);
            self.body_len += pad;
        }
        Ok((RSEG_HEADER_SIZE + self.body_len) as u64)
    }

    pub(crate) fn write_chunk(&mut self, data: &[u8]) -> Result<()> {
        let w = self.w.as_mut().expect("writer open");
        w.write_all(data)?;
        self.hasher.update(data);
        self.body_len += data.len();
        Ok(())
    }

    pub(crate) fn write_section(&mut self, section: &[u8]) -> Result<(u64, u64)> {
        let off = self.begin_aligned_section()?;
        self.write_chunk(section)?;
        Ok((off, section.len() as u64))
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn finish(
        mut self,
        segment_id: SegmentId,
        doc_count: u32,
        zonemap: (u64, u64),
        inverted: (u64, u64),
        columnar: (u64, u64),
        store: (u64, u64),
        vector: (u64, u64),
    ) -> Result<()> {
        let checksum = self.hasher.digest();
        let header = SegmentHeader {
            segment_id,
            doc_count,
            store_block_docs: STORE_BLOCK_DOCS as u32,
            zonemap_off: zonemap.0,
            zonemap_len: zonemap.1,
            inverted_off: inverted.0,
            inverted_len: inverted.1,
            columnar_off: columnar.0,
            columnar_len: columnar.1,
            store_off: store.0,
            store_len: store.1,
            vector_off: vector.0,
            vector_len: vector.1,
            checksum,
        };
        let mut w = self.w.take().expect("writer open");
        w.flush()?;
        let mut f = w.into_inner().map_err(|e| RsError::Io(e.into_error()))?;
        f.seek(SeekFrom::Start(0))?;
        f.write_all(&header.to_bytes())?;
        f.sync_all()?;
        drop(f);
        std::fs::rename(&self.tmp_path, &self.out_path)?;
        self.finished = true;
        Ok(())
    }
}

impl Drop for CompoundSegmentWriter {
    fn drop(&mut self) {
        if !self.finished {
            let _ = self.w.take();
            let _ = std::fs::remove_file(&self.tmp_path);
        }
    }
}

fn encode_inverted_section(
    inverted: &BTreeMap<String, BTreeMap<String, PostingAccumulator>>,
    field_norms: &BTreeMap<String, Vec<u16>>,
) -> Result<Vec<u8>> {
    struct FieldEntry {
        name: String,
        fst_bytes: Vec<u8>,
        postings_bytes: Vec<u8>,
        norms_bytes: Vec<u8>,
    }

    let fields_vec: Vec<(&String, &BTreeMap<String, PostingAccumulator>)> =
        inverted.iter().collect();
    let entries_res: Result<Vec<FieldEntry>> = crate::compute_pool().install(|| {
        fields_vec
            .into_par_iter()
            .map(|(field, terms)| {
                let mut postings_bytes = Vec::new();
                let mut fst_builder = fst::MapBuilder::memory();
                let norms_slice = field_norms.get(field).map(|v| v.as_slice());

                // BTreeMap guarantees strictly sorted UTF-8 keys required by FST.
                for (term, acc) in terms {
                    let rel_off = postings_bytes.len() as u64;
                    fst_builder
                        .insert(term.as_bytes(), rel_off)
                        .map_err(|e| RsError::Internal(format!("fst insert error: {e}")))?;
                    encode_posting_list(acc, norms_slice, &mut postings_bytes);
                }

                let fst_bytes = fst_builder
                    .into_inner()
                    .map_err(|e| RsError::Internal(format!("fst finish error: {e}")))?;

                let mut norms_bytes = Vec::new();
                if let Some(norms) = norms_slice {
                    norms_bytes.reserve(norms.len() * 2);
                    for &n in norms {
                        norms_bytes.write_u16::<LittleEndian>(n).unwrap();
                    }
                }

                Ok(FieldEntry {
                    name: field.clone(),
                    fst_bytes,
                    postings_bytes,
                    norms_bytes,
                })
            })
            .collect()
    });
    let entries = entries_res?;

    // Layout: [dir_len: u32][dir_json_bytes][concatenated payloads]
    #[derive(serde::Serialize)]
    struct FieldDirItem {
        name: String,
        fst_off: u64,
        fst_len: u64,
        postings_off: u64,
        postings_len: u64,
        norms_off: u64,
        norms_len: u64,
    }

    let mut payload = Vec::new();
    let mut dir = Vec::with_capacity(entries.len());
    for e in entries {
        let fst_off = payload.len() as u64;
        payload.extend_from_slice(&e.fst_bytes);
        let postings_off = payload.len() as u64;
        payload.extend_from_slice(&e.postings_bytes);
        let norms_off = payload.len() as u64;
        payload.extend_from_slice(&e.norms_bytes);

        dir.push(FieldDirItem {
            name: e.name,
            fst_off,
            fst_len: e.fst_bytes.len() as u64,
            postings_off,
            postings_len: e.postings_bytes.len() as u64,
            norms_off,
            norms_len: e.norms_bytes.len() as u64,
        });
    }

    let dir_bytes = serde_json::to_vec(&dir)?;
    let mut out = Vec::with_capacity(4 + dir_bytes.len() + payload.len());
    out.write_u32::<LittleEndian>(dir_bytes.len() as u32).unwrap();
    out.extend_from_slice(&dir_bytes);
    out.extend_from_slice(&payload);
    Ok(out)
}

/// Encodes one term's posting list in 128-doc Block-Max bitpacked blocks.
pub(crate) fn encode_posting_list(
    acc: &PostingAccumulator,
    norms: Option<&[u16]>,
    out: &mut Vec<u8>,
) {
    let doc_freq = acc.docs.len() as u32;
    let block_count = acc.docs.len().div_ceil(POSTINGS_BLOCK_SIZE) as u32;
    out.write_u32::<LittleEndian>(doc_freq).unwrap();
    out.write_u32::<LittleEndian>(block_count).unwrap();

    let mut prev_last_doc = 0u32;
    let mut doc_buf = Vec::new();
    let mut tf_buf = Vec::new();
    let mut pos_buf = Vec::new();

    for block_idx in 0..block_count as usize {
        let start = block_idx * POSTINGS_BLOCK_SIZE;
        let end = (start + POSTINGS_BLOCK_SIZE).min(acc.docs.len());
        let docs_slice = &acc.docs[start..end];
        let tfs_slice = &acc.tfs[start..end];
        let pos_slice = &acc.positions[start..end];

        let num_docs = docs_slice.len() as u8;
        let last_doc_id = *docs_slice.last().unwrap();
        let max_tf = tfs_slice.iter().copied().max().unwrap_or(1);
        let min_norm = if let Some(n) = norms {
            docs_slice
                .iter()
                .map(|&d| n.get(d as usize).copied().unwrap_or(1).max(1))
                .min()
                .unwrap_or(1)
        } else {
            1
        };

        doc_buf.clear();
        encode_u32_delta_block(docs_slice, prev_last_doc, &mut doc_buf);
        prev_last_doc = last_doc_id;

        tf_buf.clear();
        encode_u32_bitpack(tfs_slice, &mut tf_buf);

        pos_buf.clear();
        let has_positions = pos_slice.iter().any(|p| !p.is_empty());
        if has_positions {
            let pos_counts: Vec<u32> = pos_slice.iter().map(|p| p.len() as u32).collect();
            encode_u32_bitpack(&pos_counts, &mut pos_buf);
            let mut flat_deltas = Vec::new();
            for plist in pos_slice {
                let mut prev_p = 0u32;
                for &p in plist {
                    flat_deltas.push(p.saturating_sub(prev_p));
                    prev_p = p;
                }
            }
            pos_buf
                .write_u32::<LittleEndian>(flat_deltas.len() as u32)
                .unwrap();
            encode_u32_bitpack(&flat_deltas, &mut pos_buf);
        }

        // Block header: 23 bytes
        out.push(num_docs);
        out.write_u32::<LittleEndian>(last_doc_id).unwrap();
        out.write_u32::<LittleEndian>(max_tf).unwrap();
        out.write_u16::<LittleEndian>(min_norm).unwrap();
        out.write_u32::<LittleEndian>(doc_buf.len() as u32).unwrap();
        out.write_u32::<LittleEndian>(tf_buf.len() as u32).unwrap();
        out.write_u32::<LittleEndian>(pos_buf.len() as u32).unwrap();

        out.extend_from_slice(&doc_buf);
        out.extend_from_slice(&tf_buf);
        out.extend_from_slice(&pos_buf);
    }
}

fn encode_columnar_section(
    doc_count: u32,
    i64_cols: &BTreeMap<String, Vec<(DocId, i64)>>,
    f64_cols: &BTreeMap<String, Vec<(DocId, f64)>>,
    bool_cols: &BTreeMap<String, Vec<(DocId, bool)>>,
    kw_cols: &BTreeMap<String, Vec<(DocId, String)>>,
) -> Result<Vec<u8>> {
    #[derive(serde::Serialize)]
    struct ColDirItem {
        name: String,
        kind: u8,
        data_off: u64,
        data_len: u64,
    }

    let n = doc_count as usize;
    let bitset_len = n.div_ceil(8);
    let mut payload = Vec::new();
    let mut dir = Vec::new();

    // 1. i64 / date columns
    for (field, pairs) in i64_cols {
        let mut counts = vec![0u32; n];
        let mut is_multi = false;
        for &(d, _) in pairs {
            counts[d as usize] += 1;
            if counts[d as usize] > 1 {
                is_multi = true;
            }
        }
        let off = payload.len() as u64;
        let kind = if !is_multi {
            let mut valid = vec![0u8; bitset_len];
            let mut vals = vec![0i64; n];
            for &(d, v) in pairs {
                let di = d as usize;
                valid[di / 8] |= 1u8 << (di % 8);
                vals[di] = v;
            }
            payload.extend_from_slice(&valid);
            for v in vals {
                payload.write_i64::<LittleEndian>(v).unwrap();
            }
            COL_KIND_I64_SINGLE
        } else {
            let mut grouped: Vec<Vec<i64>> = vec![Vec::new(); n];
            for &(d, v) in pairs {
                grouped[d as usize].push(v);
            }
            let mut offset = 0u32;
            for g in &grouped {
                payload.write_u32::<LittleEndian>(offset).unwrap();
                offset += g.len() as u32;
            }
            payload.write_u32::<LittleEndian>(offset).unwrap();
            for g in grouped {
                for v in g {
                    payload.write_i64::<LittleEndian>(v).unwrap();
                }
            }
            COL_KIND_I64_MULTI
        };
        dir.push(ColDirItem {
            name: field.clone(),
            kind,
            data_off: off,
            data_len: payload.len() as u64 - off,
        });
    }

    // 2. f64 columns
    for (field, pairs) in f64_cols {
        let mut counts = vec![0u32; n];
        let mut is_multi = false;
        for &(d, _) in pairs {
            counts[d as usize] += 1;
            if counts[d as usize] > 1 {
                is_multi = true;
            }
        }
        let off = payload.len() as u64;
        let kind = if !is_multi {
            let mut valid = vec![0u8; bitset_len];
            let mut vals = vec![0f64; n];
            for &(d, v) in pairs {
                let di = d as usize;
                valid[di / 8] |= 1u8 << (di % 8);
                vals[di] = v;
            }
            payload.extend_from_slice(&valid);
            for v in vals {
                payload.write_f64::<LittleEndian>(v).unwrap();
            }
            COL_KIND_F64_SINGLE
        } else {
            let mut grouped: Vec<Vec<f64>> = vec![Vec::new(); n];
            for &(d, v) in pairs {
                grouped[d as usize].push(v);
            }
            let mut offset = 0u32;
            for g in &grouped {
                payload.write_u32::<LittleEndian>(offset).unwrap();
                offset += g.len() as u32;
            }
            payload.write_u32::<LittleEndian>(offset).unwrap();
            for g in grouped {
                for v in g {
                    payload.write_f64::<LittleEndian>(v).unwrap();
                }
            }
            COL_KIND_F64_MULTI
        };
        dir.push(ColDirItem {
            name: field.clone(),
            kind,
            data_off: off,
            data_len: payload.len() as u64 - off,
        });
    }

    // 3. bool columns (2 bitsets: has_false + has_true so multi-valued [true, false] is lossless)
    for (field, pairs) in bool_cols {
        let off = payload.len() as u64;
        let mut has_false = vec![0u8; bitset_len];
        let mut has_true = vec![0u8; bitset_len];
        for &(d, v) in pairs {
            let di = d as usize;
            if v {
                has_true[di / 8] |= 1u8 << (di % 8);
            } else {
                has_false[di / 8] |= 1u8 << (di % 8);
            }
        }
        payload.extend_from_slice(&has_false);
        payload.extend_from_slice(&has_true);
        dir.push(ColDirItem {
            name: field.clone(),
            kind: COL_KIND_BOOL_SET,
            data_off: off,
            data_len: payload.len() as u64 - off,
        });
    }

    // 4. Dictionary-encoded keyword columns (enables direct u32-ord array aggregation!)
    for (field, pairs) in kw_cols {
        let mut dict_set: BTreeSet<&str> = BTreeSet::new();
        let mut counts = vec![0u32; n];
        let mut is_multi = false;
        for (d, s) in pairs {
            dict_set.insert(s.as_str());
            counts[*d as usize] += 1;
            if counts[*d as usize] > 1 {
                is_multi = true;
            }
        }
        let dict_vec: Vec<&str> = dict_set.into_iter().collect();
        let dict_map: HashMap<&str, u32> = dict_vec
            .iter()
            .enumerate()
            .map(|(i, &s)| (s, i as u32))
            .collect();

        let off = payload.len() as u64;
        // Write sorted dictionary: [dict_count: u32][offsets: u32 * (dict_count + 1)][utf8_blob]
        payload
            .write_u32::<LittleEndian>(dict_vec.len() as u32)
            .unwrap();
        let mut str_off = 0u32;
        for s in &dict_vec {
            payload.write_u32::<LittleEndian>(str_off).unwrap();
            str_off += s.len() as u32;
        }
        payload.write_u32::<LittleEndian>(str_off).unwrap();
        for s in &dict_vec {
            payload.extend_from_slice(s.as_bytes());
        }

        let kind = if !is_multi {
            let mut ords = vec![u32::MAX; n];
            for (d, s) in pairs {
                ords[*d as usize] = dict_map[s.as_str()];
            }
            for ord in ords {
                payload.write_u32::<LittleEndian>(ord).unwrap();
            }
            COL_KIND_KEYWORD_SINGLE
        } else {
            let mut grouped: Vec<Vec<u32>> = vec![Vec::new(); n];
            for (d, s) in pairs {
                grouped[*d as usize].push(dict_map[s.as_str()]);
            }
            let mut offset = 0u32;
            for g in &grouped {
                payload.write_u32::<LittleEndian>(offset).unwrap();
                offset += g.len() as u32;
            }
            payload.write_u32::<LittleEndian>(offset).unwrap();
            for g in grouped {
                for ord in g {
                    payload.write_u32::<LittleEndian>(ord).unwrap();
                }
            }
            COL_KIND_KEYWORD_MULTI
        };

        dir.push(ColDirItem {
            name: field.clone(),
            kind,
            data_off: off,
            data_len: payload.len() as u64 - off,
        });
    }

    let dir_bytes = serde_json::to_vec(&dir)?;
    let mut out = Vec::with_capacity(4 + dir_bytes.len() + payload.len());
    out.write_u32::<LittleEndian>(dir_bytes.len() as u32).unwrap();
    out.extend_from_slice(&dir_bytes);
    out.extend_from_slice(&payload);
    Ok(out)
}

fn encode_store_section(docs: &[StagedDoc]) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    let doc_count = docs.len() as u32;
    out.write_u32::<LittleEndian>(doc_count).unwrap();

    // 1. Fixed DocMeta table: 24 bytes per doc (seq_no, primary_term, version)
    for d in docs {
        out.write_u64::<LittleEndian>(d.meta.seq_no).unwrap();
        out.write_u64::<LittleEndian>(d.meta.primary_term).unwrap();
        out.write_u64::<LittleEndian>(d.meta.version).unwrap();
    }

    // 2. Compact `_id` string table: [offsets: u32 * (doc_count + 1)][utf8_blob]
    let mut id_off = 0u32;
    for d in docs {
        out.write_u32::<LittleEndian>(id_off).unwrap();
        id_off += d.id.len() as u32;
    }
    out.write_u32::<LittleEndian>(id_off).unwrap();
    for d in docs {
        out.extend_from_slice(d.id.as_bytes());
    }

    // 3. Zstd-compressed `_source` blocks (64 docs per block, parallel across CPU cores at fast level 1)
    let block_count = docs.len().div_ceil(STORE_BLOCK_DOCS);
    let compressed_blocks: Vec<Vec<u8>> = crate::compute_pool().install(|| {
        docs.par_chunks(STORE_BLOCK_DOCS)
            .map(|chunk| {
                let est: usize =
                    4 + chunk.len() * 4 + chunk.iter().map(|d| d.source.len()).sum::<usize>();
                let mut raw_block = Vec::with_capacity(est);
                raw_block
                    .write_u32::<LittleEndian>(chunk.len() as u32)
                    .unwrap();
                for d in chunk {
                    raw_block
                        .write_u32::<LittleEndian>(d.source.len() as u32)
                        .unwrap();
                }
                for d in chunk {
                    raw_block.extend_from_slice(&d.source);
                }
                zstd::bulk::compress(&raw_block, STORE_ZSTD_LEVEL)
                    .map_err(|e| RsError::Internal(format!("zstd compress error: {e}")))
            })
            .collect::<Result<Vec<Vec<u8>>>>()
    })?;

    out.write_u32::<LittleEndian>(block_count as u32).unwrap();
    let mut blk_off = 0u64;
    for blk in &compressed_blocks {
        out.write_u64::<LittleEndian>(blk_off).unwrap();
        blk_off += blk.len() as u64;
    }
    out.write_u64::<LittleEndian>(blk_off).unwrap();
    for blk in compressed_blocks {
        out.extend_from_slice(&blk);
    }

    Ok(out)
}

pub(crate) fn encode_vector_section(
    vec_cols: &BTreeMap<String, (usize, SimilarityMetric, Vec<(DocId, Vec<f32>)>)>,
) -> Result<Vec<u8>> {
    if vec_cols.is_empty() {
        return Ok(Vec::new());
    }
    let mut map: BTreeMap<String, Vec<u8>> = BTreeMap::new();
    for (field, (dims, metric, items)) in vec_cols {
        if items.is_empty() {
            continue;
        }
        let hnsw = HnswIndex::build(*dims, *metric, items)?;
        map.insert(field.clone(), hnsw.to_bytes()?);
    }
    bincode::serialize(&map)
        .map_err(|e| RsError::Internal(format!("vector section serialize error: {e}")))
}
