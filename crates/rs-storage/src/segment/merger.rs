use crate::segment::builder::{
    CompoundSegmentWriter, PostingAccumulator, STORE_ZSTD_LEVEL, encode_posting_list,
    encode_vector_section,
};
use crate::segment::format::*;
use crate::segment::reader::SegmentReader;
use byteorder::{LittleEndian, WriteBytesExt};
use fst::Streamer;
use rayon::prelude::*;
use rs_common::{BloomFilter, DocId, Result, RsError, SegmentId};
use rs_vector::SimilarityMetric;
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap};
use std::path::Path;
use std::sync::Arc;

/// Compact doc-ID remapping record returned by direct segment merge for atomic `primary_index` swap.
pub struct MergedDocMapEntry {
    pub old_seg_id: SegmentId,
    pub old_doc_id: DocId,
    pub new_doc_id: DocId,
    pub id: String,
    pub meta: DocMeta,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ColFamily {
    I64,
    F64,
    Bool,
    Keyword,
}

fn col_family(kind: u8) -> Option<ColFamily> {
    match kind {
        COL_KIND_I64_SINGLE | COL_KIND_I64_MULTI => Some(ColFamily::I64),
        COL_KIND_F64_SINGLE | COL_KIND_F64_MULTI => Some(ColFamily::F64),
        COL_KIND_BOOL | COL_KIND_BOOL_SET => Some(ColFamily::Bool),
        COL_KIND_KEYWORD_SINGLE | COL_KIND_KEYWORD_MULTI => Some(ColFamily::Keyword),
        _ => None,
    }
}

/// Directly merges multiple immutable `.rseg` segments into a single compact `.rseg` segment
/// WITHOUT decompressing `_source` for JSON parsing or re-running text/Chinese tokenization.
///
/// Peak memory is bounded to a single term's postings per worker thread rather than buffering
/// all documents in RAM as `StagedDoc`, eliminating O(N^2) RAM amplification during large merges.
pub fn merge_segments_direct(
    new_seg_id: SegmentId,
    segs: &[Arc<SegmentReader>],
    out_path: &Path,
) -> Result<Vec<MergedDocMapEntry>> {
    // 1. Compute live doc remapping across all input segments in ascending segment order.
    let mut old_to_new: Vec<Vec<u32>> = Vec::with_capacity(segs.len());
    let mut live_list: Vec<(usize, DocId)> = Vec::new();
    let mut live_entries: Vec<MergedDocMapEntry> = Vec::new();

    for (seg_idx, seg) in segs.iter().enumerate() {
        let del = seg.deleted_bitmap_clone();
        let mut map = vec![u32::MAX; seg.doc_count as usize];
        for old_d in 0..seg.doc_count {
            if del.contains(old_d) {
                continue;
            }
            let Some(id) = seg.doc_id_str(old_d) else {
                continue;
            };
            let Some(meta) = seg.doc_meta(old_d) else {
                continue;
            };
            let new_d = live_list.len() as DocId;
            map[old_d as usize] = new_d;
            live_list.push((seg_idx, old_d));
            live_entries.push(MergedDocMapEntry {
                old_seg_id: seg.segment_id,
                old_doc_id: old_d,
                new_doc_id: new_d,
                id: id.to_string(),
                meta,
            });
        }
        old_to_new.push(map);
    }

    if live_list.is_empty() {
        return Ok(Vec::new());
    }

    let new_doc_count = live_list.len() as u32;
    let mut zonemap = SegmentZoneMap::default();
    let mut writer = CompoundSegmentWriter::create(out_path)?;

    // 2. Parallel streaming K-way inverted index merge -> stream directly to disk & drop.
    let inverted_bytes = merge_inverted_section(segs, &old_to_new, &live_list, &mut zonemap)?;
    let inverted_span = writer.write_section(&inverted_bytes)?;
    drop(inverted_bytes);

    // 3. Parallel direct columnar merge -> stream directly to disk & drop.
    let columnar_bytes = merge_columnar_section(segs, &live_list, new_doc_count, &mut zonemap)?;
    let columnar_span = writer.write_section(&columnar_bytes)?;
    drop(columnar_bytes);

    // 4. Streaming Zstd store section merge (raw compressed block pass-through where aligned;
    //    writes directly to disk without building a duplicate full-store Vec<u8>).
    let store_span = stream_merged_store_section(&mut writer, segs, &live_list, &live_entries)?;

    // 5. Direct vector section merge -> stream directly to disk & drop.
    let vector_bytes = merge_vector_section(segs, &old_to_new, &mut zonemap)?;
    let vector_span = writer.write_section(&vector_bytes)?;
    drop(vector_bytes);

    // 6. Write ZoneMap (accumulated across sections 2..5) & atomically finalize `.rseg`.
    let zonemap_bytes = serde_json::to_vec(&zonemap)?;
    let zonemap_span = writer.write_section(&zonemap_bytes)?;
    drop(zonemap_bytes);

    writer.finish(
        new_seg_id,
        new_doc_count,
        zonemap_span,
        inverted_span,
        columnar_span,
        store_span,
        vector_span,
    )?;

    Ok(live_entries)
}

fn merge_inverted_section(
    segs: &[Arc<SegmentReader>],
    old_to_new: &[Vec<u32>],
    live_list: &[(usize, DocId)],
    zonemap: &mut SegmentZoneMap,
) -> Result<Vec<u8>> {
    let mut all_fields: BTreeSet<String> = BTreeSet::new();
    for seg in segs {
        for f in seg.inverted_field_names() {
            all_fields.insert(f);
        }
    }
    let field_names: Vec<String> = all_fields.into_iter().collect();

    struct MergedFieldOut {
        name: String,
        fst_bytes: Vec<u8>,
        postings_bytes: Vec<u8>,
        norms_bytes: Vec<u8>,
        total_norm_len: u64,
        norm_doc_count: u32,
        field_presence: Vec<(String, u32)>,
    }

    let merged_fields: Vec<MergedFieldOut> = crate::compute_pool().install(|| {
        field_names
            .into_par_iter()
            .map(|field| -> Result<MergedFieldOut> {
            let has_norms = segs.iter().any(|s| s.has_field_norms(&field));
            let mut norms_vec: Vec<u16> = Vec::new();
            let mut total_norm_len = 0u64;
            let mut norm_doc_count = 0u32;
            if has_norms {
                norms_vec.resize(live_list.len(), 0);
                for (new_d, &(s_idx, old_d)) in live_list.iter().enumerate() {
                    let v = segs[s_idx].field_norm_raw(&field, old_d);
                    norms_vec[new_d] = v;
                    if v > 0 {
                        total_norm_len += v as u64;
                        norm_doc_count += 1;
                    }
                }
            }
            let norms_slice = if has_norms {
                Some(norms_vec.as_slice())
            } else {
                None
            };

            // Open sorted FST streams for all source segments containing this field.
            let mut maps: Vec<(usize, fst::Map<&[u8]>)> = Vec::new();
            for (s_idx, seg) in segs.iter().enumerate() {
                if let Some(fst_slice) = seg.field_fst_slice(&field) {
                    if let Ok(m) = fst::Map::new(fst_slice) {
                        maps.push((s_idx, m));
                    }
                }
            }

            let mut streams: Vec<(usize, fst::map::Stream<'_>)> = maps
                .iter()
                .map(|(s_idx, m)| (*s_idx, m.stream()))
                .collect();

            // Min-heap over (term_bytes, stream_slot, rel_off)
            let mut heap: BinaryHeap<Reverse<(Vec<u8>, usize, u64)>> =
                BinaryHeap::with_capacity(streams.len());
            for (slot, (_, st)) in streams.iter_mut().enumerate() {
                if let Some((k, v)) = st.next() {
                    heap.push(Reverse((k.to_vec(), slot, v)));
                }
            }

            let mut postings_bytes = Vec::new();
            let mut fst_builder = fst::MapBuilder::memory();
            let mut acc = PostingAccumulator::default();
            let mut doc_buf = Vec::with_capacity(128);
            let mut tf_buf = Vec::with_capacity(128);
            let mut field_presence = Vec::new();
            let is_field_names = field == "_field_names";

            let mut cur_sources: Vec<(usize, u64)> = Vec::with_capacity(streams.len());

            while let Some(Reverse((term_bytes, first_slot, first_off))) = heap.pop() {
                cur_sources.clear();
                cur_sources.push((streams[first_slot].0, first_off));
                if let Some((nk, nv)) = streams[first_slot].1.next() {
                    heap.push(Reverse((nk.to_vec(), first_slot, nv)));
                }
                while let Some(Reverse((next_term, _, _))) = heap.peek() {
                    if next_term.as_slice() != term_bytes.as_slice() {
                        break;
                    }
                    let Reverse((_, slot, off)) = heap.pop().unwrap();
                    cur_sources.push((streams[slot].0, off));
                    if let Some((nk, nv)) = streams[slot].1.next() {
                        heap.push(Reverse((nk.to_vec(), slot, nv)));
                    }
                }
                // Ensure ascending seg_idx order so new_doc_ids are strictly ascending.
                if cur_sources.len() > 1 {
                    cur_sources.sort_unstable_by_key(|&(s_idx, _)| s_idx);
                }

                acc.docs.clear();
                acc.tfs.clear();
                acc.positions.clear();

                for &(s_idx, rel_off) in &cur_sources {
                    let Some(mut cursor) = segs[s_idx].postings_at_offset(&field, rel_off) else {
                        continue;
                    };
                    let remap = &old_to_new[s_idx];
                    while let Some(hdr) = cursor.next_block() {
                        let has_pos = hdr.pos_bytes_len > 0;
                        cursor.decode_docs(&mut doc_buf);
                        cursor.decode_tfs(&mut tf_buf);
                        if has_pos {
                            let plist = cursor.decode_positions();
                            for ((&old_d, &tf), pos) in
                                doc_buf.iter().zip(tf_buf.iter()).zip(plist.into_iter())
                            {
                                let new_d = remap[old_d as usize];
                                if new_d != u32::MAX {
                                    acc.docs.push(new_d);
                                    acc.tfs.push(tf);
                                    acc.positions.push(pos);
                                }
                            }
                        } else {
                            for (&old_d, &tf) in doc_buf.iter().zip(tf_buf.iter()) {
                                let new_d = remap[old_d as usize];
                                if new_d != u32::MAX {
                                    acc.docs.push(new_d);
                                    acc.tfs.push(tf);
                                    acc.positions.push(Vec::new());
                                }
                            }
                        }
                    }
                }

                if !acc.docs.is_empty() {
                    let rel_off = postings_bytes.len() as u64;
                    fst_builder
                        .insert(&term_bytes, rel_off)
                        .map_err(|e| RsError::Internal(format!("merge fst insert error: {e}")))?;
                    encode_posting_list(&acc, norms_slice, &mut postings_bytes);
                    if is_field_names {
                        if let Ok(fname) = std::str::from_utf8(&term_bytes) {
                            field_presence.push((fname.to_string(), acc.docs.len() as u32));
                        }
                    }
                }
            }

            let fst_bytes = fst_builder
                .into_inner()
                .map_err(|e| RsError::Internal(format!("merge fst finish error: {e}")))?;

            let mut norms_bytes = Vec::new();
            if has_norms {
                norms_bytes.reserve(norms_vec.len() * 2);
                for n in norms_vec {
                    norms_bytes.write_u16::<LittleEndian>(n).unwrap();
                }
            }

            Ok(MergedFieldOut {
                name: field,
                fst_bytes,
                postings_bytes,
                norms_bytes,
                total_norm_len,
                norm_doc_count,
                field_presence,
            })
        })
        .collect::<Result<Vec<_>>>()
    })?;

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
    let mut dir = Vec::with_capacity(merged_fields.len());
    for mf in merged_fields {
        for (fname, cnt) in mf.field_presence {
            zonemap.field_doc_counts.insert(fname, cnt);
        }
        if mf.total_norm_len > 0 && mf.name != "_field_names" {
            let cnt = zonemap
                .field_doc_counts
                .get(&mf.name)
                .copied()
                .unwrap_or(mf.norm_doc_count)
                .max(1);
            zonemap
                .field_avg_len
                .insert(mf.name.clone(), mf.total_norm_len as f32 / cnt as f32);
        }

        let fst_off = payload.len() as u64;
        payload.extend_from_slice(&mf.fst_bytes);
        let postings_off = payload.len() as u64;
        payload.extend_from_slice(&mf.postings_bytes);
        let norms_off = payload.len() as u64;
        payload.extend_from_slice(&mf.norms_bytes);

        dir.push(FieldDirItem {
            name: mf.name,
            fst_off,
            fst_len: mf.fst_bytes.len() as u64,
            postings_off,
            postings_len: mf.postings_bytes.len() as u64,
            norms_off,
            norms_len: mf.norms_bytes.len() as u64,
        });
    }

    let dir_bytes = serde_json::to_vec(&dir)?;
    let mut out = Vec::with_capacity(4 + dir_bytes.len() + payload.len());
    out.write_u32::<LittleEndian>(dir_bytes.len() as u32).unwrap();
    out.extend_from_slice(&dir_bytes);
    out.extend_from_slice(&payload);
    Ok(out)
}

fn merge_columnar_section(
    segs: &[Arc<SegmentReader>],
    live_list: &[(usize, DocId)],
    doc_count: u32,
    zonemap: &mut SegmentZoneMap,
) -> Result<Vec<u8>> {
    let mut col_map: BTreeMap<String, ColFamily> = BTreeMap::new();
    for seg in segs {
        for (name, kind) in seg.column_names_and_kinds() {
            if let Some(fam) = col_family(kind) {
                col_map.entry(name).or_insert(fam);
            }
        }
    }
    let col_specs: Vec<(String, ColFamily)> = col_map.into_iter().collect();
    let n = doc_count as usize;
    let bitset_len = n.div_ceil(8);
    let num_zm_blocks = n.div_ceil(ZONEMAP_BLOCK_DOCS);

    struct MergedColOut {
        name: String,
        kind: u8,
        bytes: Vec<u8>,
        i64_zone: Option<(NumericZone<i64>, Vec<Option<(i64, i64)>>)>,
        f64_zone: Option<(NumericZone<f64>, Vec<Option<(f64, f64)>>)>,
        kw_bloom: Option<BloomFilter>,
    }

    let cols_out: Vec<Option<MergedColOut>> = crate::compute_pool().install(|| {
        col_specs
            .into_par_iter()
            .map(|(field, fam)| -> Option<MergedColOut> {
            match fam {
                ColFamily::I64 => {
                    let views: Vec<_> = segs.iter().map(|s| s.i64_column(&field)).collect();
                    let mut is_multi = false;
                    let mut total_vals = 0usize;
                    for &(s_idx, old_d) in live_list {
                        if let Some(v) = &views[s_idx] {
                            let mut c = 0usize;
                            v.for_each_value(old_d, |_| c += 1);
                            total_vals += c;
                            if c > 1 {
                                is_multi = true;
                            }
                        }
                    }
                    if total_vals == 0 {
                        return None;
                    }
                    let mut zone = NumericZone {
                        min: i64::MAX,
                        max: i64::MIN,
                        count: 0,
                    };
                    let mut blks: Vec<Option<(i64, i64)>> = vec![None; num_zm_blocks];
                    let mut bytes = Vec::new();
                    let kind = if !is_multi {
                        let mut valid = vec![0u8; bitset_len];
                        let mut vals = vec![0i64; n];
                        for (new_d, &(s_idx, old_d)) in live_list.iter().enumerate() {
                            if let Some(v) = &views[s_idx] {
                                if let Some(val) = v.get_first(old_d) {
                                    valid[new_d / 8] |= 1u8 << (new_d % 8);
                                    vals[new_d] = val;
                                    if val < zone.min { zone.min = val; }
                                    if val > zone.max { zone.max = val; }
                                    zone.count += 1;
                                    let b = new_d / ZONEMAP_BLOCK_DOCS;
                                    blks[b] = Some(match blks[b] {
                                        Some((lo, hi)) => (lo.min(val), hi.max(val)),
                                        None => (val, val),
                                    });
                                }
                            }
                        }
                        bytes.reserve(bitset_len + n * 8);
                        bytes.extend_from_slice(&valid);
                        for val in vals {
                            bytes.write_i64::<LittleEndian>(val).unwrap();
                        }
                        COL_KIND_I64_SINGLE
                    } else {
                        let mut offsets = Vec::with_capacity(n + 1);
                        let mut flat = Vec::with_capacity(total_vals);
                        for (new_d, &(s_idx, old_d)) in live_list.iter().enumerate() {
                            offsets.push(flat.len() as u32);
                            if let Some(v) = &views[s_idx] {
                                let b = new_d / ZONEMAP_BLOCK_DOCS;
                                v.for_each_value(old_d, |val| {
                                    flat.push(val);
                                    if val < zone.min { zone.min = val; }
                                    if val > zone.max { zone.max = val; }
                                    zone.count += 1;
                                    blks[b] = Some(match blks[b] {
                                        Some((lo, hi)) => (lo.min(val), hi.max(val)),
                                        None => (val, val),
                                    });
                                });
                            }
                        }
                        offsets.push(flat.len() as u32);
                        bytes.reserve(offsets.len() * 4 + flat.len() * 8);
                        for off in offsets {
                            bytes.write_u32::<LittleEndian>(off).unwrap();
                        }
                        for val in flat {
                            bytes.write_i64::<LittleEndian>(val).unwrap();
                        }
                        COL_KIND_I64_MULTI
                    };
                    Some(MergedColOut {
                        name: field,
                        kind,
                        bytes,
                        i64_zone: Some((zone, blks)),
                        f64_zone: None,
                        kw_bloom: None,
                    })
                }
                ColFamily::F64 => {
                    let views: Vec<_> = segs.iter().map(|s| s.f64_column(&field)).collect();
                    let mut is_multi = false;
                    let mut total_vals = 0usize;
                    for &(s_idx, old_d) in live_list {
                        if let Some(v) = &views[s_idx] {
                            let mut c = 0usize;
                            v.for_each_value(old_d, |_| c += 1);
                            total_vals += c;
                            if c > 1 {
                                is_multi = true;
                            }
                        }
                    }
                    if total_vals == 0 {
                        return None;
                    }
                    let mut zone = NumericZone {
                        min: f64::INFINITY,
                        max: f64::NEG_INFINITY,
                        count: 0,
                    };
                    let mut blks: Vec<Option<(f64, f64)>> = vec![None; num_zm_blocks];
                    let mut bytes = Vec::new();
                    let kind = if !is_multi {
                        let mut valid = vec![0u8; bitset_len];
                        let mut vals = vec![0f64; n];
                        for (new_d, &(s_idx, old_d)) in live_list.iter().enumerate() {
                            if let Some(v) = &views[s_idx] {
                                if let Some(val) = v.get_first(old_d) {
                                    if val.is_finite() {
                                        valid[new_d / 8] |= 1u8 << (new_d % 8);
                                        vals[new_d] = val;
                                        if val < zone.min { zone.min = val; }
                                        if val > zone.max { zone.max = val; }
                                        zone.count += 1;
                                        let b = new_d / ZONEMAP_BLOCK_DOCS;
                                        blks[b] = Some(match blks[b] {
                                            Some((lo, hi)) => (lo.min(val), hi.max(val)),
                                            None => (val, val),
                                        });
                                    }
                                }
                            }
                        }
                        bytes.reserve(bitset_len + n * 8);
                        bytes.extend_from_slice(&valid);
                        for val in vals {
                            bytes.write_f64::<LittleEndian>(val).unwrap();
                        }
                        COL_KIND_F64_SINGLE
                    } else {
                        let mut offsets = Vec::with_capacity(n + 1);
                        let mut flat = Vec::with_capacity(total_vals);
                        for (new_d, &(s_idx, old_d)) in live_list.iter().enumerate() {
                            offsets.push(flat.len() as u32);
                            if let Some(v) = &views[s_idx] {
                                let b = new_d / ZONEMAP_BLOCK_DOCS;
                                v.for_each_value(old_d, |val| {
                                    if val.is_finite() {
                                        flat.push(val);
                                        if val < zone.min { zone.min = val; }
                                        if val > zone.max { zone.max = val; }
                                        zone.count += 1;
                                        blks[b] = Some(match blks[b] {
                                            Some((lo, hi)) => (lo.min(val), hi.max(val)),
                                            None => (val, val),
                                        });
                                    }
                                });
                            }
                        }
                        offsets.push(flat.len() as u32);
                        bytes.reserve(offsets.len() * 4 + flat.len() * 8);
                        for off in offsets {
                            bytes.write_u32::<LittleEndian>(off).unwrap();
                        }
                        for val in flat {
                            bytes.write_f64::<LittleEndian>(val).unwrap();
                        }
                        COL_KIND_F64_MULTI
                    };
                    if zone.count == 0 {
                        return None;
                    }
                    Some(MergedColOut {
                        name: field,
                        kind,
                        bytes,
                        i64_zone: None,
                        f64_zone: Some((zone, blks)),
                        kw_bloom: None,
                    })
                }
                ColFamily::Bool => {
                    let views: Vec<_> = segs.iter().map(|s| s.bool_column(&field)).collect();
                    let mut has_false = vec![0u8; bitset_len];
                    let mut has_true = vec![0u8; bitset_len];
                    let mut any = false;
                    for (new_d, &(s_idx, old_d)) in live_list.iter().enumerate() {
                        if let Some(v) = &views[s_idx] {
                            v.for_each_value(old_d, |b| {
                                any = true;
                                if b {
                                    has_true[new_d / 8] |= 1u8 << (new_d % 8);
                                } else {
                                    has_false[new_d / 8] |= 1u8 << (new_d % 8);
                                }
                            });
                        }
                    }
                    if !any {
                        return None;
                    }
                    let mut bytes = Vec::with_capacity(bitset_len * 2);
                    bytes.extend_from_slice(&has_false);
                    bytes.extend_from_slice(&has_true);
                    Some(MergedColOut {
                        name: field,
                        kind: COL_KIND_BOOL_SET,
                        bytes,
                        i64_zone: None,
                        f64_zone: None,
                        kw_bloom: None,
                    })
                }
                ColFamily::Keyword => {
                    let views: Vec<_> = segs.iter().map(|s| s.keyword_column(&field)).collect();
                    let mut used_ords: Vec<Vec<bool>> = views
                        .iter()
                        .map(|v| vec![false; v.as_ref().map(|x| x.dict_count).unwrap_or(0)])
                        .collect();
                    let mut is_multi = false;
                    let mut total_vals = 0usize;
                    for &(s_idx, old_d) in live_list {
                        if let Some(v) = &views[s_idx] {
                            let mut c = 0usize;
                            v.for_each_ord(old_d, |ord| {
                                if (ord as usize) < used_ords[s_idx].len() {
                                    used_ords[s_idx][ord as usize] = true;
                                }
                                c += 1;
                            });
                            total_vals += c;
                            if c > 1 {
                                is_multi = true;
                            }
                        }
                    }
                    if total_vals == 0 {
                        return None;
                    }

                    // Merge sorted live dictionary strings across segments.
                    let mut merged_dict: BTreeSet<&str> = BTreeSet::new();
                    for (s_idx, view_opt) in views.iter().enumerate() {
                        if let Some(v) = view_opt {
                            for (ord, &used) in used_ords[s_idx].iter().enumerate() {
                                if used {
                                    merged_dict.insert(v.dict_str(ord as u32));
                                }
                            }
                        }
                    }
                    let dict_vec: Vec<&str> = merged_dict.into_iter().collect();
                    let dict_map: hashbrown::HashMap<&str, u32> = dict_vec
                        .iter()
                        .enumerate()
                        .map(|(i, &s)| (s, i as u32))
                        .collect();

                    let ord_remaps: Vec<Vec<u32>> = views
                        .iter()
                        .enumerate()
                        .map(|(s_idx, view_opt)| {
                            let Some(v) = view_opt else {
                                return Vec::new();
                            };
                            let mut r = vec![u32::MAX; v.dict_count];
                            for (ord, &used) in used_ords[s_idx].iter().enumerate() {
                                if used {
                                    if let Some(&new_o) = dict_map.get(v.dict_str(ord as u32)) {
                                        r[ord] = new_o;
                                    }
                                }
                            }
                            r
                        })
                        .collect();

                    let mut bf = BloomFilter::with_capacity(dict_vec.len());
                    for s in &dict_vec {
                        bf.insert(s.as_bytes());
                    }

                    let mut bytes = Vec::new();
                    bytes.write_u32::<LittleEndian>(dict_vec.len() as u32).unwrap();
                    let mut str_off = 0u32;
                    for s in &dict_vec {
                        bytes.write_u32::<LittleEndian>(str_off).unwrap();
                        str_off += s.len() as u32;
                    }
                    bytes.write_u32::<LittleEndian>(str_off).unwrap();
                    for s in &dict_vec {
                        bytes.extend_from_slice(s.as_bytes());
                    }

                    let kind = if !is_multi {
                        let mut ords = vec![u32::MAX; n];
                        for (new_d, &(s_idx, old_d)) in live_list.iter().enumerate() {
                            if let Some(v) = &views[s_idx] {
                                if let Some(old_o) = v.get_first_ord(old_d) {
                                    ords[new_d] = ord_remaps[s_idx][old_o as usize];
                                }
                            }
                        }
                        bytes.reserve(n * 4);
                        for o in ords {
                            bytes.write_u32::<LittleEndian>(o).unwrap();
                        }
                        COL_KIND_KEYWORD_SINGLE
                    } else {
                        let mut offsets = Vec::with_capacity(n + 1);
                        let mut flat = Vec::with_capacity(total_vals);
                        for &(s_idx, old_d) in live_list {
                            offsets.push(flat.len() as u32);
                            if let Some(v) = &views[s_idx] {
                                let rm = &ord_remaps[s_idx];
                                v.for_each_ord(old_d, |old_o| {
                                    let no = rm[old_o as usize];
                                    if no != u32::MAX {
                                        flat.push(no);
                                    }
                                });
                            }
                        }
                        offsets.push(flat.len() as u32);
                        bytes.reserve(offsets.len() * 4 + flat.len() * 4);
                        for off in offsets {
                            bytes.write_u32::<LittleEndian>(off).unwrap();
                        }
                        for o in flat {
                            bytes.write_u32::<LittleEndian>(o).unwrap();
                        }
                        COL_KIND_KEYWORD_MULTI
                    };

                    Some(MergedColOut {
                        name: field,
                        kind,
                        bytes,
                        i64_zone: None,
                        f64_zone: None,
                        kw_bloom: Some(bf),
                    })
                }
            }
        })
        .collect()
    });

    #[derive(serde::Serialize)]
    struct ColDirItem {
        name: String,
        kind: u8,
        data_off: u64,
        data_len: u64,
    }

    let mut payload = Vec::new();
    let mut dir = Vec::new();
    for c_opt in cols_out {
        let Some(c) = c_opt else { continue };
        if let Some((z, blks)) = c.i64_zone {
            zonemap.i64_zones.insert(c.name.clone(), z);
            zonemap.block_i64_zones.insert(c.name.clone(), blks);
        }
        if let Some((z, blks)) = c.f64_zone {
            zonemap.f64_zones.insert(c.name.clone(), z);
            zonemap.block_f64_zones.insert(c.name.clone(), blks);
        }
        if let Some(bf) = c.kw_bloom {
            zonemap.keyword_blooms.insert(c.name.clone(), bf);
        }
        let off = payload.len() as u64;
        payload.extend_from_slice(&c.bytes);
        dir.push(ColDirItem {
            name: c.name,
            kind: c.kind,
            data_off: off,
            data_len: c.bytes.len() as u64,
        });
    }

    let dir_bytes = serde_json::to_vec(&dir)?;
    let mut out = Vec::with_capacity(4 + dir_bytes.len() + payload.len());
    out.write_u32::<LittleEndian>(dir_bytes.len() as u32).unwrap();
    out.extend_from_slice(&dir_bytes);
    out.extend_from_slice(&payload);
    Ok(out)
}

enum MergedStoreBlock<'a> {
    Borrowed(&'a [u8]),
    Owned(Vec<u8>),
}

impl<'a> MergedStoreBlock<'a> {
    #[inline]
    fn as_slice(&self) -> &[u8] {
        match self {
            MergedStoreBlock::Borrowed(s) => s,
            MergedStoreBlock::Owned(v) => v.as_slice(),
        }
    }
}

fn stream_merged_store_section(
    writer: &mut CompoundSegmentWriter,
    segs: &[Arc<SegmentReader>],
    live_list: &[(usize, DocId)],
    live_entries: &[MergedDocMapEntry],
) -> Result<(u64, u64)> {
    let doc_count = live_entries.len() as u32;
    let id_total_len: usize = live_entries.iter().map(|e| e.id.len()).sum();

    // Compress `_source` blocks in parallel; when a full chunk aligns cleanly with an intact
    // input segment store block, borrow its compressed Zstd bytes directly from mmap (zero CPU/RAM).
    let compressed_blocks: Vec<MergedStoreBlock<'_>> = crate::compute_pool().install(|| {
        live_list
            .par_chunks(STORE_BLOCK_DOCS)
            .map(|chunk| -> Result<MergedStoreBlock<'_>> {
                if !chunk.is_empty() {
                    let (s0, d0) = chunk[0];
                    let seg = &segs[s0];
                    if seg.store_block_docs() == STORE_BLOCK_DOCS
                        && (d0 as usize) % STORE_BLOCK_DOCS == 0
                        && chunk.iter().enumerate().all(|(i, &(si, od))| {
                            si == s0 && od == d0.wrapping_add(i as u32)
                        })
                    {
                        let is_full_block = chunk.len() == STORE_BLOCK_DOCS;
                        let is_exact_tail = d0 as usize + chunk.len() == seg.doc_count as usize;
                        if is_full_block || is_exact_tail {
                            let blk_idx = (d0 as usize) / STORE_BLOCK_DOCS;
                            if let Some(raw_zstd) = seg.raw_store_block(blk_idx) {
                                return Ok(MergedStoreBlock::Borrowed(raw_zstd));
                            }
                        }
                    }
                }

                let mut sources: Vec<Vec<u8>> = Vec::with_capacity(chunk.len());
                let mut payload_len = 0usize;
                for &(s_idx, old_d) in chunk {
                    let raw = segs[s_idx].doc_source_bytes(old_d)?;
                    payload_len += raw.len();
                    sources.push(raw);
                }
                let mut raw_block = Vec::with_capacity(4 + chunk.len() * 4 + payload_len);
                raw_block
                    .write_u32::<LittleEndian>(sources.len() as u32)
                    .unwrap();
                for s in &sources {
                    raw_block
                        .write_u32::<LittleEndian>(s.len() as u32)
                        .unwrap();
                }
                for s in &sources {
                    raw_block.extend_from_slice(s);
                }
                let z = zstd::bulk::compress(&raw_block, STORE_ZSTD_LEVEL)
                    .map_err(|e| RsError::Internal(format!("merge zstd compress error: {e}")))?;
                Ok(MergedStoreBlock::Owned(z))
            })
            .collect::<Result<Vec<MergedStoreBlock<'_>>>>()
    })?;

    let mut header_buf = Vec::with_capacity(
        4 + live_entries.len() * 24
            + (live_entries.len() + 1) * 4
            + id_total_len
            + 4
            + (compressed_blocks.len() + 1) * 8,
    );
    header_buf.write_u32::<LittleEndian>(doc_count).unwrap();
    for e in live_entries {
        header_buf.write_u64::<LittleEndian>(e.meta.seq_no).unwrap();
        header_buf
            .write_u64::<LittleEndian>(e.meta.primary_term)
            .unwrap();
        header_buf
            .write_u64::<LittleEndian>(e.meta.version)
            .unwrap();
    }

    let mut id_off = 0u32;
    for e in live_entries {
        header_buf.write_u32::<LittleEndian>(id_off).unwrap();
        id_off += e.id.len() as u32;
    }
    header_buf.write_u32::<LittleEndian>(id_off).unwrap();
    for e in live_entries {
        header_buf.extend_from_slice(e.id.as_bytes());
    }

    header_buf
        .write_u32::<LittleEndian>(compressed_blocks.len() as u32)
        .unwrap();
    let mut blk_off = 0u64;
    for blk in &compressed_blocks {
        header_buf.write_u64::<LittleEndian>(blk_off).unwrap();
        blk_off += blk.as_slice().len() as u64;
    }
    header_buf.write_u64::<LittleEndian>(blk_off).unwrap();

    let sec_off = writer.begin_aligned_section()?;
    let sec_len = header_buf.len() as u64 + blk_off;
    writer.write_chunk(&header_buf)?;
    drop(header_buf);
    for blk in compressed_blocks {
        writer.write_chunk(blk.as_slice())?;
    }

    Ok((sec_off, sec_len))
}

fn merge_vector_section(
    segs: &[Arc<SegmentReader>],
    old_to_new: &[Vec<u32>],
    zonemap: &mut SegmentZoneMap,
) -> Result<Vec<u8>> {
    let mut vec_fields: BTreeSet<String> = BTreeSet::new();
    for seg in segs {
        for f in seg.vector_field_names() {
            vec_fields.insert(f);
        }
    }
    if vec_fields.is_empty() {
        return Ok(Vec::new());
    }
    let mut vec_cols: BTreeMap<String, (usize, SimilarityMetric, Vec<(DocId, Vec<f32>)>)> =
        BTreeMap::new();
    for field in vec_fields {
        let mut dims = 0usize;
        let mut metric = SimilarityMetric::Cosine;
        let mut items = Vec::new();
        for (s_idx, seg) in segs.iter().enumerate() {
            let Some(hnsw) = seg.vector_index(&field) else {
                continue;
            };
            if dims == 0 {
                dims = hnsw.dims;
                metric = hnsw.metric;
            }
            if hnsw.dims != dims {
                continue;
            }
            let remap = &old_to_new[s_idx];
            for (old_d, vec) in hnsw.iter_dequantized_vectors() {
                if let Some(&new_d) = remap.get(old_d as usize) {
                    if new_d != u32::MAX {
                        items.push((new_d, vec));
                    }
                }
            }
        }
        if !items.is_empty() && dims > 0 {
            vec_cols.insert(field, (dims, metric, items));
        }
    }
    zonemap.vector_fields = vec_cols.keys().cloned().collect();
    encode_vector_section(&vec_cols)
}
