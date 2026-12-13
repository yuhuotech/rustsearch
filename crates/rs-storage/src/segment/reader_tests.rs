use super::*;
use crate::segment::builder::{StagedDoc, build_segment, build_segment_with_analysis};
use byteorder::{LittleEndian, WriteBytesExt};
use rs_schema::{AnalysisSettings, ExtractedDoc};
use serde_json::json;
use tempfile::tempdir;

/// Helper to assemble a raw `.rseg` byte buffer from arbitrary section payloads with a valid xxh3 checksum.
fn pack_raw_rseg(
    segment_id: SegmentId,
    doc_count: u32,
    zonemap: &[u8],
    inverted: &[u8],
    columnar: &[u8],
    store: &[u8],
    vector: &[u8],
) -> (SegmentHeader, Vec<u8>) {
    let mut body = Vec::new();
    let zonemap_off = (RSEG_HEADER_SIZE + body.len()) as u64;
    body.extend_from_slice(zonemap);
    let zonemap_len = zonemap.len() as u64;

    let inverted_off = (RSEG_HEADER_SIZE + body.len()) as u64;
    body.extend_from_slice(inverted);
    let inverted_len = inverted.len() as u64;

    let columnar_off = (RSEG_HEADER_SIZE + body.len()) as u64;
    body.extend_from_slice(columnar);
    let columnar_len = columnar.len() as u64;

    let store_off = (RSEG_HEADER_SIZE + body.len()) as u64;
    body.extend_from_slice(store);
    let store_len = store.len() as u64;

    let vector_off = (RSEG_HEADER_SIZE + body.len()) as u64;
    body.extend_from_slice(vector);
    let vector_len = vector.len() as u64;

    let checksum = xxh3_64(&body);
    let header = SegmentHeader {
        segment_id,
        doc_count,
        store_block_docs: STORE_BLOCK_DOCS as u32,
        zonemap_off,
        zonemap_len,
        inverted_off,
        inverted_len,
        columnar_off,
        columnar_len,
        store_off,
        store_len,
        vector_off,
        vector_len,
        checksum,
    };

    let mut full = Vec::with_capacity(RSEG_HEADER_SIZE + body.len());
    full.extend_from_slice(&header.to_bytes());
    full.extend_from_slice(&body);
    (header, full)
}

fn patch_header_and_rechecksum(buf: &mut [u8], header: &SegmentHeader) {
    let mut h = *header;
    h.checksum = xxh3_64(&buf[RSEG_HEADER_SIZE..]);
    buf[..RSEG_HEADER_SIZE].copy_from_slice(&h.to_bytes());
}

fn minimal_empty_dir_section() -> Vec<u8> {
    let mut out = Vec::new();
    out.write_u32::<LittleEndian>(2).unwrap();
    out.extend_from_slice(b"[]");
    out
}

fn minimal_store_for_single_doc(id: &str, block_compressed: &[u8]) -> Vec<u8> {
    let mut s = Vec::new();
    s.write_u32::<LittleEndian>(1).unwrap(); // doc_count
    // DocMeta (24 bytes)
    s.write_u64::<LittleEndian>(1).unwrap();
    s.write_u64::<LittleEndian>(1).unwrap();
    s.write_u64::<LittleEndian>(1).unwrap();
    // id offsets: [0, id.len()]
    s.write_u32::<LittleEndian>(0).unwrap();
    s.write_u32::<LittleEndian>(id.len() as u32).unwrap();
    s.extend_from_slice(id.as_bytes());
    // 1 store block
    s.write_u32::<LittleEndian>(1).unwrap();
    s.write_u64::<LittleEndian>(0).unwrap();
    s.write_u64::<LittleEndian>(block_compressed.len() as u64)
        .unwrap();
    s.extend_from_slice(block_compressed);
    s
}

#[test]
fn test_segment_header_v1_v2_and_invalid_magic_or_short_buf() {
    // Short buffer returns None.
    assert!(SegmentHeader::from_bytes(&[0u8; 32]).is_none());

    // Invalid magic returns None.
    let mut bad = [0u8; RSEG_HEADER_SIZE];
    bad[0..8].copy_from_slice(b"BADMAGIC");
    assert!(SegmentHeader::from_bytes(&bad).is_none());

    // Valid V2 roundtrip preserves vector section offsets.
    let h = SegmentHeader {
        segment_id: 7,
        doc_count: 10,
        store_block_docs: STORE_BLOCK_DOCS as u32,
        zonemap_off: 128,
        zonemap_len: 10,
        inverted_off: 192,
        inverted_len: 20,
        columnar_off: 256,
        columnar_len: 30,
        store_off: 320,
        store_len: 40,
        vector_off: 384,
        vector_len: 50,
        checksum: 0x1234_5678_9ABC_DEF0,
    };
    let mut bytes = h.to_bytes();
    let decoded = SegmentHeader::from_bytes(&bytes).unwrap();
    assert_eq!(decoded.segment_id, 7);
    assert_eq!(decoded.store_block_docs, STORE_BLOCK_DOCS as u32);
    assert_eq!(decoded.vector_off, 384);
    assert_eq!(decoded.vector_len, 50);

    // Legacy segment with reserved bytes[20..24] == 0 falls back to LEGACY_STORE_BLOCK_DOCS (64).
    bytes[20..24].copy_from_slice(&0u32.to_le_bytes());
    let legacy = SegmentHeader::from_bytes(&bytes).unwrap();
    assert_eq!(legacy.store_block_docs, LEGACY_STORE_BLOCK_DOCS as u32);

    // Valid V1 magic sets vector_off/vector_len to 0.
    bytes[0..8].copy_from_slice(RSEG_MAGIC_V1);
    let v1 = SegmentHeader::from_bytes(&bytes).unwrap();
    assert_eq!(v1.segment_id, 7);
    assert_eq!(v1.vector_off, 0);
    assert_eq!(v1.vector_len, 0);
}

#[test]
fn test_multiblock_postings_cursor_advance_positions_and_store_blocks() {
    let dir = tempdir().unwrap();
    let seg_path = dir.path().join("seg_multiblock.rseg");

    // 260 docs -> 3 posting blocks (128 + 128 + 4) and 5 Zstd store blocks (64 * 4 + 4).
    let mut docs = Vec::with_capacity(260);
    for i in 0..260u32 {
        let mut ext = ExtractedDoc::default();
        ext.text_fields.push((
            "body".into(),
            if i == 0 {
                "".into() // covers empty text token list (max_rel_pos == None)
            } else {
                format!("common_term alpha_{i} common_term")
            },
            "standard".into(),
        ));
        ext.keyword_fields.push(("tag".into(), "shared".into()));
        ext.keyword_fields
            .push(("tag".into(), format!("uniq_{i}")));
        ext.present_fields.push("body".into());
        ext.present_fields.push("tag".into());

        docs.push(StagedDoc {
            id: format!("doc_{i}"),
            meta: DocMeta {
                seq_no: i as u64 + 1,
                primary_term: 1,
                version: 1,
            },
            source: format!(r#"{{"idx":{i}}}"#).into_bytes(),
            extracted: ext,
        });
    }

    let analysis = AnalysisSettings::default();
    build_segment_with_analysis(10, &docs, &seg_path, Some(&analysis)).unwrap();
    let reader = SegmentReader::open(&seg_path).unwrap();
    assert_eq!(reader.doc_count, 260);
    assert_eq!(reader.live_docs_count(), 260);
    assert_eq!(reader.deleted_docs_count(), 0);

    // Verify PostingCursor before next_block().
    let mut cur = reader.term_postings("body", "common_term").unwrap();
    assert_eq!(cur.doc_freq, 259);
    assert!(cur.decode_positions().is_empty());

    // Advance to block 0, then stay on block 0 when target <= current last_doc_id.
    assert_eq!(cur.advance_to_block_ge(5), (true, 0));
    assert_eq!(cur.advance_to_block_ge(10), (true, 0));

    // Skip block 1 (docs 129..256) and land on block 2 (docs 257..259).
    let (found, skipped) = cur.advance_to_block_ge(258);
    assert!(found);
    assert_eq!(skipped, 1);

    let mut block_docs = Vec::new();
    let mut block_tfs = Vec::new();
    cur.decode_docs(&mut block_docs);
    cur.decode_tfs(&mut block_tfs);
    let block_pos = cur.decode_positions();
    assert_eq!(block_docs, vec![257, 258, 259]);
    assert_eq!(block_tfs, vec![2, 2, 2]);
    assert_eq!(block_pos.len(), 3);
    assert_eq!(block_pos[0], vec![0, 2]);

    // Exhaust past last doc_id.
    assert_eq!(cur.advance_to_block_ge(9999), (false, 0));

    // Keyword postings have empty positions slice -> decode_positions returns vec![vec![]; n].
    let mut kw_cur = reader.term_postings("tag", "shared").unwrap();
    kw_cur.next_block().unwrap();
    let kw_pos = kw_cur.decode_positions();
    assert_eq!(kw_pos.len(), POSTINGS_BLOCK_SIZE);
    assert!(kw_pos.iter().all(|p| p.is_empty()));

    // FST prefix, all_terms, postings_at_offset, field_norm, and missing field checks.
    let prefixed = reader.terms_with_prefix("body", "alpha_25");
    assert!(!prefixed.is_empty());
    assert!(prefixed.iter().all(|(t, _)| t.starts_with("alpha_25")));
    let first_off = prefixed[0].1;
    let mut off_cur = reader.postings_at_offset("body", first_off).unwrap();
    assert!(off_cur.next_block().is_some());
    assert!(reader.postings_at_offset("body", u64::MAX / 2).is_none());
    assert!(reader.terms_with_prefix("no_such_field", "a").is_empty());
    assert!(reader.all_terms("no_such_field").is_empty());
    assert!(reader.all_terms("body").len() >= 259);
    assert_eq!(reader.field_norm("no_such_field", 0), 1);
    assert_eq!(reader.field_norm("body", 9999), 1);
    assert!(reader.field_norm("body", 1) >= 3);
    assert!(reader.field_avg_len("body") >= 1.0);
    assert_eq!(reader.field_avg_len("no_such_field"), 1.0);

    // Row store across multiple 64-doc blocks + out-of-bounds checks.
    assert_eq!(reader.doc_id_str(259), Some("doc_259"));
    assert_eq!(reader.doc_id_str(260), None);
    assert_eq!(reader.doc_meta(259).unwrap().seq_no, 260);
    assert!(reader.doc_meta(260).is_none());
    assert_eq!(
        reader.doc_source_bytes(259).unwrap(),
        br#"{"idx":259}"#.to_vec()
    );
    assert!(matches!(
        reader.doc_source_bytes(260),
        Err(RsError::Internal(_))
    ));

    // Mark deleted + persist_deletes + reopen reloads tombstones.
    assert!(reader.mark_deleted(5));
    assert!(reader.is_deleted(5));
    assert_eq!(reader.live_docs_count(), 259);
    assert_eq!(reader.deleted_docs_count(), 1);
    reader.persist_deletes().unwrap();

    let reopened = SegmentReader::open(&seg_path).unwrap();
    assert!(reopened.is_deleted(5));
    assert_eq!(reopened.live_docs_count(), 259);
}

#[test]
fn test_columnar_all_types_zonemap_pruning_bloom_and_vectors() {
    let dir = tempdir().unwrap();
    let seg_path = dir.path().join("seg_cols.rseg");

    let mut d0 = ExtractedDoc::default();
    d0.i64_fields.push(("i_single".into(), 10));
    d0.i64_fields.push(("i_multi".into(), 100));
    d0.i64_fields.push(("i_multi".into(), 200));
    d0.f64_fields.push(("f_single".into(), 1.5));
    d0.f64_fields.push(("f_multi".into(), 10.5));
    d0.f64_fields.push(("f_multi".into(), 20.5));
    d0.bool_fields.push(("b_col".into(), true));
    d0.bool_fields.push(("b_col".into(), false));
    d0.keyword_fields.push(("k_single".into(), "alpha".into()));
    d0.keyword_fields.push(("k_multi".into(), "x".into()));
    d0.keyword_fields.push(("k_multi".into(), "y".into()));
    d0.text_fields
        .push(("txt".into(), "rust search".into(), "standard".into()));
    d0.vector_fields
        .push(("vec".into(), vec![1.0, 0.0, 0.0], "cosine".into()));
    d0.vector_fields
        .push(("empty_vec".into(), vec![], "cosine".into()));
    d0.present_fields.push("i_single".into());
    d0.present_fields.push("txt".into());

    // Doc 1: missing most numeric/keyword/bool fields to test absent bits & empty multi ranges.
    let mut d1 = ExtractedDoc::default();
    d1.bool_fields.push(("b_col".into(), false));
    // Mismatched vector dims (2 instead of 3) must be safely ignored by builder.
    d1.vector_fields
        .push(("vec".into(), vec![0.5, 0.5], "cosine".into()));

    // Doc 2: second values for ranges & single/multi columns.
    let mut d2 = ExtractedDoc::default();
    d2.i64_fields.push(("i_single".into(), 50));
    d2.i64_fields.push(("i_multi".into(), 300));
    d2.f64_fields.push(("f_single".into(), 5.5));
    d2.f64_fields.push(("f_multi".into(), 30.5));
    d2.bool_fields.push(("b_col".into(), true));
    d2.keyword_fields.push(("k_single".into(), "beta".into()));
    d2.keyword_fields.push(("k_multi".into(), "z".into()));
    d2.vector_fields
        .push(("vec".into(), vec![0.0, 1.0, 0.0], "cosine".into()));

    // Doc 3: completely empty doc (tests bool absent -> None).
    let d3 = ExtractedDoc::default();

    let docs = vec![
        StagedDoc {
            id: "0".into(),
            meta: DocMeta {
                seq_no: 1,
                primary_term: 1,
                version: 1,
            },
            source: b"{}".to_vec(),
            extracted: d0,
        },
        StagedDoc {
            id: "1".into(),
            meta: DocMeta {
                seq_no: 2,
                primary_term: 1,
                version: 1,
            },
            source: b"{}".to_vec(),
            extracted: d1,
        },
        StagedDoc {
            id: "2".into(),
            meta: DocMeta {
                seq_no: 3,
                primary_term: 1,
                version: 1,
            },
            source: b"{}".to_vec(),
            extracted: d2,
        },
        StagedDoc {
            id: "3".into(),
            meta: DocMeta {
                seq_no: 4,
                primary_term: 1,
                version: 1,
            },
            source: b"{}".to_vec(),
            extracted: d3,
        },
    ];

    build_segment(20, &docs, &seg_path).unwrap();
    let reader = SegmentReader::open(&seg_path).unwrap();

    // --- I64 single & multi ---
    let i_single = reader.i64_column("i_single").unwrap();
    assert_eq!(i_single.get_first(0), Some(10));
    assert_eq!(i_single.get_first(1), None);
    assert_eq!(i_single.get_first(99), None);
    let mut vals = Vec::new();
    i_single.for_each_value(0, |v| vals.push(v));
    i_single.for_each_value(1, |v| vals.push(v));
    assert_eq!(vals, vec![10]);

    let i_multi = reader.i64_column("i_multi").unwrap();
    assert_eq!(i_multi.get_first(0), Some(100));
    assert_eq!(i_multi.get_first(1), None);
    assert_eq!(i_multi.get_first(99), None);
    vals.clear();
    i_multi.for_each_value(0, |v| vals.push(v));
    i_multi.for_each_value(1, |v| vals.push(v));
    i_multi.for_each_value(99, |v| vals.push(v));
    assert_eq!(vals, vec![100, 200]);

    // --- F64 single & multi ---
    let f_single = reader.f64_column("f_single").unwrap();
    assert_eq!(f_single.get_first(0), Some(1.5));
    assert_eq!(f_single.get_first(1), None);
    assert_eq!(f_single.get_first(99), None);
    let mut fvals = Vec::new();
    f_single.for_each_value(2, |v| fvals.push(v));
    assert_eq!(fvals, vec![5.5]);

    let f_multi = reader.f64_column("f_multi").unwrap();
    assert_eq!(f_multi.get_first(0), Some(10.5));
    assert_eq!(f_multi.get_first(1), None);
    assert_eq!(f_multi.get_first(99), None);
    fvals.clear();
    f_multi.for_each_value(0, |v| fvals.push(v));
    f_multi.for_each_value(1, |v| fvals.push(v));
    f_multi.for_each_value(99, |v| fvals.push(v));
    assert_eq!(fvals, vec![10.5, 20.5]);

    // --- BoolColumnView (set format) ---
    let bcol = reader.bool_column("b_col").unwrap();
    assert!(bcol.contains(0, true) && bcol.contains(0, false));
    assert!(!bcol.contains(99, true));
    assert_eq!(bcol.get(0), Some(true));
    assert_eq!(bcol.get(1), Some(false));
    assert_eq!(bcol.get(2), Some(true));
    assert_eq!(bcol.get(3), None);
    assert_eq!(bcol.get(99), None);
    let mut bvals = Vec::new();
    bcol.for_each_value(0, |b| bvals.push(b));
    assert_eq!(bvals, vec![true, false]);
    bvals.clear();
    bcol.for_each_value(1, |b| bvals.push(b));
    assert_eq!(bvals, vec![false]);
    bvals.clear();
    bcol.for_each_value(99, |b| bvals.push(b));
    assert!(bvals.is_empty());

    // --- KeywordColumnView (single & multi) ---
    let ks = reader.keyword_column("k_single").unwrap();
    assert_eq!(ks.dict_str(0), "alpha");
    assert_eq!(ks.dict_str(999), "");
    assert_eq!(ks.get_first_ord(0), Some(0));
    assert_eq!(ks.get_first_ord(1), None);
    assert_eq!(ks.get_first_ord(99), None);
    let mut ords = Vec::new();
    ks.for_each_ord(0, |o| ords.push(o));
    ks.for_each_ord(1, |o| ords.push(o));
    ks.for_each_ord(99, |o| ords.push(o));
    assert_eq!(ords, vec![0]);

    let km = reader.keyword_column("k_multi").unwrap();
    assert_eq!(km.get_first_ord(0).map(|o| km.dict_str(o)), Some("x"));
    assert_eq!(km.get_first_ord(1), None);
    assert_eq!(km.get_first_ord(99), None);
    ords.clear();
    km.for_each_ord(0, |o| ords.push(o));
    km.for_each_ord(1, |o| ords.push(o));
    km.for_each_ord(99, |o| ords.push(o));
    assert_eq!(ords, vec![0, 1]);

    // Wrong column kind queries return None.
    assert!(reader.i64_column("f_single").is_none());
    assert!(reader.f64_column("i_single").is_none());
    assert!(reader.bool_column("i_single").is_none());
    assert!(reader.keyword_column("i_single").is_none());

    // --- ZoneMap & Bloom helpers ---
    assert!(reader.may_match_keyword("k_single", "alpha"));
    assert!(reader.may_match_keyword("txt", "anything")); // no bloom -> falls back to inverted_fields
    assert!(!reader.may_match_keyword("missing", "x"));

    assert!(reader.has_field("i_single"));
    assert!(!reader.has_field("missing"));

    assert!(!reader.may_match_i64_range("missing", Some(0), Some(100)));
    assert!(!reader.may_match_i64_range("i_single", Some(51), None));
    assert!(!reader.may_match_i64_range("i_single", None, Some(9)));
    assert!(reader.may_match_i64_range("i_single", Some(10), Some(50)));

    assert!(!reader.may_match_f64_range("missing", Some(0.0), Some(10.0)));
    assert!(!reader.may_match_f64_range("f_single", Some(5.6), None));
    assert!(!reader.may_match_f64_range("f_single", None, Some(1.4)));
    assert!(reader.may_match_f64_range("f_single", Some(1.5), Some(5.5)));

    // Block-level i64 pruning (block 0 has [10, 50], block 1 doesn't exist).
    assert!(reader.may_match_i64_block("missing", 0, Some(1), None, None, None));
    assert!(!reader.may_match_i64_block("i_single", 1, None, None, None, None));
    assert!(!reader.may_match_i64_block("i_single", 0, Some(51), None, None, None));
    assert!(!reader.may_match_i64_block("i_single", 0, None, Some(50), None, None));
    assert!(!reader.may_match_i64_block("i_single", 0, None, None, Some(9), None));
    assert!(!reader.may_match_i64_block("i_single", 0, None, None, None, Some(10)));
    assert!(reader.may_match_i64_block("i_single", 0, Some(10), Some(9), Some(50), Some(51)));

    // Block-level f64 pruning (block 0 has [1.5, 5.5], block 1 doesn't exist).
    assert!(reader.may_match_f64_block("missing", 0, Some(1.0), None, None, None));
    assert!(!reader.may_match_f64_block("f_single", 1, None, None, None, None));
    assert!(!reader.may_match_f64_block("f_single", 0, Some(5.6), None, None, None));
    assert!(!reader.may_match_f64_block("f_single", 0, None, Some(5.5), None, None));
    assert!(!reader.may_match_f64_block("f_single", 0, None, None, Some(1.4), None));
    assert!(!reader.may_match_f64_block("f_single", 0, None, None, None, Some(1.5)));
    assert!(reader.may_match_f64_block(
        "f_single",
        0,
        Some(1.5),
        Some(1.4),
        Some(5.5),
        Some(5.6)
    ));

    // Vector index present for "vec" and absent for "empty_vec".
    assert!(reader.vector_index("vec").is_some());
    assert!(reader.vector_index("empty_vec").is_none());
}

#[test]
fn test_direct_column_view_and_posting_cursor_defensive_edges() {
    // 1. PostingCursor::new on < 8 bytes returns None.
    assert!(PostingCursor::new(&[1, 2, 3, 4]).is_none());

    // 2. PostingCursor::next_block with block_end > data.len() returns None.
    let mut bad_post = Vec::new();
    bad_post.write_u32::<LittleEndian>(1).unwrap(); // doc_freq
    bad_post.write_u32::<LittleEndian>(1).unwrap(); // block_count
    bad_post.push(1); // num_docs
    bad_post.write_u32::<LittleEndian>(0).unwrap(); // last_doc_id
    bad_post.write_u32::<LittleEndian>(1).unwrap(); // max_tf
    bad_post.write_u16::<LittleEndian>(1).unwrap(); // min_norm
    bad_post.write_u32::<LittleEndian>(1000).unwrap(); // doc_bytes_len > remaining
    bad_post.write_u32::<LittleEndian>(0).unwrap();
    bad_post.write_u32::<LittleEndian>(0).unwrap();
    let mut cur = PostingCursor::new(&bad_post).unwrap();
    assert!(cur.next_block().is_none());

    // 3. PostingCursor::decode_positions defensive paths (bad counts bitpack, oversized total_pos, bad flat bitpack).
    let make_cursor_with_pos = |pos_slice: &[u8]| -> Vec<u8> {
        let mut p = Vec::new();
        p.write_u32::<LittleEndian>(1).unwrap();
        p.write_u32::<LittleEndian>(1).unwrap();
        p.push(1); // num_docs
        p.write_u32::<LittleEndian>(0).unwrap();
        p.write_u32::<LittleEndian>(1).unwrap();
        p.write_u16::<LittleEndian>(1).unwrap();
        p.write_u32::<LittleEndian>(0).unwrap(); // doc_bytes_len
        p.write_u32::<LittleEndian>(0).unwrap(); // tf_bytes_len
        p.write_u32::<LittleEndian>(pos_slice.len() as u32).unwrap();
        p.extend_from_slice(pos_slice);
        p
    };

    // 3a: consumed + 4 > pos_slice.len()
    let raw_a = make_cursor_with_pos(&[0u8]);
    let mut cur_a = PostingCursor::new(&raw_a).unwrap();
    cur_a.next_block().unwrap();
    assert_eq!(cur_a.decode_positions(), vec![Vec::<u32>::new()]);

    // 3b: total_pos > MAX_DECODE_POSITIONS_PER_BLOCK
    let mut pos_b = vec![0u8]; // bit_width = 0 -> consumed = 1
    pos_b.write_u32::<LittleEndian>((MAX_DECODE_POSITIONS_PER_BLOCK + 1) as u32)
        .unwrap();
    let raw_b = make_cursor_with_pos(&pos_b);
    let mut cur_b = PostingCursor::new(&raw_b).unwrap();
    cur_b.next_block().unwrap();
    assert_eq!(cur_b.decode_positions(), vec![Vec::<u32>::new()]);

    // 3c: total_pos > 0 but flat bitpack is truncated -> pos_consumed == 0
    let mut pos_c = vec![0u8];
    pos_c.write_u32::<LittleEndian>(2).unwrap(); // total_pos = 2, no payload follows
    let raw_c = make_cursor_with_pos(&pos_c);
    let mut cur_c = PostingCursor::new(&raw_c).unwrap();
    cur_c.next_block().unwrap();
    assert_eq!(cur_c.decode_positions(), vec![Vec::<u32>::new()]);

    // 4. I64ColumnView::Multi & F64ColumnView::Multi with truncated values slice.
    let mut bad_offsets = Vec::new();
    bad_offsets.write_u32::<LittleEndian>(0).unwrap();
    bad_offsets.write_u32::<LittleEndian>(5).unwrap(); // needs 40 bytes, values is empty
    let i_bad = I64ColumnView::Multi {
        offsets: &bad_offsets,
        values: &[],
        doc_count: 1,
    };
    assert_eq!(i_bad.get_first(0), None);
    let mut count = 0;
    i_bad.for_each_value(0, |_| count += 1);
    assert_eq!(count, 0);

    let f_bad = F64ColumnView::Multi {
        offsets: &bad_offsets,
        values: &[],
        doc_count: 1,
    };
    assert_eq!(f_bad.get_first(0), None);
    f_bad.for_each_value(0, |_| count += 1);
    assert_eq!(count, 0);

    // 5. Legacy BoolColumnView (is_set_format = false): bits_a = valid mask, bits_b = value mask.
    // doc 0: present & true; doc 1: present & false; doc 2: absent.
    let legacy_bool = BoolColumnView {
        bits_a: &[0b0000_0011],
        bits_b: &[0b0000_0001],
        doc_count: 3,
        is_set_format: false,
    };
    assert!(legacy_bool.contains(0, true));
    assert!(!legacy_bool.contains(0, false));
    assert!(legacy_bool.contains(1, false));
    assert!(!legacy_bool.contains(2, false));
    assert_eq!(legacy_bool.get(0), Some(true));
    assert_eq!(legacy_bool.get(1), Some(false));
    assert_eq!(legacy_bool.get(2), None);
    let mut bseen = Vec::new();
    legacy_bool.for_each_value(0, |b| bseen.push(b));
    legacy_bool.for_each_value(1, |b| bseen.push(b));
    legacy_bool.for_each_value(2, |b| bseen.push(b));
    assert_eq!(bseen, vec![true, false]);

    // 6. KeywordColumnView defensive paths: inverted dict_offsets, truncated multi ords, inverted start>end.
    let mut bad_dict_offs = Vec::new();
    bad_dict_offs.write_u32::<LittleEndian>(5).unwrap();
    bad_dict_offs.write_u32::<LittleEndian>(2).unwrap(); // s > e
    let mut bad_multi_ords = Vec::new();
    // doc 0: start=2, end=1 (inverted)
    // doc 1: start=0, end=10 (past ords_data len)
    bad_multi_ords.write_u32::<LittleEndian>(2).unwrap();
    bad_multi_ords.write_u32::<LittleEndian>(1).unwrap();
    bad_multi_ords.write_u32::<LittleEndian>(10).unwrap();
    let bad_kw = KeywordColumnView {
        dict_count: 1,
        dict_offsets: &bad_dict_offs,
        dict_blob: b"ab",
        kind: COL_KIND_KEYWORD_MULTI,
        ords_data: &bad_multi_ords,
        doc_count: 2,
    };
    assert_eq!(bad_kw.dict_str(0), "");
    assert_eq!(bad_kw.get_first_ord(0), None); // start >= end
    assert_eq!(bad_kw.get_first_ord(1), None); // pos + 4 > ords_data.len()
    let mut seen_ords = Vec::new();
    bad_kw.for_each_ord(0, |o| seen_ords.push(o)); // start > end
    bad_kw.for_each_ord(1, |o| seen_ords.push(o)); // end_byte > ords_data.len()
    assert!(seen_ords.is_empty());
}

#[test]
fn test_corrupt_rseg_open_and_section_bounds_defenses() {
    let dir = tempdir().unwrap();

    // 1. Local file too small (< 128 bytes).
    let tiny_path = dir.path().join("tiny.rseg");
    std::fs::write(&tiny_path, b"short").unwrap();
    assert!(matches!(
        SegmentReader::open(&tiny_path),
        Err(RsError::CorruptData(msg)) if msg.contains("too small")
    ));

    // 2. Cold bytes too small (< 128 bytes).
    assert!(matches!(
        SegmentReader::open_from_bytes(vec![0u8; 16], dir.path().join("cold.rseg")),
        Err(RsError::CorruptData(msg)) if msg.contains("cold segment")
    ));

    // 3. Invalid header magic in 128-byte file.
    let bad_magic = vec![0u8; RSEG_HEADER_SIZE + 16];
    assert!(matches!(
        SegmentReader::open_from_bytes(bad_magic, dir.path().join("bad_magic.rseg")),
        Err(RsError::CorruptData(msg)) if msg.contains("invalid .rseg header")
    ));

    // Base valid minimal empty segment for targeted corruption tests.
    let zm_ok = serde_json::to_vec(&SegmentZoneMap::default()).unwrap();
    let inv_ok = minimal_empty_dir_section();
    let col_ok = minimal_empty_dir_section();
    let blk_ok = zstd::bulk::compress(&[1, 0, 0, 0, 2, 0, 0, 0, b'{', b'}'], 1).unwrap();
    let store_ok = minimal_store_for_single_doc("d0", &blk_ok);

    // 4. Checksum mismatch.
    let (_, mut bad_ck) = pack_raw_rseg(1, 1, &zm_ok, &inv_ok, &col_ok, &store_ok, &[]);
    *bad_ck.last_mut().unwrap() ^= 0xFF;
    assert!(matches!(
        SegmentReader::open_from_bytes(bad_ck, dir.path().join("bad_ck.rseg")),
        Err(RsError::CorruptData(msg)) if msg.contains("checksum mismatch")
    ));

    // 5. Corrupt BloomFilter in ZoneMap JSON (num_bits > 0 but num_hashes > 64).
    let bad_zm = serde_json::to_vec(&json!({
        "i64_zones": {},
        "f64_zones": {},
        "keyword_blooms": {
            "tag": { "bits": [], "num_bits": 64, "num_hashes": 99 }
        },
        "field_doc_counts": {},
        "field_avg_len": {}
    }))
    .unwrap();
    let (_, bad_bf) = pack_raw_rseg(1, 1, &bad_zm, &inv_ok, &col_ok, &store_ok, &[]);
    assert!(matches!(
        SegmentReader::open_from_bytes(bad_bf, dir.path().join("bad_bf.rseg")),
        Err(RsError::CorruptData(msg)) if msg.contains("corrupt bloom filter")
    ));

    // 6. Inverted section: out of bounds, truncated (<4), dir past section end, bad postings/norms ranges.
    let (mut h, mut raw) = pack_raw_rseg(1, 1, &zm_ok, &inv_ok, &col_ok, &store_ok, &[]);
    h.inverted_off = 999_999;
    patch_header_and_rechecksum(&mut raw, &h);
    assert!(matches!(
        SegmentReader::open_from_bytes(raw, dir.path().join("inv_oob.rseg")),
        Err(RsError::CorruptData(_))
    ));

    let (_, raw_inv_trunc) = pack_raw_rseg(1, 1, &zm_ok, &[1, 2], &col_ok, &store_ok, &[]);
    assert!(matches!(
        SegmentReader::open_from_bytes(raw_inv_trunc, dir.path().join("inv_trunc.rseg")),
        Err(RsError::CorruptData(msg)) if msg.contains("truncated inverted")
    ));

    let mut inv_dir_past = Vec::new();
    inv_dir_past.write_u32::<LittleEndian>(999).unwrap();
    inv_dir_past.extend_from_slice(b"[]");
    let (_, raw_inv_dir) = pack_raw_rseg(1, 1, &zm_ok, &inv_dir_past, &col_ok, &store_ok, &[]);
    assert!(matches!(
        SegmentReader::open_from_bytes(raw_inv_dir, dir.path().join("inv_dir.rseg")),
        Err(RsError::CorruptData(msg)) if msg.contains("inverted dir extends")
    ));

    let inv_bad_post_json = serde_json::to_vec(&json!([{
        "name": "f", "fst_off": 0, "fst_len": 0,
        "postings_off": 500, "postings_len": 10,
        "norms_off": 0, "norms_len": 0
    }]))
    .unwrap();
    let mut inv_bad_post = Vec::new();
    inv_bad_post
        .write_u32::<LittleEndian>(inv_bad_post_json.len() as u32)
        .unwrap();
    inv_bad_post.extend_from_slice(&inv_bad_post_json);
    let (_, raw_inv_post) = pack_raw_rseg(1, 1, &zm_ok, &inv_bad_post, &col_ok, &store_ok, &[]);
    assert!(matches!(
        SegmentReader::open_from_bytes(raw_inv_post, dir.path().join("inv_post.rseg")),
        Err(RsError::CorruptData(_))
    ));

    let inv_bad_norm_json = serde_json::to_vec(&json!([{
        "name": "f", "fst_off": 0, "fst_len": 0,
        "postings_off": 0, "postings_len": 0,
        "norms_off": 500, "norms_len": 10
    }]))
    .unwrap();
    let mut inv_bad_norm = Vec::new();
    inv_bad_norm
        .write_u32::<LittleEndian>(inv_bad_norm_json.len() as u32)
        .unwrap();
    inv_bad_norm.extend_from_slice(&inv_bad_norm_json);
    let (_, raw_inv_norm) = pack_raw_rseg(1, 1, &zm_ok, &inv_bad_norm, &col_ok, &store_ok, &[]);
    assert!(matches!(
        SegmentReader::open_from_bytes(raw_inv_norm, dir.path().join("inv_norm.rseg")),
        Err(RsError::CorruptData(_))
    ));

    // 7. Columnar section: out of bounds, truncated (<4), dir past section end, bad column range.
    let (mut h, mut raw) = pack_raw_rseg(1, 1, &zm_ok, &inv_ok, &col_ok, &store_ok, &[]);
    h.columnar_off = 999_999;
    patch_header_and_rechecksum(&mut raw, &h);
    assert!(matches!(
        SegmentReader::open_from_bytes(raw, dir.path().join("col_oob.rseg")),
        Err(RsError::CorruptData(_))
    ));

    let (_, raw_col_trunc) = pack_raw_rseg(1, 1, &zm_ok, &inv_ok, &[1], &store_ok, &[]);
    assert!(matches!(
        SegmentReader::open_from_bytes(raw_col_trunc, dir.path().join("col_trunc.rseg")),
        Err(RsError::CorruptData(msg)) if msg.contains("truncated columnar")
    ));

    let mut col_dir_past = Vec::new();
    col_dir_past.write_u32::<LittleEndian>(999).unwrap();
    let (_, raw_col_dir) = pack_raw_rseg(1, 1, &zm_ok, &inv_ok, &col_dir_past, &store_ok, &[]);
    assert!(matches!(
        SegmentReader::open_from_bytes(raw_col_dir, dir.path().join("col_dir.rseg")),
        Err(RsError::CorruptData(msg)) if msg.contains("columnar dir extends")
    ));

    let col_bad_json = serde_json::to_vec(&json!([{
        "name": "c", "kind": COL_KIND_I64_SINGLE, "data_off": 500, "data_len": 10
    }]))
    .unwrap();
    let mut col_bad_range = Vec::new();
    col_bad_range
        .write_u32::<LittleEndian>(col_bad_json.len() as u32)
        .unwrap();
    col_bad_range.extend_from_slice(&col_bad_json);
    let (_, raw_col_rng) = pack_raw_rseg(1, 1, &zm_ok, &inv_ok, &col_bad_range, &store_ok, &[]);
    assert!(matches!(
        SegmentReader::open_from_bytes(raw_col_rng, dir.path().join("col_rng.rseg")),
        Err(RsError::CorruptData(_))
    ));

    // 8. Store section: out of bounds, truncated (<4), id offsets past end, block count past end, block offsets past end.
    let (mut h, mut raw) = pack_raw_rseg(1, 1, &zm_ok, &inv_ok, &col_ok, &store_ok, &[]);
    h.store_off = 999_999;
    patch_header_and_rechecksum(&mut raw, &h);
    assert!(matches!(
        SegmentReader::open_from_bytes(raw, dir.path().join("store_oob.rseg")),
        Err(RsError::CorruptData(_))
    ));

    let (_, raw_store_trunc) = pack_raw_rseg(1, 1, &zm_ok, &inv_ok, &col_ok, &[1, 2], &[]);
    assert!(matches!(
        SegmentReader::open_from_bytes(raw_store_trunc, dir.path().join("store_trunc.rseg")),
        Err(RsError::CorruptData(msg)) if msg.contains("truncated store")
    ));

    // id_blob_off > store_end (doc_count=1 requires 4+24+8=36 bytes, give only 10 bytes)
    let (_, raw_store_id) = pack_raw_rseg(1, 1, &zm_ok, &inv_ok, &col_ok, &[0u8; 10], &[]);
    assert!(matches!(
        SegmentReader::open_from_bytes(raw_store_id, dir.path().join("store_id.rseg")),
        Err(RsError::CorruptData(msg)) if msg.contains("store id offsets")
    ));

    // blk_cnt_off + 4 > store_end (total_id_bytes claims 100 bytes)
    let mut store_bad_blk_cnt = vec![0u8; 4 + 24];
    store_bad_blk_cnt.write_u32::<LittleEndian>(0).unwrap();
    store_bad_blk_cnt.write_u32::<LittleEndian>(100).unwrap();
    let (_, raw_store_bc) = pack_raw_rseg(1, 1, &zm_ok, &inv_ok, &col_ok, &store_bad_blk_cnt, &[]);
    assert!(matches!(
        SegmentReader::open_from_bytes(raw_store_bc, dir.path().join("store_bc.rseg")),
        Err(RsError::CorruptData(msg)) if msg.contains("store block count")
    ));

    // block_data_off > store_end (blocks_count = 50 with no offset table)
    let mut store_bad_blk_offs = vec![0u8; 4 + 24];
    store_bad_blk_offs.write_u32::<LittleEndian>(0).unwrap();
    store_bad_blk_offs.write_u32::<LittleEndian>(0).unwrap();
    store_bad_blk_offs.write_u32::<LittleEndian>(50).unwrap();
    let (_, raw_store_bo) =
        pack_raw_rseg(1, 1, &zm_ok, &inv_ok, &col_ok, &store_bad_blk_offs, &[]);
    assert!(matches!(
        SegmentReader::open_from_bytes(raw_store_bo, dir.path().join("store_bo.rseg")),
        Err(RsError::CorruptData(msg)) if msg.contains("store block offsets")
    ));

    // 9. Vector section out of bounds.
    let (mut h, mut raw) = pack_raw_rseg(1, 1, &zm_ok, &inv_ok, &col_ok, &store_ok, &[]);
    h.vector_off = 999_999;
    h.vector_len = 16;
    patch_header_and_rechecksum(&mut raw, &h);
    assert!(matches!(
        SegmentReader::open_from_bytes(raw, dir.path().join("vec_oob.rseg")),
        Err(RsError::CorruptData(_))
    ));
}

#[test]
fn test_corrupt_columns_fst_and_row_store_runtime_checks() {
    let dir = tempdir().unwrap();
    let zm_ok = serde_json::to_vec(&SegmentZoneMap::default()).unwrap();
    let blk_ok = zstd::bulk::compress(&[1, 0, 0, 0, 2, 0, 0, 0, b'{', b'}'], 1).unwrap();
    let store_ok = minimal_store_for_single_doc("d0", &blk_ok);

    // 1. Corrupt FST bytes and out-of-range FST posting offset.
    // Build a valid FST mapping "bad_off" -> 99999 while postings_len is 4 bytes.
    let mut fst_b = fst::MapBuilder::memory();
    fst_b.insert(b"bad_off", 99999).unwrap();
    let valid_fst = fst_b.into_inner().unwrap();
    let corrupt_fst = b"NOT_A_VALID_FST".to_vec();

    let inv_dir = serde_json::to_vec(&json!([
        {
            "name": "bad_fst_field",
            "fst_off": 0, "fst_len": corrupt_fst.len(),
            "postings_off": 0, "postings_len": 0,
            "norms_off": 0, "norms_len": 0
        },
        {
            "name": "bad_post_off",
            "fst_off": corrupt_fst.len(), "fst_len": valid_fst.len(),
            "postings_off": corrupt_fst.len() + valid_fst.len(), "postings_len": 4,
            "norms_off": 0, "norms_len": 0
        }
    ]))
    .unwrap();
    let mut inv_sec = Vec::new();
    inv_sec.write_u32::<LittleEndian>(inv_dir.len() as u32).unwrap();
    inv_sec.extend_from_slice(&inv_dir);
    inv_sec.extend_from_slice(&corrupt_fst);
    inv_sec.extend_from_slice(&valid_fst);
    inv_sec.extend_from_slice(&[0u8; 4]);

    // 2. Columnar section containing truncated payloads for every column kind + valid legacy COL_KIND_BOOL.
    let mut col_payload = Vec::new();
    let mut add_col = |bytes: &[u8]| -> (usize, usize) {
        let off = col_payload.len();
        col_payload.extend_from_slice(bytes);
        (off, bytes.len())
    };
    let (i64s_off, i64s_len) = add_col(&[0u8; 2]); // too short for i64 single (needs 1 + 8)
    let (i64m_off, i64m_len) = add_col(&[0u8; 2]); // too short for i64 multi (needs 8)
    let (f64s_off, f64s_len) = add_col(&[0u8; 2]); // too short for f64 single
    let (f64m_off, f64m_len) = add_col(&[0u8; 2]); // too short for f64 multi
    let (bool_ok_off, bool_ok_len) = add_col(&[0b1, 0b1]); // valid legacy COL_KIND_BOOL (2 bytes)
    let (bool_bad_off, bool_bad_len) = add_col(&[0u8; 1]); // too short for bool (needs 2)
    let (kw_tiny_off, kw_tiny_len) = add_col(&[0u8; 2]); // < 4 bytes
    let (kw_doff_off, kw_doff_len) = add_col(&10u32.to_le_bytes()); // dict_count=10, no offsets
    let mut kw_dblob_bytes = Vec::new();
    kw_dblob_bytes.write_u32::<LittleEndian>(1).unwrap(); // dict_count=1
    kw_dblob_bytes.write_u32::<LittleEndian>(0).unwrap();
    kw_dblob_bytes.write_u32::<LittleEndian>(100).unwrap(); // blob len 100 > remaining
    let (kw_dblob_off, kw_dblob_len) = add_col(&kw_dblob_bytes);
    let mut kw_ords_bytes = Vec::new();
    kw_ords_bytes.write_u32::<LittleEndian>(0).unwrap(); // dict_count=0
    kw_ords_bytes.write_u32::<LittleEndian>(0).unwrap(); // blob len 0, no ords (needs 4 bytes)
    let (kw_ords_off, kw_ords_len) = add_col(&kw_ords_bytes);

    let col_dir = serde_json::to_vec(&json!([
        {"name": "i64s", "kind": COL_KIND_I64_SINGLE, "data_off": i64s_off, "data_len": i64s_len},
        {"name": "i64m", "kind": COL_KIND_I64_MULTI, "data_off": i64m_off, "data_len": i64m_len},
        {"name": "f64s", "kind": COL_KIND_F64_SINGLE, "data_off": f64s_off, "data_len": f64s_len},
        {"name": "f64m", "kind": COL_KIND_F64_MULTI, "data_off": f64m_off, "data_len": f64m_len},
        {"name": "b_ok", "kind": COL_KIND_BOOL, "data_off": bool_ok_off, "data_len": bool_ok_len},
        {"name": "b_bad", "kind": COL_KIND_BOOL, "data_off": bool_bad_off, "data_len": bool_bad_len},
        {"name": "kw_tiny", "kind": COL_KIND_KEYWORD_SINGLE, "data_off": kw_tiny_off, "data_len": kw_tiny_len},
        {"name": "kw_doff", "kind": COL_KIND_KEYWORD_SINGLE, "data_off": kw_doff_off, "data_len": kw_doff_len},
        {"name": "kw_dblob", "kind": COL_KIND_KEYWORD_SINGLE, "data_off": kw_dblob_off, "data_len": kw_dblob_len},
        {"name": "kw_ords", "kind": COL_KIND_KEYWORD_SINGLE, "data_off": kw_ords_off, "data_len": kw_ords_len}
    ]))
    .unwrap();
    let mut col_sec = Vec::new();
    col_sec.write_u32::<LittleEndian>(col_dir.len() as u32).unwrap();
    col_sec.extend_from_slice(&col_dir);
    col_sec.extend_from_slice(&col_payload);

    let (_, bytes) = pack_raw_rseg(1, 1, &zm_ok, &inv_sec, &col_sec, &store_ok, &[]);
    let reader = SegmentReader::open_from_bytes(bytes, dir.path().join("edge.rseg")).unwrap();

    assert!(reader.terms_with_prefix("bad_fst_field", "a").is_empty());
    assert!(reader.all_terms("bad_fst_field").is_empty());
    assert!(reader.term_postings("bad_post_off", "bad_off").is_none());

    assert!(reader.i64_column("i64s").is_none());
    assert!(reader.i64_column("i64m").is_none());
    assert!(reader.f64_column("f64s").is_none());
    assert!(reader.f64_column("f64m").is_none());
    assert_eq!(reader.bool_column("b_ok").unwrap().get(0), Some(true));
    assert!(reader.bool_column("b_bad").is_none());
    assert!(reader.keyword_column("kw_tiny").is_none());
    assert!(reader.keyword_column("kw_doff").is_none());
    assert!(reader.keyword_column("kw_dblob").is_none());
    assert!(reader.keyword_column("kw_ords").is_none());

    // 3. Row-store runtime corruption checks.
    let inv_empty = minimal_empty_dir_section();
    let col_empty = minimal_empty_dir_section();

    // 3a: doc_id_str with inverted offsets (s > e) and end > mmap.len() (by crafting 2 docs).
    let mut s_bad_ids = Vec::new();
    s_bad_ids.write_u32::<LittleEndian>(2).unwrap();
    s_bad_ids.extend_from_slice(&[0u8; 48]); // 2 DocMetas
    // doc 0: s=5, e=2 (inverted); doc 1: s=2, e=999999? Note: reader reads total_id_bytes from last offset!
    // So make doc 0: s=5, e=1 (inverted) and doc 1: s=1, e=2 (valid total_id_bytes=2) -> tests s > e.
    // Wait: for end > mmap.len() on doc 0, doc 0 can have s=0, e=999999 while doc 1 has e=2 (total=2)!
    s_bad_ids.write_u32::<LittleEndian>(5).unwrap(); // off[0] = 5
    s_bad_ids.write_u32::<LittleEndian>(1).unwrap(); // off[1] = 1 -> doc 0 has 5 > 1
    s_bad_ids.write_u32::<LittleEndian>(2).unwrap(); // off[2] = 2 -> total_id_bytes = 2
    s_bad_ids.extend_from_slice(b"ab");
    s_bad_ids.write_u32::<LittleEndian>(0).unwrap(); // 0 blocks -> also tests blocks_count == 0
    s_bad_ids.write_u64::<LittleEndian>(0).unwrap();
    let (_, raw_ids) = pack_raw_rseg(1, 2, &zm_ok, &inv_empty, &col_empty, &s_bad_ids, &[]);
    let r_ids = SegmentReader::open_from_bytes(raw_ids, dir.path().join("bad_ids.rseg")).unwrap();
    assert_eq!(r_ids.doc_id_str(0), None); // s > e
    assert!(matches!(
        r_ids.doc_source_bytes(0),
        Err(RsError::CorruptData(msg)) if msg.contains("store block index out of range")
    ));

    // end > mmap.len() in doc_id_str: doc 0 has s=0, e=999999, doc 1 has off[2]=0 (total_id_bytes=0)
    let mut s_id_oob = Vec::new();
    s_id_oob.write_u32::<LittleEndian>(2).unwrap();
    s_id_oob.extend_from_slice(&[0u8; 48]);
    s_id_oob.write_u32::<LittleEndian>(0).unwrap();
    s_id_oob.write_u32::<LittleEndian>(999_999).unwrap();
    s_id_oob.write_u32::<LittleEndian>(0).unwrap();
    s_id_oob.write_u32::<LittleEndian>(0).unwrap();
    s_id_oob.write_u64::<LittleEndian>(0).unwrap();
    let (_, raw_id_oob) = pack_raw_rseg(1, 2, &zm_ok, &inv_empty, &col_empty, &s_id_oob, &[]);
    let r_id_oob =
        SegmentReader::open_from_bytes(raw_id_oob, dir.path().join("id_oob.rseg")).unwrap();
    assert_eq!(r_id_oob.doc_id_str(0), None);

    // 3b: Inverted block offsets (b_start > b_end) and block slice past EOF.
    let mut s_inv_bo = Vec::new();
    s_inv_bo.write_u32::<LittleEndian>(1).unwrap();
    s_inv_bo.extend_from_slice(&[0u8; 24]);
    s_inv_bo.write_u32::<LittleEndian>(0).unwrap();
    s_inv_bo.write_u32::<LittleEndian>(0).unwrap();
    s_inv_bo.write_u32::<LittleEndian>(1).unwrap();
    s_inv_bo.write_u64::<LittleEndian>(10).unwrap(); // b_start = 10
    s_inv_bo.write_u64::<LittleEndian>(5).unwrap(); // b_end = 5
    let (_, raw_inv_bo) = pack_raw_rseg(1, 1, &zm_ok, &inv_empty, &col_empty, &s_inv_bo, &[]);
    let r_inv_bo =
        SegmentReader::open_from_bytes(raw_inv_bo, dir.path().join("inv_bo.rseg")).unwrap();
    assert!(matches!(
        r_inv_bo.doc_source_bytes(0),
        Err(RsError::CorruptData(msg)) if msg.contains("inverted store block offsets")
    ));

    let mut s_eof_bo = Vec::new();
    s_eof_bo.write_u32::<LittleEndian>(1).unwrap();
    s_eof_bo.extend_from_slice(&[0u8; 24]);
    s_eof_bo.write_u32::<LittleEndian>(0).unwrap();
    s_eof_bo.write_u32::<LittleEndian>(0).unwrap();
    s_eof_bo.write_u32::<LittleEndian>(1).unwrap();
    s_eof_bo.write_u64::<LittleEndian>(0).unwrap();
    s_eof_bo.write_u64::<LittleEndian>(999_999).unwrap(); // abs_end > mmap.len()
    let (_, raw_eof_bo) = pack_raw_rseg(1, 1, &zm_ok, &inv_empty, &col_empty, &s_eof_bo, &[]);
    let r_eof_bo =
        SegmentReader::open_from_bytes(raw_eof_bo, dir.path().join("eof_bo.rseg")).unwrap();
    assert!(matches!(
        r_eof_bo.doc_source_bytes(0),
        Err(RsError::CorruptData(msg)) if msg.contains("extends past end of segment")
    ));

    // 3c: Decompressed block malformed internal structures (truncated header, in_blk_idx >= cnt,
    // truncated length table, truncated payload).
    let cases: &[(&[u8], &str)] = &[
        (&[1, 2], "truncated store block header"),
        (&[0, 0, 0, 0], "in-block doc index out of range"),
        (&[5, 0, 0, 0, 1, 0], "store block length table truncated"),
        (
            &[1, 0, 0, 0, 100, 0, 0, 0, b'{', b'}'],
            "store block document payload truncated",
        ),
    ];
    for (idx, (raw_blk, expected_msg)) in cases.iter().enumerate() {
        let compressed = zstd::bulk::compress(raw_blk, 1).unwrap();
        let store = minimal_store_for_single_doc("d0", &compressed);
        let (_, buf) = pack_raw_rseg(1, 1, &zm_ok, &inv_empty, &col_empty, &store, &[]);
        let r = SegmentReader::open_from_bytes(buf, dir.path().join(format!("blk_{idx}.rseg")))
            .unwrap();
        assert!(
            matches!(r.doc_source_bytes(0), Err(RsError::CorruptData(m)) if m.contains(expected_msg)),
            "case {idx} did not match '{expected_msg}'"
        );
    }

    // 3d: Decompressed store block exceeding MAX_STORE_BLOCK_DECOMPRESSED_BYTES (zstd bomb defense).
    let mut enc = zstd::stream::write::Encoder::new(Vec::new(), 1).unwrap();
    let zero_chunk = vec![0u8; 1024 * 1024]; // 1 MiB chunk
    for _ in 0..129 {
        enc.write_all(&zero_chunk).unwrap();
    }
    let bomb_compressed = enc.finish().unwrap();
    let store_bomb = minimal_store_for_single_doc("d0", &bomb_compressed);
    let (_, raw_bomb) = pack_raw_rseg(1, 1, &zm_ok, &inv_empty, &col_empty, &store_bomb, &[]);
    let r_bomb =
        SegmentReader::open_from_bytes(raw_bomb, dir.path().join("bomb.rseg")).unwrap();
    assert!(matches!(
        r_bomb.doc_source_bytes(0),
        Err(RsError::CorruptData(m)) if m.contains("exceeds safety limit")
    ));
}

#[test]
fn test_direct_segment_merge_lookup_ord_store_cache_and_parallel_build() {
    use crate::segment::merger::merge_segments_direct;
    use rs_schema::IndexMapping;
    use serde_json::json;

    let dir = tempdir().unwrap();
    let mapping = IndexMapping::from_es_json(json!({
        "properties": {
            "title": { "type": "text" },
            "tag": { "type": "keyword" },
            "tags": { "type": "keyword" },
            "num": { "type": "long" },
            "nums": { "type": "long" },
            "score": { "type": "double" },
            "scores": { "type": "double" },
            "flag": { "type": "boolean" },
            "vec": { "type": "dense_vector", "dims": 4, "similarity": "cosine" }
        }
    }))
    .unwrap();

    // Segment 1: >= 128 docs triggers parallel tokenization, parallel inverted encoding,
    // parallel Zstd store block compression, and multi-block postings.
    let mut staged1 = Vec::with_capacity(140);
    for i in 0..140u32 {
        let doc = json!({
            "title": format!("rustsearch distributed engine doc_{i}"),
            "tag": if i % 2 == 0 { "alpha" } else { "beta" },
            "tags": [format!("t{}", i % 5), "common"],
            "num": i as i64 * 10,
            "nums": [i as i64, (i as i64) + 1],
            "score": (i as f64) * 0.5,
            "scores": [1.25, 2.5],
            "flag": i % 3 == 0,
            "vec": [1.0, (i as f32) * 0.01, 0.0, 0.0]
        });
        let raw = serde_json::to_vec(&doc).unwrap();
        let (extracted, _) = mapping.extract_document(&doc).unwrap();
        staged1.push(StagedDoc {
            meta: DocMeta {
                seq_no: i as u64 + 1,
                primary_term: 1,
                version: 1,
            },
            id: format!("s1_{i}"),
            source: raw,
            extracted,
        });
    }
    let p1 = dir.path().join("seg_000001.rseg");
    build_segment(1, &staged1, &p1).unwrap();
    let seg1 = Arc::new(SegmentReader::open(&p1).unwrap());

    // Segment 2: 20 docs with overlapping + unique terms and vectors.
    let mut staged2 = Vec::with_capacity(20);
    for i in 0..20u32 {
        let doc = json!({
            "title": format!("distributed vector search extra_{i}"),
            "tag": "gamma",
            "tags": ["z_only", "common"],
            "num": 5000 + i as i64,
            "nums": [900, 901],
            "score": 99.5,
            "scores": [3.5],
            "flag": false,
            "vec": [0.0, 1.0, (i as f32) * 0.005, 0.0]
        });
        let raw = serde_json::to_vec(&doc).unwrap();
        let (extracted, _) = mapping.extract_document(&doc).unwrap();
        staged2.push(StagedDoc {
            meta: DocMeta {
                seq_no: 200 + i as u64,
                primary_term: 1,
                version: 1,
            },
            id: format!("s2_{i}"),
            source: raw,
            extracted,
        });
    }
    let p2 = dir.path().join("seg_000002.rseg");
    build_segment(2, &staged2, &p2).unwrap();
    let seg2 = Arc::new(SegmentReader::open(&p2).unwrap());

    // Verify deletes_version increments on mark_deleted + lookup_ord binary search + store cache hits.
    assert_eq!(seg1.deletes_version(), 0);
    seg1.mark_deleted(0);
    seg1.mark_deleted(1);
    assert_eq!(seg1.deletes_version(), 2);

    let kw1 = seg1.keyword_column("tag").unwrap();
    let ord_a = kw1.lookup_ord("alpha").unwrap();
    assert_eq!(kw1.dict_str(ord_a), "alpha");
    assert!(kw1.lookup_ord("beta").is_some());
    assert!(kw1.lookup_ord("nonexistent").is_none());

    // Read same doc twice -> exercises Zstd store block cache hit path.
    let b_first = seg1.doc_source_bytes(2).unwrap();
    let b_cached = seg1.doc_source_bytes(2).unwrap();
    assert_eq!(b_first, b_cached);

    // PostingCursor::advance_block_to & prev_last_doc across multi-block postings (>128 docs).
    let mut cur = seg1.term_postings("title", "rustsearch").unwrap();
    assert!(cur.advance_block_to(130).is_some());
    assert!(cur.prev_last_doc() >= 127);
    assert!(cur.advance_block_to(999_999).is_none());

    // Direct zero-JSON segment merge!
    let merged_path = dir.path().join("seg_000003.rseg");
    let doc_map = merge_segments_direct(3, &[seg1.clone(), seg2.clone()], &merged_path).unwrap();
    assert_eq!(doc_map.len(), 158); // 140 - 2 deleted + 20

    let merged = SegmentReader::open(&merged_path).unwrap();
    assert_eq!(merged.doc_count, 158);
    assert_eq!(merged.doc_id_str(0), Some("s1_2"));
    assert_eq!(merged.doc_id_str(157), Some("s2_19"));

    // Verify inverted postings, positions, columnar views, zonemap, bloom, source, and vectors survived merge.
    let kw_m = merged.keyword_column("tag").unwrap();
    assert!(kw_m.lookup_ord("alpha").is_some());
    assert!(kw_m.lookup_ord("gamma").is_some());
    assert!(merged.may_match_keyword("tag", "gamma"));
    assert!(merged.may_match_i64_range("num", Some(5000), Some(5019)));
    assert_eq!(merged.i64_column("num").unwrap().get_first(138), Some(5000));
    assert_eq!(merged.f64_column("score").unwrap().get_first(138), Some(99.5));
    assert!(merged.bool_column("flag").unwrap().contains(138, false));

    let mut m_cur = merged.term_postings("title", "distributed").unwrap();
    assert!(m_cur.doc_freq == 158);
    assert!(m_cur.next_block().is_some());
    let pos = m_cur.decode_positions();
    assert!(!pos[0].is_empty());

    // Vector index merged directly via iter_dequantized_vectors!
    let vh = merged.vector_index("vec").unwrap();
    let mut all_live = RoaringBitmap::new();
    all_live.insert_range(0..merged.doc_count);
    let nn = vh.search(&[0.0, 1.0, 0.0, 0.0], 5, 64, &all_live).unwrap();
    assert!(!nn.is_empty());
    assert!(nn[0].0 >= 138); // s2 docs have [0, 1, 0, 0]

    // Empty merge (all docs deleted) returns empty map cleanly without creating corrupt file.
    for d in 0..seg2.doc_count {
        seg2.mark_deleted(d);
    }
    let empty_path = dir.path().join("seg_empty.rseg");
    let empty_map = merge_segments_direct(4, &[seg2], &empty_path).unwrap();
    assert!(empty_map.is_empty());
}
