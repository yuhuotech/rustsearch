use super::*;
use rs_schema::{DynamicMode, FieldMapping, FieldType};
use serde_json::json;
use tempfile::tempdir;

struct MapColdFetcher {
    blobs: Mutex<HashMap<String, Result<Vec<u8>>>>,
}

impl MapColdFetcher {
    fn new() -> Self {
        Self {
            blobs: Mutex::new(HashMap::new()),
        }
    }

    fn insert_ok(&self, key: &str, bytes: Vec<u8>) {
        self.blobs.lock().insert(key.to_string(), Ok(bytes));
    }

    fn insert_err(&self, key: &str, msg: &str) {
        self.blobs
            .lock()
            .insert(key.to_string(), Err(RsError::Internal(msg.to_string())));
    }
}

impl ColdSegmentFetcher for MapColdFetcher {
    fn fetch_segment(&self, remote_key: &str) -> Result<Vec<u8>> {
        match self.blobs.lock().get(remote_key) {
            Some(Ok(b)) => Ok(b.clone()),
            Some(Err(e)) => Err(RsError::Internal(e.to_string())),
            None => Err(RsError::Internal(format!("missing cold key {remote_key}"))),
        }
    }
}

fn open_test_shard(
    dir: &Path,
    mapping: Arc<RwLock<IndexMapping>>,
    flush_docs: usize,
) -> Shard {
    Shard::open(
        "test_idx".into(),
        0,
        dir.to_path_buf(),
        mapping,
        WalSyncMode::Always,
        flush_docs,
        64 * 1024 * 1024,
    )
    .unwrap()
}

#[test]
fn test_shard_put_create_occ_invalid_json_strict_mapping_and_delete_edges() {
    let dir = tempdir().unwrap();
    let mut initial_map = IndexMapping::default();
    initial_map.dynamic = DynamicMode::Strict;
    initial_map
        .properties
        .insert("title".into(), FieldMapping::simple(FieldType::Text));
    initial_map
        .properties
        .insert("count".into(), FieldMapping::simple(FieldType::Long));
    let mapping = Arc::new(RwLock::new(initial_map));
    let shard = open_test_shard(dir.path(), mapping, 100);

    // 1. Empty batch returns empty outcomes and mapping_changed == false.
    let (empty_out, changed) = shard.apply_batch(vec![]).unwrap();
    assert!(empty_out.is_empty());
    assert!(!changed);

    // 2. Put Create succeeds on new doc, conflicts on duplicate Create.
    let (res, _) = shard
        .apply_batch(vec![
            ShardWriteRequest::Put {
                id: "1".into(),
                source: br#"{"title":"hello","count":1}"#.to_vec(),
                op_type: WriteOpType::Create,
                if_seq_no: None,
                if_primary_term: None,
            },
            ShardWriteRequest::Put {
                id: "1".into(),
                source: br#"{"title":"dup","count":2}"#.to_vec(),
                op_type: WriteOpType::Create,
                if_seq_no: None,
                if_primary_term: None,
            },
        ])
        .unwrap();
    let created = res[0].as_ref().unwrap();
    assert_eq!(created.result, "created");
    assert!(matches!(res[1], Err(RsError::VersionConflict { .. })));

    // 3. Real-time GET from MemTable (before refresh).
    let got_mem = shard.get_doc("1").unwrap().expect("doc in memtable");
    assert_eq!(got_mem.meta.seq_no, created.seq_no);
    assert_eq!(got_mem.meta.version, 1);

    // 4. Invalid JSON and strict mapping violation are returned as per-item errors.
    let (err_res, _) = shard
        .apply_batch(vec![
            ShardWriteRequest::Put {
                id: "bad_json".into(),
                source: b"{invalid".to_vec(),
                op_type: WriteOpType::Index,
                if_seq_no: None,
                if_primary_term: None,
            },
            ShardWriteRequest::Put {
                id: "strict_fail".into(),
                source: br#"{"unknown_field":"nope"}"#.to_vec(),
                op_type: WriteOpType::Index,
                if_seq_no: None,
                if_primary_term: None,
            },
        ])
        .unwrap();
    assert!(matches!(err_res[0], Err(RsError::MapperParsing(_))));
    assert!(err_res[1].is_err());

    // 5. OCC checks: matching (seq_no, term) succeeds; wrong seq_no fails; OCC on missing doc fails.
    let (occ_res, _) = shard
        .apply_batch(vec![
            ShardWriteRequest::Put {
                id: "1".into(),
                source: br#"{"title":"updated","count":2}"#.to_vec(),
                op_type: WriteOpType::Index,
                if_seq_no: Some(created.seq_no),
                if_primary_term: Some(created.primary_term),
            },
            ShardWriteRequest::Put {
                id: "1".into(),
                source: br#"{"title":"stale","count":3}"#.to_vec(),
                op_type: WriteOpType::Index,
                if_seq_no: Some(created.seq_no), // now stale!
                if_primary_term: Some(created.primary_term),
            },
            ShardWriteRequest::Put {
                id: "ghost".into(),
                source: br#"{"title":"missing","count":0}"#.to_vec(),
                op_type: WriteOpType::Index,
                if_seq_no: Some(1),
                if_primary_term: Some(1),
            },
        ])
        .unwrap();
    let updated = occ_res[0].as_ref().unwrap();
    assert_eq!(updated.result, "updated");
    assert_eq!(updated.version, 2);
    assert!(matches!(occ_res[1], Err(RsError::VersionConflict { .. })));
    assert!(matches!(occ_res[2], Err(RsError::VersionConflict { .. })));

    // 6. Delete: not_found, OCC conflict, and matching OCC delete.
    let (del_res, _) = shard
        .apply_batch(vec![
            ShardWriteRequest::Delete {
                id: "never_existed".into(),
                if_seq_no: None,
                if_primary_term: None,
            },
            ShardWriteRequest::Delete {
                id: "1".into(),
                if_seq_no: Some(9999),
                if_primary_term: Some(1),
            },
            ShardWriteRequest::Delete {
                id: "1".into(),
                if_seq_no: Some(updated.seq_no),
                if_primary_term: Some(updated.primary_term),
            },
        ])
        .unwrap();
    assert_eq!(del_res[0].as_ref().unwrap().result, "not_found");
    assert!(matches!(del_res[1], Err(RsError::VersionConflict { .. })));
    assert_eq!(del_res[2].as_ref().unwrap().result, "deleted");
    assert!(shard.get_doc("1").unwrap().is_none());
}

#[test]
fn test_shard_update_upsert_script_update_and_same_batch_overlay() {
    let dir = tempdir().unwrap();
    let mut m = IndexMapping::default();
    m.properties
        .insert("num".into(), FieldMapping::simple(FieldType::Long));
    let mapping = Arc::new(RwLock::new(m));
    let shard = open_test_shard(dir.path(), mapping, 100);

    // 1. Update missing doc with doc_as_upsert=false -> DocumentMissing.
    //    Update missing doc with doc_as_upsert=true -> created + dynamic mapping changed.
    //    Same-batch Update on newly created doc hits batch_latest overlay.
    let (res, mapping_changed) = shard
        .apply_batch(vec![
            ShardWriteRequest::Update {
                id: "missing".into(),
                doc_patch: json!({"num": 1}),
                doc_as_upsert: false,
                if_seq_no: None,
                if_primary_term: None,
            },
            ShardWriteRequest::Update {
                id: "u1".into(),
                doc_patch: json!({"num": 10, "extra_str": "hello"}),
                doc_as_upsert: true,
                if_seq_no: None,
                if_primary_term: None,
            },
            ShardWriteRequest::Update {
                id: "u1".into(),
                doc_patch: json!({"num": 20}),
                doc_as_upsert: false,
                if_seq_no: None,
                if_primary_term: None,
            },
        ])
        .unwrap();
    assert!(mapping_changed);
    assert!(matches!(res[0], Err(RsError::DocumentMissing { .. })));
    assert_eq!(res[1].as_ref().unwrap().result, "created");
    let u1_upd = res[2].as_ref().unwrap();
    assert_eq!(u1_upd.result, "updated");

    // 2. Update OCC mismatch & Update extraction error (invalid long value).
    //    Also tests lookup_doc_locked from MemTable (since u1 is not flushed yet).
    let (res2, _) = shard
        .apply_batch(vec![
            ShardWriteRequest::Update {
                id: "u1".into(),
                doc_patch: json!({"num": 30}),
                doc_as_upsert: false,
                if_seq_no: Some(999),
                if_primary_term: Some(1),
            },
            ShardWriteRequest::Update {
                id: "u1".into(),
                doc_patch: json!({"num": "not_a_number"}),
                doc_as_upsert: false,
                if_seq_no: Some(u1_upd.seq_no),
                if_primary_term: Some(u1_upd.primary_term),
            },
        ])
        .unwrap();
    assert!(matches!(res2[0], Err(RsError::VersionConflict { .. })));
    assert!(res2[1].is_err());

    // 3. ScriptUpdate matrix:
    //    - missing without upsert -> DocumentMissing
    //    - missing with upsert -> created + dynamic field mapping_changed
    //    - OCC mismatch -> VersionConflict
    //    - syntax error script -> Err
    //    - ctx.op = 'noop' -> noop
    //    - extraction error after script mutation -> Err
    //    - normal script update -> updated
    //    - ctx.op = 'delete' -> deleted
    let (sres, s_changed) = shard
        .apply_batch(vec![
            ShardWriteRequest::ScriptUpdate {
                id: "s_missing".into(),
                script: ScriptSpec::from_es_json(&json!("ctx._source.num += 1")).unwrap(),
                upsert: None,
                if_seq_no: None,
                if_primary_term: None,
            },
            ShardWriteRequest::ScriptUpdate {
                id: "s1".into(),
                script: ScriptSpec::from_es_json(&json!("ctx._source.num += 1")).unwrap(),
                upsert: Some(json!({"num": 5, "script_new_field": "init"})),
                if_seq_no: None,
                if_primary_term: None,
            },
            ShardWriteRequest::ScriptUpdate {
                id: "s1".into(),
                script: ScriptSpec::from_es_json(&json!("ctx._source.num += 1")).unwrap(),
                upsert: None,
                if_seq_no: Some(999),
                if_primary_term: Some(1),
            },
            ShardWriteRequest::ScriptUpdate {
                id: "s1".into(),
                script: ScriptSpec::from_es_json(&json!("this is %%% invalid syntax")).unwrap(),
                upsert: None,
                if_seq_no: None,
                if_primary_term: None,
            },
            ShardWriteRequest::ScriptUpdate {
                id: "s1".into(),
                script: ScriptSpec::from_es_json(&json!("ctx.op = 'noop'")).unwrap(),
                upsert: None,
                if_seq_no: None,
                if_primary_term: None,
            },
            ShardWriteRequest::ScriptUpdate {
                id: "s1".into(),
                script: ScriptSpec::from_es_json(&json!("ctx._source.num = 'bad_long'")).unwrap(),
                upsert: None,
                if_seq_no: None,
                if_primary_term: None,
            },
            ShardWriteRequest::ScriptUpdate {
                id: "s1".into(),
                script: ScriptSpec::from_es_json(&json!("ctx._source.num += 7")).unwrap(),
                upsert: None,
                if_seq_no: None,
                if_primary_term: None,
            },
            ShardWriteRequest::ScriptUpdate {
                id: "s1".into(),
                script: ScriptSpec::from_es_json(&json!("ctx.op = 'delete'")).unwrap(),
                upsert: None,
                if_seq_no: None,
                if_primary_term: None,
            },
        ])
        .unwrap();
    assert!(s_changed);
    assert!(matches!(sres[0], Err(RsError::DocumentMissing { .. })));
    assert_eq!(sres[1].as_ref().unwrap().result, "created");
    assert!(matches!(sres[2], Err(RsError::VersionConflict { .. })));
    assert!(sres[3].is_err());
    assert_eq!(sres[4].as_ref().unwrap().result, "noop");
    assert!(sres[5].is_err());
    assert_eq!(sres[6].as_ref().unwrap().result, "updated");
    assert_eq!(sres[7].as_ref().unwrap().result, "deleted");
    assert!(shard.get_doc("s1").unwrap().is_none());
}

#[test]
fn test_shard_auto_flush_refresh_failure_rollback_background_merge_and_empty_merge() {
    let dir = tempdir().unwrap();
    let mapping = Arc::new(RwLock::new(IndexMapping::default()));
    // flush_docs_threshold = 2 triggers automatic refresh in apply_batch.
    let shard = open_test_shard(dir.path(), mapping.clone(), 2);

    shard
        .apply_batch(vec![
            ShardWriteRequest::Put {
                id: "a".into(),
                source: br#"{"v":1}"#.to_vec(),
                op_type: WriteOpType::Index,
                if_seq_no: None,
                if_primary_term: None,
            },
            ShardWriteRequest::Put {
                id: "b".into(),
                source: br#"{"v":2}"#.to_vec(),
                op_type: WriteOpType::Index,
                if_seq_no: None,
                if_primary_term: None,
            },
        ])
        .unwrap();
    assert_eq!(shard.stats().segment_count, 1);
    assert_eq!(shard.stats().memtable_docs, 0);

    // force_merge when segments <= max_segments returns Ok(0); maybe_background_merge (< 8) returns Ok(0).
    assert_eq!(shard.force_merge(1).unwrap(), 0);
    assert_eq!(shard.maybe_background_merge().unwrap(), 0);

    // Simulate transient build failure during refresh() by creating a directory where the next `.rseg.tmp` file goes.
    shard
        .apply_batch(vec![ShardWriteRequest::Put {
            id: "c".into(),
            source: br#"{"v":3}"#.to_vec(),
            op_type: WriteOpType::Index,
            if_seq_no: None,
            if_primary_term: None,
        }])
        .unwrap();
    let next_seg_id = shard.next_segment_id.load(Ordering::Relaxed);
    let blocker_tmp = segment_file_path(&shard.dir, next_seg_id).with_extension("rseg.tmp");
    std::fs::create_dir(&blocker_tmp).unwrap();

    // Refresh must fail and roll back "c" into MemTable without losing it!
    assert!(shard.refresh().is_err());
    std::fs::remove_dir(&blocker_tmp).unwrap();
    let recovered_c = shard
        .get_doc("c")
        .unwrap()
        .expect("doc c must remain readable after failed refresh rollback");
    assert_eq!(recovered_c.source, br#"{"v":3}"#.to_vec());
    // Subsequent refresh succeeds cleanly.
    assert!(shard.refresh().unwrap());
    assert_eq!(shard.stats().segment_count, 2);

    // Create enough segments (>= 8) so tiered maybe_background_merge compacts a bounded batch.
    for i in 0..7 {
        shard
            .apply_batch(vec![ShardWriteRequest::Put {
                id: format!("m_{i}"),
                source: format!(r#"{{"v":{i}}}"#).into_bytes(),
                op_type: WriteOpType::Index,
                if_seq_no: None,
                if_primary_term: None,
            }])
            .unwrap();
        shard.refresh().unwrap();
    }
    let before_merge = shard.stats().segment_count;
    assert!(before_merge >= 8);
    let merged = shard.maybe_background_merge().unwrap();
    assert!(merged >= 4);
    assert!(shard.stats().segment_count < before_merge);
    // Explicit force_merge(1) compacts all remaining segments into 1.
    let _ = shard.force_merge(1).unwrap();
    assert_eq!(shard.stats().segment_count, 1);

    // Delete every doc, flush a second segment, delete its doc too, then force_merge -> live_staged empty -> 0 segments!
    shard
        .apply_batch(vec![ShardWriteRequest::Put {
            id: "temp_doc".into(),
            source: br#"{"v":99}"#.to_vec(),
            op_type: WriteOpType::Index,
            if_seq_no: None,
            if_primary_term: None,
        }])
        .unwrap();
    shard.refresh().unwrap();
    assert_eq!(shard.stats().segment_count, 2);

    let all_ids: Vec<String> = shard
        .export_all_live_docs()
        .unwrap()
        .into_iter()
        .map(|(id, _)| id)
        .collect();
    let del_reqs: Vec<ShardWriteRequest> = all_ids
        .into_iter()
        .map(|id| ShardWriteRequest::Delete {
            id,
            if_seq_no: None,
            if_primary_term: None,
        })
        .collect();
    shard.apply_batch(del_reqs).unwrap();
    shard.refresh().unwrap();
    let merged_empty = shard.force_merge(1).unwrap();
    assert_eq!(merged_empty, 2);
    assert_eq!(shard.stats().segment_count, 0);
    assert_eq!(shard.stats().live_docs, 0);
}

#[test]
fn test_shard_reopen_missing_segment_cold_reopen_and_wal_dynamic_mapping() {
    let dir = tempdir().unwrap();

    // 1. WAL replay merges dynamically inferred mapping when reopening with fresh empty IndexMapping.
    {
        let shard = open_test_shard(dir.path(), Arc::new(RwLock::new(IndexMapping::default())), 100);
        shard
            .apply_batch(vec![ShardWriteRequest::Put {
                id: "wal_dyn".into(),
                source: br#"{"fresh_field":"hello","n":42}"#.to_vec(),
                op_type: WriteOpType::Index,
                if_seq_no: None,
                if_primary_term: None,
            }])
            .unwrap();
        // Drop without refresh so WAL replay runs on reopen.
    }
    let fresh_mapping = Arc::new(RwLock::new(IndexMapping::default()));
    {
        let shard = open_test_shard(dir.path(), fresh_mapping.clone(), 100);
        assert!(shard.get_doc("wal_dyn").unwrap().is_some());
        assert!(fresh_mapping.read().resolve_field("fresh_field").is_some());
    }

    // 2. Cold segment offload persists deletes and survives restart without local `.rseg` file.
    let fetcher = Arc::new(MapColdFetcher::new());
    let seg_id_offloaded;
    {
        let shard = open_test_shard(dir.path(), fresh_mapping.clone(), 100);
        shard
            .apply_batch(vec![
                ShardWriteRequest::Put {
                    id: "keep".into(),
                    source: br#"{"fresh_field":"keep"}"#.to_vec(),
                    op_type: WriteOpType::Index,
                    if_seq_no: None,
                    if_primary_term: None,
                },
                ShardWriteRequest::Put {
                    id: "drop_me".into(),
                    source: br#"{"fresh_field":"drop"}"#.to_vec(),
                    op_type: WriteOpType::Index,
                    if_seq_no: None,
                    if_primary_term: None,
                },
            ])
            .unwrap();
        shard.refresh().unwrap();

        // Mark drop_me deleted (tombstone in memory), then offload segment to cold.
        let seg = shard.hot_segments_snapshot().last().unwrap().clone();
        seg_id_offloaded = seg.segment_id;
        shard
            .apply_batch(vec![ShardWriteRequest::Delete {
                id: "drop_me".into(),
                if_seq_no: None,
                if_primary_term: None,
            }])
            .unwrap();
        let seg_bytes = std::fs::read(&seg.path).unwrap();
        fetcher.insert_ok("cold/offloaded", seg_bytes);
        shard
            .offload_segment_to_cold(seg_id_offloaded, "cold/offloaded".into())
            .unwrap();
        assert_eq!(
            shard.cold_segment_keys().get(&seg_id_offloaded).map(String::as_str),
            Some("cold/offloaded")
        );
    }

    // Reopen shard: missing local `.rseg` is allowed because it is in `cold_segments`.
    {
        let shard = open_test_shard(dir.path(), fresh_mapping.clone(), 100);
        // Without cold_fetcher, ensure_cold_segments_loaded returns cleanly without panic.
        shard.ensure_cold_segments_loaded();
        assert!(shard.hot_segments_snapshot().iter().all(|s| s.segment_id != seg_id_offloaded));

        // Register fetcher returning fetch error -> warns cleanly.
        let err_fetcher = Arc::new(MapColdFetcher::new());
        err_fetcher.insert_err("cold/offloaded", "s3 timeout");
        shard.set_cold_fetcher(err_fetcher);
        shard.ensure_cold_segments_loaded();

        // Register fetcher returning corrupt segment bytes -> warns cleanly.
        let bad_fetcher = Arc::new(MapColdFetcher::new());
        bad_fetcher.insert_ok("cold/offloaded", b"corrupt_bytes".to_vec());
        shard.set_cold_fetcher(bad_fetcher);
        shard.ensure_cold_segments_loaded();

        // Register valid fetcher -> hydrates cold segment, skips tombstoned doc_id, updates primary_index
        // even when an older placeholder exists with lower seq_no!
        shard.primary_index.insert(
            "keep".into(),
            DocLocation::MemTable {
                wal_gen: 0,
                slot: 0,
                meta: DocMeta {
                    seq_no: 0,
                    primary_term: 1,
                    version: 1,
                },
            },
        );
        shard.set_cold_fetcher(fetcher.clone());
        let doc = shard.get_doc("keep").unwrap().expect("cold doc hydrated");
        assert_eq!(doc.source, br#"{"fresh_field":"keep"}"#.to_vec());
        assert!(shard.get_doc("drop_me").unwrap().is_none());

        // Clear cold loaded segments evicts hydrated reader while preserving cold_segment_keys.
        assert_eq!(shard.clear_cold_loaded_segments(), 1);
        assert_eq!(shard.cold_segment_keys().len(), 1);
    }

    // 3. Reopen when manifest references a missing NON-cold segment returns CorruptData.
    let dir2 = tempdir().unwrap();
    let shard2 = open_test_shard(dir2.path(), Arc::new(RwLock::new(IndexMapping::default())), 100);
    shard2
        .apply_batch(vec![ShardWriteRequest::Put {
            id: "x".into(),
            source: br#"{"a":1}"#.to_vec(),
            op_type: WriteOpType::Index,
            if_seq_no: None,
            if_primary_term: None,
        }])
        .unwrap();
    shard2.refresh().unwrap();
    let seg_path = shard2.segments_snapshot()[0].path.clone();
    drop(shard2);
    std::fs::remove_file(&seg_path).unwrap();

    let err = Shard::open(
        "test_idx".into(),
        0,
        dir2.path().to_path_buf(),
        Arc::new(RwLock::new(IndexMapping::default())),
        WalSyncMode::Always,
        100,
        64 * 1024 * 1024,
    )
    .err()
    .expect("missing local segment must fail");
    assert!(matches!(err, RsError::CorruptData(m) if m.contains("missing segment")));
}

#[test]
fn test_shard_flushing_fallback_and_export_ops_and_live_docs() {
    let dir = tempdir().unwrap();
    let mapping = Arc::new(RwLock::new(IndexMapping::default()));
    let shard = open_test_shard(dir.path(), mapping, 100);

    // Write d1, d2, d3 and flush to segment.
    let (r1, _) = shard
        .apply_batch(vec![
            ShardWriteRequest::Put {
                id: "d1".into(),
                source: br#"{"v":1}"#.to_vec(),
                op_type: WriteOpType::Index,
                if_seq_no: None,
                if_primary_term: None,
            },
            ShardWriteRequest::Put {
                id: "d2".into(),
                source: br#"{"v":2}"#.to_vec(),
                op_type: WriteOpType::Index,
                if_seq_no: None,
                if_primary_term: None,
            },
            ShardWriteRequest::Put {
                id: "d3".into(),
                source: br#"{"v":3}"#.to_vec(),
                op_type: WriteOpType::Index,
                if_seq_no: None,
                if_primary_term: None,
            },
        ])
        .unwrap();
    let seq1 = r1[0].as_ref().unwrap().seq_no;
    shard.refresh().unwrap();

    // Update d2 in MemTable (higher seq_no than segment) and delete d3.
    shard
        .apply_batch(vec![
            ShardWriteRequest::Put {
                id: "d2".into(),
                source: br#"{"v":22}"#.to_vec(),
                op_type: WriteOpType::Index,
                if_seq_no: None,
                if_primary_term: None,
            },
            ShardWriteRequest::Delete {
                id: "d3".into(),
                if_seq_no: None,
                if_primary_term: None,
            },
            ShardWriteRequest::Put {
                id: "d4".into(),
                source: br#"{"v":4}"#.to_vec(),
                op_type: WriteOpType::Index,
                if_seq_no: None,
                if_primary_term: None,
            },
        ])
        .unwrap();

    // Simulate an in-flight flushing doc `d_flush` with a real monotonic seq_no so a subsequent
    // Update receives a higher seq_no and triggers `record_if_newer` upgrades during export.
    let flush_seq = shard.next_seq_no.fetch_add(1, Ordering::Relaxed);
    let flush_meta = DocMeta {
        seq_no: flush_seq,
        primary_term: 1,
        version: 1,
    };
    {
        let mut id_to_slot = HashMap::new();
        id_to_slot.insert("d_flush".into(), 0usize);
        let staged = StagedDoc {
            id: "d_flush".into(),
            meta: flush_meta,
            source: br#"{"v":50}"#.to_vec(),
            extracted: rs_schema::ExtractedDoc::default(),
        };
        *shard.flushing_docs.write() = Some(FlushingBatch {
            docs: Arc::new(vec![staged]),
            id_to_slot,
        });
    }
    shard.primary_index.insert(
        "d_flush".into(),
        DocLocation::Flushing {
            wal_gen: 99,
            meta: flush_meta,
        },
    );

    // 1. get_doc resolves DocLocation::Flushing via get_doc_fallback.
    let fdoc = shard
        .get_doc("d_flush")
        .unwrap()
        .expect("flushing doc readable");
    assert_eq!(fdoc.source, br#"{"v":50}"#.to_vec());

    // 2. lookup_meta_locked & lookup_doc_locked handle DocLocation::Flushing (e.g. Update on flushing doc).
    let (upd_flush, _) = shard
        .apply_batch(vec![ShardWriteRequest::Update {
            id: "d_flush".into(),
            doc_patch: json!({"patched": true}),
            doc_as_upsert: false,
            if_seq_no: Some(flush_seq),
            if_primary_term: Some(1),
        }])
        .unwrap();
    assert_eq!(upd_flush[0].as_ref().unwrap().result, "updated");

    // 3. export_ops_since(seq1) includes d2 (newer MemTable v22), d4, d_flush (sorted by seq_no), excludes d1 and deleted d3.
    let exported = shard.export_ops_since(seq1).unwrap();
    let exported_ids: Vec<&str> = exported.iter().map(|(id, _, _)| id.as_str()).collect();
    assert!(!exported_ids.contains(&"d1"));
    assert!(!exported_ids.contains(&"d3"));
    assert!(exported_ids.contains(&"d2"));
    assert!(exported_ids.contains(&"d4"));
    assert!(exported_ids.contains(&"d_flush"));
    let d2_entry = exported.iter().find(|(id, _, _)| id == "d2").unwrap();
    assert_eq!(d2_entry.2, br#"{"v":22}"#.to_vec());
    let flush_entry = exported.iter().find(|(id, _, _)| id == "d_flush").unwrap();
    let flush_val: Value = serde_json::from_slice(&flush_entry.2).unwrap();
    assert_eq!(flush_val["patched"], true);

    // 4. export_all_live_docs combines Segments + Flushing + MemTable, choosing newest seq_no per id.
    let all_live: HashMap<String, Vec<u8>> = shard
        .export_all_live_docs()
        .unwrap()
        .into_iter()
        .collect();
    assert_eq!(all_live.get("d1").unwrap(), br#"{"v":1}"#);
    assert_eq!(all_live.get("d2").unwrap(), br#"{"v":22}"#);
    assert!(!all_live.contains_key("d3"));
    assert_eq!(all_live.get("d4").unwrap(), br#"{"v":4}"#);
    let live_flush_val: Value = serde_json::from_slice(all_live.get("d_flush").unwrap()).unwrap();
    assert_eq!(live_flush_val["patched"], true);

    // 5. get_doc_fallback covers MemTable, Segment, and None cases directly.
    *shard.flushing_docs.write() = None;
    assert!(shard.get_doc_fallback("d4").unwrap().is_some()); // MemTable branch
    assert!(shard.get_doc_fallback("d1").unwrap().is_some()); // Segment branch
    assert!(shard.get_doc_fallback("nonexistent").unwrap().is_none()); // None branch
    // Stale MemTable wal_gen falls back cleanly to get_doc_fallback -> None when cleared.
    shard.primary_index.insert(
        "stale_mem".into(),
        DocLocation::MemTable {
            wal_gen: 99999,
            slot: 99999,
            meta: flush_meta,
        },
    );
    assert!(shard.get_doc("stale_mem").unwrap().is_none());
    // Stale Segment id falls back to get_doc_fallback -> None.
    shard.primary_index.insert(
        "stale_seg".into(),
        DocLocation::Segment {
            segment_id: 99999,
            doc_id: 0,
            meta: flush_meta,
        },
    );
    assert!(shard.get_doc("stale_seg").unwrap().is_none());
    // Flushing location with empty flushing_docs returns None.
    shard.primary_index.insert(
        "gone_flush".into(),
        DocLocation::Flushing {
            wal_gen: 99,
            meta: flush_meta,
        },
    );
    assert!(shard.get_doc("gone_flush").unwrap().is_none());
    // Segment doc marked deleted directly in segment returns None in get_doc.
    if let Some(loc) = shard.primary_index.get("d1").map(|v| *v) {
        if let DocLocation::Segment {
            segment_id, doc_id, ..
        } = loc
        {
            let segs = shard.segments.load();
            segs.iter()
                .find(|s| s.segment_id == segment_id)
                .unwrap()
                .mark_deleted(doc_id);
            assert!(shard.get_doc("d1").unwrap().is_none());
        }
    }
}

#[test]
fn test_shard_concurrent_writes_deletes_refresh_and_merge_consistency() {
    let dir = tempdir().unwrap();
    let mapping = Arc::new(RwLock::new(IndexMapping::default()));
    let shard = Arc::new(open_test_shard(dir.path(), mapping, 500));

    let s_writer = shard.clone();
    let writer = std::thread::spawn(move || {
        for round in 0..25u32 {
            let mut batch = Vec::new();
            for i in 0..8u32 {
                batch.push(ShardWriteRequest::Put {
                    id: format!("k_{i}"),
                    source: format!(r#"{{"round":{round},"i":{i}}}"#).into_bytes(),
                    op_type: WriteOpType::Index,
                    if_seq_no: None,
                    if_primary_term: None,
                });
            }
            if round % 2 == 1 {
                batch.push(ShardWriteRequest::Delete {
                    id: "k_0".into(),
                    if_seq_no: None,
                    if_primary_term: None,
                });
            }
            s_writer.apply_batch(batch).unwrap();
        }
    });

    let s_maint = shard.clone();
    let maint = std::thread::spawn(move || {
        for r in 0..15u32 {
            let _ = s_maint.refresh();
            if r % 3 == 2 {
                let _ = s_maint.force_merge(1);
            }
        }
    });

    writer.join().unwrap();
    maint.join().unwrap();
    shard.refresh().unwrap();
    shard.force_merge(1).unwrap();

    // Final state after 25 rounds (last round = 24, even): k_0..k_7 all exist with round == 24.
    for i in 0..8u32 {
        let doc = shard
            .get_doc(&format!("k_{i}"))
            .unwrap()
            .expect("doc must exist after concurrent refresh/merge");
        let v: Value = serde_json::from_slice(&doc.source).unwrap();
        assert_eq!(v["round"], 24);
    }
}

#[test]
fn test_shard_concurrent_dynamic_mapping_int_float_coercion_and_invalid_type_rejection() {
    let dir0 = tempdir().unwrap();
    let dir1 = tempdir().unwrap();
    let shared_mapping = Arc::new(RwLock::new(IndexMapping::default()));
    let shard0 = Arc::new(open_test_shard(dir0.path(), shared_mapping.clone(), 500));
    let shard1 = Arc::new(open_test_shard(dir1.path(), shared_mapping.clone(), 500));

    // Simulate two shards racing on an empty dynamic mapping with int vs float values for `price`
    let s0 = shard0.clone();
    let s1 = shard1.clone();
    let t0 = std::thread::spawn(move || {
        for i in 0..20 {
            let (out, _) = s0
                .apply_batch(vec![ShardWriteRequest::Put {
                    id: format!("int_{i}"),
                    source: format!(r#"{{"price":{},"extra_int":"ok"}}"#, 100 + i).into_bytes(),
                    op_type: WriteOpType::Index,
                    if_seq_no: None,
                    if_primary_term: None,
                }])
                .unwrap();
            assert!(out[0].is_ok(), "int doc {i} failed: {:?}", out[0]);
        }
    });
    let t1 = std::thread::spawn(move || {
        for i in 0..20 {
            let (out, _) = s1
                .apply_batch(vec![ShardWriteRequest::Put {
                    id: format!("flt_{i}"),
                    source: format!(r#"{{"price":{:.1},"extra_flt":"ok"}}"#, 200.5 + i as f64)
                        .into_bytes(),
                    op_type: WriteOpType::Index,
                    if_seq_no: None,
                    if_primary_term: None,
                }])
                .unwrap();
            assert!(out[0].is_ok(), "float doc {i} failed: {:?}", out[0]);
        }
    });
    t0.join().unwrap();
    t1.join().unwrap();

    // Non-numeric string into already-established numeric `price` must still fail with MapperParsing
    let (bad_out, _) = shard0
        .apply_batch(vec![ShardWriteRequest::Put {
            id: "bad_price".into(),
            source: br#"{"price":"not_a_number"}"#.to_vec(),
            op_type: WriteOpType::Index,
            if_seq_no: None,
            if_primary_term: None,
        }])
        .unwrap();
    assert!(matches!(bad_out[0], Err(RsError::MapperParsing(_))));
}

#[test]
fn test_shard_update_detect_noop_parallel_batch_and_tombstone_tiered_merge() {
    let dir = tempdir().unwrap();
    let mapping = Arc::new(RwLock::new(IndexMapping::default()));
    let shard = open_test_shard(dir.path(), mapping, 5000);

    // Parallel Put batch (>= 4 unique puts exercises rayon parallel extraction fast path).
    let puts: Vec<ShardWriteRequest> = (0..12)
        .map(|i| ShardWriteRequest::Put {
            id: format!("p_{i}"),
            source: format!(r#"{{"title":"doc {i}","val":{i},"nested":{{"a":1}}}}"#).into_bytes(),
            op_type: WriteOpType::Index,
            if_seq_no: None,
            if_primary_term: None,
        })
        .collect();
    let (res, _) = shard.apply_batch(puts).unwrap();
    assert!(res.iter().all(|r| r.is_ok()));
    shard.refresh().unwrap();

    // Update with identical partial doc -> ES 8.x detect_noop returns result == "noop" without version bump!
    let before = shard.get_doc("p_0").unwrap().unwrap();
    let (upd_noop, _) = shard
        .apply_batch(vec![ShardWriteRequest::Update {
            id: "p_0".into(),
            doc_patch: serde_json::json!({"val": 0}),
            doc_as_upsert: false,
            if_seq_no: None,
            if_primary_term: None,
        }])
        .unwrap();
    let noop_res = upd_noop[0].as_ref().unwrap();
    assert_eq!(noop_res.result, "noop");
    assert_eq!(noop_res.version, before.meta.version);

    // Update with actual change -> result == "updated" and version increments.
    let (upd_chg, _) = shard
        .apply_batch(vec![ShardWriteRequest::Update {
            id: "p_0".into(),
            doc_patch: serde_json::json!({"val": 999}),
            doc_as_upsert: false,
            if_seq_no: None,
            if_primary_term: None,
        }])
        .unwrap();
    let chg_res = upd_chg[0].as_ref().unwrap();
    assert_eq!(chg_res.result, "updated");
    assert_eq!(chg_res.version, before.meta.version + 1);

    // High-tombstone segment triggers tiered delete-reclaim merge even with < 8 segments.
    for i in 1..10 {
        shard
            .apply_batch(vec![ShardWriteRequest::Delete {
                id: format!("p_{i}"),
                if_seq_no: None,
                if_primary_term: None,
            }])
            .unwrap();
    }
    shard.refresh().unwrap();
    shard.maybe_background_merge().unwrap();
    let stats = shard.stats();
    assert_eq!(stats.live_docs, 3); // p_0, p_10, p_11
    assert_eq!(stats.deleted_docs, 0);

    // Concurrent multi-worker bulk hitting auto-flush + background refresh & merge must never deadlock!
    let dir2 = tempdir().unwrap();
    let mut cfg = rs_common::NodeConfig::default();
    cfg.data_dir = dir2.path().to_path_buf();
    cfg.memtable_flush_docs = 64; // force frequent auto-flushes under parallel load
    let eng = Arc::new(crate::StorageEngine::open(cfg).unwrap());
    let mut iset = crate::IndexSettings::default();
    iset.number_of_shards = 4;
    eng.create_index("dl_test", Some(iset), None, None).unwrap();

    let mut handles = Vec::new();
    for w in 0..6u32 {
        let e = eng.clone();
        handles.push(std::thread::spawn(move || {
            for b in 0..8u32 {
                let acts: Vec<crate::BulkAction> = (0..40u32)
                    .map(|i| {
                        let id = format!("w{w}_b{b}_i{i}");
                        crate::BulkAction {
                            index: "dl_test".into(),
                            id: id.clone(),
                            routing: None,
                            request: ShardWriteRequest::Put {
                                id,
                                source: format!(r#"{{"body":"distributed engine test {w} {b} {i}","n":{i}}}"#).into_bytes(),
                                op_type: WriteOpType::Index,
                                if_seq_no: None,
                                if_primary_term: None,
                            },
                        }
                    })
                    .collect();
                e.bulk(acts, false).unwrap();
            }
        }));
    }
    let e_bg = eng.clone();
    let bg = std::thread::spawn(move || {
        for _ in 0..10 {
            e_bg.background_refresh_all();
            e_bg.background_merge_all();
        }
    });
    for h in handles {
        h.join().unwrap();
    }
    bg.join().unwrap();
    eng.refresh_indices(Some("dl_test")).unwrap();
    let st = eng.get_index("dl_test").unwrap().stats();
    assert_eq!(st.live_docs, 6 * 8 * 40);

    // Verify dirty-only `persist_deletes()` skips redundant disk writes when unchanged,
    // and concurrent `get_doc()` during updates never returns spurious `None` (404).
    let dir3 = tempdir().unwrap();
    let sh = Arc::new(
        Shard::open(
            "race_idx".into(),
            0,
            dir3.path().to_path_buf(),
            Arc::new(RwLock::new(IndexMapping::default())),
            WalSyncMode::None,
            1000,
            16 * 1024 * 1024,
        )
        .unwrap(),
    );
    sh.apply_batch(vec![ShardWriteRequest::Put {
        id: "hot_1".into(),
        source: br#"{"v":1}"#.to_vec(),
        op_type: WriteOpType::Index,
        if_seq_no: None,
        if_primary_term: None,
    }])
    .unwrap();
    sh.refresh().unwrap();

    // Mark a tombstone, persist once, delete the `.del` file manually, then call persist_deletes()
    // again without any new delete -> dirty-version guard must skip rewriting the unchanged `.del`!
    let seg0 = sh.segments_snapshot()[0].clone();
    assert!(seg0.mark_deleted(0));
    seg0.persist_deletes().unwrap();
    assert!(seg0.deletes_path.exists());
    std::fs::remove_file(&seg0.deletes_path).unwrap();
    seg0.persist_deletes().unwrap();
    assert!(
        !seg0.deletes_path.exists(),
        "persist_deletes must be a no-op when deletes_version == persisted_deletes_version"
    );

    // Re-insert `hot_1` and hammer concurrent get_doc + update across threads: zero spurious None!
    sh.apply_batch(vec![ShardWriteRequest::Put {
        id: "hot_1".into(),
        source: br#"{"v":2}"#.to_vec(),
        op_type: WriteOpType::Index,
        if_seq_no: None,
        if_primary_term: None,
    }])
    .unwrap();
    sh.refresh().unwrap();
    let sh_r = sh.clone();
    let sh_w = sh.clone();
    let reader_h = std::thread::spawn(move || {
        for _ in 0..200 {
            let doc = sh_r.get_doc("hot_1").unwrap();
            assert!(doc.is_some(), "live updated doc must never return spurious None");
        }
    });
    let writer_h = std::thread::spawn(move || {
        for v in 3..53u32 {
            sh_w.apply_batch(vec![ShardWriteRequest::Update {
                id: "hot_1".into(),
                doc_patch: json!({ "v": v }),
                doc_as_upsert: false,
                if_seq_no: None,
                if_primary_term: None,
            }])
            .unwrap();
            if v % 10 == 0 {
                sh_w.refresh().unwrap();
            }
        }
    });
    reader_h.join().unwrap();
    writer_h.join().unwrap();
}
