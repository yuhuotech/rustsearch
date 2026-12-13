use super::*;
use byteorder::{LittleEndian, WriteBytesExt};
use rs_common::WalSyncMode;
use rs_schema::{FieldMapping, FieldType};
use std::collections::HashMap;
use tempfile::tempdir;

struct EngineColdFetcher {
    blobs: parking_lot::Mutex<HashMap<String, Vec<u8>>>,
}

impl EngineColdFetcher {
    fn new() -> Self {
        Self {
            blobs: parking_lot::Mutex::new(HashMap::new()),
        }
    }

    fn insert(&self, k: &str, v: Vec<u8>) {
        self.blobs.lock().insert(k.to_string(), v);
    }
}

impl ColdSegmentFetcher for EngineColdFetcher {
    fn fetch_segment(&self, remote_key: &str) -> Result<Vec<u8>> {
        self.blobs
            .lock()
            .get(remote_key)
            .cloned()
            .ok_or_else(|| RsError::Internal(format!("missing cold key {remote_key}")))
    }
}

fn open_engine(dir: &std::path::Path) -> StorageEngine {
    let cfg = NodeConfig {
        data_dir: dir.to_path_buf(),
        wal_sync_mode: WalSyncMode::Always,
        ..Default::default()
    };
    StorageEngine::open(cfg).unwrap()
}

#[test]
fn test_engine_templates_components_metadata_and_catalog_restart_recovery() {
    let dir = tempdir().unwrap();

    let comp_name = "base_comp";
    let tpl_name = "logs_tpl";
    let pipe_name = "p_norm";
    let script_name = "inc_cnt";

    {
        let engine = open_engine(dir.path());

        // 1. Component template CRUD.
        let mut comp_mapping = IndexMapping::default();
        comp_mapping
            .properties
            .insert("host".into(), FieldMapping::simple(FieldType::Keyword));
        let mut comp_settings = IndexSettings::default();
        comp_settings.number_of_shards = 2;
        engine
            .put_component_template(ComponentTemplate {
                name: comp_name.into(),
                settings: Some(comp_settings),
                mappings: Some(comp_mapping),
            })
            .unwrap();
        assert!(engine.get_component_template(comp_name).is_some());
        assert_eq!(engine.list_component_templates().len(), 1);

        // 2. Index template composing component template + template-level settings/mappings.
        let mut tpl_mapping = IndexMapping::default();
        tpl_mapping
            .properties
            .insert("msg".into(), FieldMapping::simple(FieldType::Text));
        let mut tpl_settings = IndexSettings::default();
        tpl_settings.number_of_shards = 2;
        tpl_settings.number_of_replicas = 1;
        engine
            .put_index_template(IndexTemplate {
                name: tpl_name.into(),
                index_patterns: vec!["app-*".into()],
                priority: 100,
                composed_of: vec![comp_name.into()],
                data_stream: false,
                settings: Some(tpl_settings),
                mappings: Some(tpl_mapping),
            })
            .unwrap();
        assert!(engine.get_index_template(tpl_name).is_some());
        assert_eq!(engine.list_index_templates().len(), 1);

        // 3. Create index matching template -> inherits composed mappings & settings.
        let h = engine.create_index("app-2026", None, None, None).unwrap();
        assert_eq!(h.shards.len(), 2);
        assert!(h.mapping.read().resolve_field("host").is_some());
        assert!(h.mapping.read().resolve_field("msg").is_some());

        // Duplicate create_index returns ResourceAlreadyExists.
        assert!(matches!(
            engine.create_index("app-2026", None, None, None),
            Err(RsError::ResourceAlreadyExists(_))
        ));

        // number_of_shards == 0 normalizes to 1.
        let zero_shards = IndexSettings {
            number_of_shards: 0,
            ..Default::default()
        };
        let h_zero = engine
            .create_index("zero_norm", Some(zero_shards), None, None)
            .unwrap();
        assert_eq!(h_zero.shards.len(), 1);

        // 4. update_mapping: adds new field & persists; second identical call is no-op.
        let mut patch = IndexMapping::default();
        patch
            .properties
            .insert("latency".into(), FieldMapping::simple(FieldType::Long));
        engine.update_mapping("app-2026", patch.clone()).unwrap();
        engine.update_mapping("app-2026", patch).unwrap();
        assert!(h.mapping.read().resolve_field("latency").is_some());

        // 5. Put pipeline, stored script, and data stream so catalog restart reloads all sections.
        let pipe: IngestPipeline = serde_json::from_value(json!({
            "processors": [{ "set": { "field": "env", "value": "prod" } }]
        }))
        .unwrap();
        engine.put_pipeline(pipe_name.into(), pipe).unwrap();
        engine
            .put_script(
                script_name.into(),
                ScriptSpec {
                    source: "ctx._source.cnt += 1".into(),
                    id: None,
                    lang: Some("painless".into()),
                    params: serde_json::Map::new(),
                },
            )
            .unwrap();
        engine.create_data_stream("ds_persist").unwrap();

        // 6. index_metadata_json & field_caps (including non-matching field filter) & segment_details.
        let meta_json = engine.index_metadata_json(&h);
        assert_eq!(meta_json["settings"]["index"]["provided_name"], "app-2026");
        assert_eq!(meta_json["settings"]["index"]["number_of_shards"], "2");
        assert_eq!(meta_json["settings"]["index"]["version"]["created"], "8150099");

        let caps = engine
            .field_caps(Some("app-2026"), &["host".into(), "no_such_*".into()])
            .unwrap();
        assert!(caps["fields"].get("host").is_some());
        assert!(caps["fields"].get("msg").is_none());

        let seg_details = engine.segment_details(Some("app-2026")).unwrap();
        assert!(seg_details["indices"].get("app-2026").is_some());
    }

    // Reopen engine from persisted catalog -> all artifacts must be restored!
    {
        let engine = open_engine(dir.path());
        assert!(engine.index_exists("app-2026"));
        assert!(engine.get_component_template(comp_name).is_some());
        assert!(engine.get_index_template(tpl_name).is_some());
        assert!(engine.get_pipeline(pipe_name).is_some());
        assert!(engine.get_script(script_name).is_some());
        assert_eq!(engine.get_data_streams(Some("ds_*")).len(), 1);
        assert!(!engine.all_index_stats().is_empty());

        // Delete component template, index template, pipeline, script (existing -> true, again -> false).
        assert!(engine.delete_component_template(comp_name).unwrap());
        assert!(!engine.delete_component_template(comp_name).unwrap());
        assert!(engine.delete_index_template(tpl_name).unwrap());
        assert!(!engine.delete_index_template(tpl_name).unwrap());
        assert_eq!(engine.list_pipelines().len(), 1);
        assert!(engine.delete_pipeline(pipe_name).unwrap());
        assert!(!engine.delete_pipeline(pipe_name).unwrap());
        assert!(engine.delete_script(script_name).unwrap());
        assert!(!engine.delete_script(script_name).unwrap());
    }

    // Reopen with empty cluster_uuid in catalog file -> generates non-empty cluster_uuid.
    let catalog_path = dir.path().join("indices_meta.json");
    let mut catalog_json: Value =
        serde_json::from_slice(&std::fs::read(&catalog_path).unwrap()).unwrap();
    catalog_json["cluster_uuid"] = json!("");
    std::fs::write(
        &catalog_path,
        serde_json::to_vec_pretty(&catalog_json).unwrap(),
    )
    .unwrap();
    let engine_reuuid = open_engine(dir.path());
    assert!(!engine_reuuid.cluster_uuid.is_empty());
}

#[test]
fn test_engine_data_stream_autocreate_aliases_delete_and_wildcards() {
    let dir = tempdir().unwrap();
    let engine = open_engine(dir.path());

    // 1. Auto-create data stream on first write when template has `data_stream: true`.
    engine
        .put_index_template(IndexTemplate {
            name: "metrics_ds_tpl".into(),
            index_patterns: vec!["metrics-*".into()],
            priority: 50,
            composed_of: vec![],
            data_stream: true,
            settings: None,
            mappings: None,
        })
        .unwrap();

    let (resolved_name, _, out) = engine
        .index_doc(
            "metrics-cpu",
            "m1".into(),
            br#"{"@timestamp":"2026-01-01T00:00:00Z","val":1}"#.to_vec(),
            None,
            WriteOpType::Index,
            None,
            None,
            true,
        )
        .unwrap();
    assert!(resolved_name.starts_with(".ds-metrics-cpu-"));
    assert_eq!(out.result, "created");

    // Second write and direct lookup route through existing data stream backing index.
    let (resolved_name2, _, out2) = engine
        .index_doc(
            "metrics-cpu",
            "m2".into(),
            br#"{"@timestamp":"2026-01-01T00:01:00Z","val":2}"#.to_vec(),
            None,
            WriteOpType::Index,
            None,
            None,
            true,
        )
        .unwrap();
    assert_eq!(resolved_name2, resolved_name);
    assert_eq!(out2.result, "created");
    assert_eq!(engine.get_index("metrics-cpu").unwrap().name, resolved_name);
    assert_eq!(
        engine.data_stream_for_backing_index(&resolved_name).as_deref(),
        Some("metrics-cpu")
    );
    assert!(engine.get_doc("metrics-cpu", "m2", None).unwrap().1.is_some());

    // Creating duplicate data stream returns ResourceAlreadyExists.
    assert!(matches!(
        engine.create_data_stream("metrics-cpu"),
        Err(RsError::ResourceAlreadyExists(_))
    ));

    // Wildcard index resolution finds data stream backing indices, empty comma parts, and inline `_all`.
    let ds_matched = engine.resolve_indices("metrics-*").unwrap();
    assert_eq!(ds_matched.len(), 1);
    assert_eq!(ds_matched[0].name, resolved_name);
    let comma_all = engine
        .resolve_indices_including_closed(", _all ,")
        .unwrap();
    assert!(!comma_all.is_empty());

    // Deleting a backing index updates data stream's backing list; deleting data stream removes remaining ones.
    let (_old, second_backing) = engine.rollover_data_stream("metrics-cpu").unwrap();
    engine.delete_index(&resolved_name).unwrap();
    let ds_after_backing_del = engine.get_data_streams(Some("metrics-cpu"));
    assert_eq!(ds_after_backing_del[0].indices, vec![second_backing.clone()]);
    assert!(engine.delete_data_stream("metrics-cpu").unwrap());
    assert!(!engine.delete_data_stream("metrics-cpu").unwrap());
    assert!(!engine.index_exists(&second_backing));

    // Wildcard delete matching nothing returns IndexNotFound.
    assert!(matches!(
        engine.delete_index("does_not_exist_*"),
        Err(RsError::IndexNotFound(_))
    ));

    // 2. Alias routing: single-index alias allows write; multi-index alias rejects write; remove & parse errors.
    engine.create_index("idx_a", None, None, None).unwrap();
    engine.create_index("idx_b", None, None, None).unwrap();
    engine
        .update_aliases(&[json!({"add": {"index": "idx_a", "alias": "write_al"}})])
        .unwrap();
    let h_single = engine.get_or_create_index("write_al").unwrap();
    assert_eq!(h_single.name, "idx_a");

    // Add second index to same alias -> get_or_create_index rejects ambiguous alias.
    engine
        .update_aliases(&[json!({"add": {"index": "idx_b", "alias": "write_al"}})])
        .unwrap();
    assert!(matches!(
        engine.get_or_create_index("write_al"),
        Err(RsError::IllegalArgument(m)) if m.contains("more than one index")
    ));

    // Remove alias from idx_b + missing-field parsing errors.
    engine
        .update_aliases(&[json!({"remove": {"index": "idx_b", "alias": "write_al"}})])
        .unwrap();
    assert_eq!(engine.get_or_create_index("write_al").unwrap().name, "idx_a");

    assert!(matches!(
        engine.update_aliases(&[json!({"remove": {"index": "idx_a"}})]),
        Err(RsError::ParsingException(_))
    ));
    assert!(matches!(
        engine.update_aliases(&[json!({"remove": {"alias": "write_al"}})]),
        Err(RsError::ParsingException(_))
    ));

    // 3. wildcard_match trailing `*` edge cases.
    assert!(wildcard_match("abc*", "abc"));
    assert!(wildcard_match("abc**", "abc"));
    assert!(wildcard_match("a?c*", "abcxyz"));
    assert!(!wildcard_match("a?d", "abc"));
}

#[test]
fn test_engine_settings_pipelines_scripts_crud_bulk_merge_and_maintenance() {
    let dir = tempdir().unwrap();
    let engine = open_engine(dir.path());

    engine.create_index("orders", None, None, None).unwrap();

    // 1. update_index_settings across all supported fields (replicas, refresh_interval -1 & duration,
    //    default_pipeline, final_pipeline, lifecycle.name, analysis).
    let updated = engine
        .update_index_settings(
            "orders",
            &json!({
                "settings": {
                    "index": {
                        "number_of_replicas": "2",
                        "refresh_interval": "-1",
                        "default_pipeline": "p_def",
                        "final_pipeline": "p_fin",
                        "lifecycle": { "name": "hot_warm_policy" },
                        "analysis": {
                            "analyzer": {
                                "my_custom": { "type": "standard" }
                            }
                        }
                    }
                }
            }),
        )
        .unwrap();
    assert_eq!(updated, vec!["orders".to_string()]);
    {
        let h = engine.get_index("orders").unwrap();
        let s = h.settings.read();
        assert_eq!(s.number_of_replicas, 2);
        assert_eq!(s.refresh_interval_ms, 0);
        assert_eq!(s.default_pipeline.as_deref(), Some("p_def"));
        assert_eq!(s.final_pipeline.as_deref(), Some("p_fin"));
        assert_eq!(s.ilm_policy.as_deref(), Some("hot_warm_policy"));
        assert!(s.analysis.analyzer.contains_key("my_custom"));
    }
    engine
        .update_index_settings("orders", &json!({"refresh_interval": "5s"}))
        .unwrap();
    assert_eq!(
        engine
            .get_index("orders")
            .unwrap()
            .settings
            .read()
            .refresh_interval_ms,
        5000
    );

    // 2. apply_ingest_pipeline: missing pipeline error, default + final chain, and drop processor -> Ok(None).
    assert!(matches!(
        engine.apply_ingest_pipeline("orders", None, br#"{"x":1}"#.to_vec()),
        Err(RsError::IllegalArgument(m)) if m.contains("does not exist")
    ));
    engine
        .put_pipeline(
            "p_def".into(),
            serde_json::from_value(json!({
                "processors": [{ "set": { "field": "step1", "value": true } }]
            }))
            .unwrap(),
        )
        .unwrap();
    engine
        .put_pipeline(
            "p_fin".into(),
            serde_json::from_value(json!({
                "processors": [{ "set": { "field": "step2", "value": true } }]
            }))
            .unwrap(),
        )
        .unwrap();
    let chained = engine
        .apply_ingest_pipeline("orders", None, br#"{"x":1}"#.to_vec())
        .unwrap()
        .unwrap();
    let cv: Value = serde_json::from_slice(&chained).unwrap();
    assert_eq!(cv["step1"], true);
    assert_eq!(cv["step2"], true);

    engine
        .put_pipeline(
            "p_drop".into(),
            serde_json::from_value(json!({
                "processors": [{ "drop": {} }]
            }))
            .unwrap(),
        )
        .unwrap();
    let dropped = engine
        .apply_ingest_pipeline("orders", Some("p_drop"), br#"{"x":1}"#.to_vec())
        .unwrap();
    assert!(dropped.is_none());

    // 3. Stored script resolution + script_update_doc (with upsert auto-creating index + refresh + dynamic mapping).
    assert!(matches!(
        engine.resolve_script(ScriptSpec {
            source: String::new(),
            id: Some("missing_script".into()),
            lang: None,
            params: serde_json::Map::new(),
        }),
        Err(RsError::IllegalArgument(m)) if m.contains("not found")
    ));
    engine
        .put_script(
            "bump".into(),
            ScriptSpec {
                source: "ctx._source.qty += 1".into(),
                id: None,
                lang: Some("painless".into()),
                params: serde_json::Map::new(),
            },
        )
        .unwrap();
    let (_, _, su_out) = engine
        .script_update_doc(
            "auto_script_idx",
            "s1".into(),
            ScriptSpec {
                source: String::new(),
                id: Some("bump".into()),
                lang: None,
                params: serde_json::Map::new(),
            },
            Some(json!({"qty": 10})),
            None,
            None,
            None,
            true,
        )
        .unwrap();
    assert_eq!(su_out.result, "created");

    // 4. update_doc (upsert auto-create + existing update + refresh) and delete_doc (refresh).
    let (_, _, up1) = engine
        .update_doc(
            "auto_upd_idx",
            "u1".into(),
            json!({"price": 99}),
            true,
            None,
            None,
            None,
            true,
        )
        .unwrap();
    assert_eq!(up1.result, "created");
    let (_, _, up2) = engine
        .update_doc(
            "auto_upd_idx",
            "u1".into(),
            json!({"price": 120, "currency": "USD"}),
            false,
            None,
            None,
            None,
            true,
        )
        .unwrap();
    assert_eq!(up2.result, "updated");
    let (_, _, del_out) = engine
        .delete_doc("auto_upd_idx", "u1".into(), None, None, None, true)
        .unwrap();
    assert_eq!(del_out.result, "deleted");

    // 5. Bulk: empty bulk, Update (upsert true/false), ScriptUpdate (upsert Some/None), closed index rejection.
    assert!(engine.bulk(vec![], false).unwrap().is_empty());
    engine.create_index("closed_bulk", None, None, None).unwrap();
    engine.close_index("closed_bulk").unwrap();

    // Closed index rejects get_doc, update_doc, delete_doc, and index_doc.
    assert!(engine.get_doc("closed_bulk", "x", None).is_err());
    assert!(engine
        .update_doc("closed_bulk", "x".into(), json!({"a": 1}), false, None, None, None, false)
        .is_err());
    assert!(engine
        .delete_doc("closed_bulk", "x".into(), None, None, None, false)
        .is_err());
    assert!(engine
        .index_doc(
            "closed_bulk",
            "x".into(),
            b"{}".to_vec(),
            None,
            WriteOpType::Index,
            None,
            None,
            false
        )
        .is_err());

    let bulk_res = engine
        .bulk(
            vec![
                BulkAction {
                    index: "orders".into(),
                    id: "b1".into(),
                    routing: None,
                    request: ShardWriteRequest::Update {
                        id: "b1".into(),
                        doc_patch: json!({"amount": 5}),
                        doc_as_upsert: true,
                        if_seq_no: None,
                        if_primary_term: None,
                    },
                },
                BulkAction {
                    index: "orders".into(),
                    id: "b2".into(),
                    routing: None,
                    request: ShardWriteRequest::ScriptUpdate {
                        id: "b2".into(),
                        script: ScriptSpec::from_es_json(&json!("ctx._source.amount += 1"))
                            .unwrap(),
                        upsert: Some(json!({"amount": 1})),
                        if_seq_no: None,
                        if_primary_term: None,
                    },
                },
                BulkAction {
                    index: "orders".into(),
                    id: "b1".into(),
                    routing: None,
                    request: ShardWriteRequest::Update {
                        id: "b1".into(),
                        doc_patch: json!({"amount": 6}),
                        doc_as_upsert: false,
                        if_seq_no: None,
                        if_primary_term: None,
                    },
                },
                BulkAction {
                    index: "closed_bulk".into(),
                    id: "x".into(),
                    routing: None,
                    request: ShardWriteRequest::Delete {
                        id: "x".into(),
                        if_seq_no: None,
                        if_primary_term: None,
                    },
                },
            ],
            true,
        )
        .unwrap();
    assert_eq!(bulk_res[0].outcome.as_ref().unwrap().result, "created");
    assert_eq!(bulk_res[1].outcome.as_ref().unwrap().result, "created");
    assert_eq!(bulk_res[2].outcome.as_ref().unwrap().result, "updated");
    assert!(bulk_res[3].outcome.is_err());

    // 6. force_merge_indices & background_maintenance (skips closed index, refreshes open indices).
    engine
        .index_doc(
            "orders",
            "b3".into(),
            br#"{"amount":3}"#.to_vec(),
            None,
            WriteOpType::Index,
            None,
            None,
            true,
        )
        .unwrap();
    let merged = engine.force_merge_indices(Some("orders"), 1).unwrap();
    assert!(merged >= 2);

    // Leave an unflushed doc in orders and call background_maintenance().
    engine
        .index_doc(
            "orders",
            "b4".into(),
            br#"{"amount":4}"#.to_vec(),
            None,
            WriteOpType::Index,
            None,
            None,
            false,
        )
        .unwrap();
    engine.background_maintenance();
    let orders_h = engine.get_index("orders").unwrap();
    assert_eq!(orders_h.stats().shards[0].memtable_docs, 0);
}

#[test]
fn test_engine_cold_fetcher_clear_cache_and_clone_reshard_with_error_rollback() {
    let dir = tempdir().unwrap();
    let engine = open_engine(dir.path());

    // 1. Create source index, write docs, refresh, then register cold fetcher (propagates to existing shards).
    engine.create_index("src_idx", None, None, None).unwrap();
    engine
        .index_doc(
            "src_idx",
            "d1".into(),
            br#"{"k":"v1"}"#.to_vec(),
            None,
            WriteOpType::Index,
            None,
            None,
            true,
        )
        .unwrap();
    engine
        .index_doc(
            "src_idx",
            "d2".into(),
            br#"{"k":"v2"}"#.to_vec(),
            None,
            WriteOpType::Index,
            None,
            None,
            true,
        )
        .unwrap();

    let fetcher = Arc::new(EngineColdFetcher::new());
    engine.set_cold_fetcher(fetcher.clone());

    // Offload first segment to cold, hydrate via get_doc, then clear_cache evicts it.
    let src_h = engine.get_index("src_idx").unwrap();
    let seg0 = src_h.shards[0].hot_segments_snapshot()[0].clone();
    let seg0_bytes = std::fs::read(&seg0.path).unwrap();
    fetcher.insert("cold/src_seg0", seg0_bytes);
    src_h.shards[0]
        .offload_segment_to_cold(seg0.segment_id, "cold/src_seg0".into())
        .unwrap();

    let (_, fetched_doc) = engine.get_doc("src_idx", "d1", None).unwrap();
    assert!(fetched_doc.is_some());
    let evicted = engine.clear_cache(Some("src_idx")).unwrap();
    assert_eq!(evicted, 1);

    // 2. clone_or_reshard_index with new_shards = Some(2) splits index and copies all live docs.
    let copied = engine
        .clone_or_reshard_index("src_idx", "dst_split", Some(2))
        .unwrap();
    assert_eq!(copied, 2);
    let dst_h = engine.get_index("dst_split").unwrap();
    assert_eq!(dst_h.shards.len(), 2);
    assert!(engine.get_doc("dst_split", "d1", None).unwrap().1.is_some());
    assert!(engine.get_doc("dst_split", "d2", None).unwrap().1.is_some());

    // 3. clone_or_reshard_index cleans up target index when export fails mid-copy.
    // Craft a cold segment whose header/checksum are valid, but whose store block fails zstd decode on export.
    engine.create_index("bad_src", None, None, None).unwrap();
    engine
        .index_doc(
            "bad_src",
            "x1".into(),
            br#"{"k":"bad"}"#.to_vec(),
            None,
            WriteOpType::Index,
            None,
            None,
            true,
        )
        .unwrap();
    let bad_h = engine.get_index("bad_src").unwrap();
    let bad_seg = bad_h.shards[0].hot_segments_snapshot()[0].clone();

    // Build a valid-header segment with 1 doc whose store block contains invalid zstd payload.
    let zm = serde_json::to_vec(&crate::segment::SegmentZoneMap::default()).unwrap();
    let mut empty_dir = Vec::new();
    empty_dir.write_u32::<LittleEndian>(2).unwrap();
    empty_dir.extend_from_slice(b"[]");
    let mut store = Vec::new();
    store.write_u32::<LittleEndian>(1).unwrap(); // doc_count
    store.write_u64::<LittleEndian>(1).unwrap(); // seq_no
    store.write_u64::<LittleEndian>(1).unwrap(); // term
    store.write_u64::<LittleEndian>(1).unwrap(); // version
    store.write_u32::<LittleEndian>(0).unwrap();
    store.write_u32::<LittleEndian>(2).unwrap();
    store.extend_from_slice(b"x1");
    store.write_u32::<LittleEndian>(1).unwrap(); // 1 block
    store.write_u64::<LittleEndian>(0).unwrap();
    store.write_u64::<LittleEndian>(4).unwrap();
    store.extend_from_slice(b"NOZD"); // invalid zstd frame -> doc_source_bytes returns CorruptData

    let mut body = Vec::new();
    let zonemap_off = (128 + body.len()) as u64;
    body.extend_from_slice(&zm);
    let inverted_off = (128 + body.len()) as u64;
    body.extend_from_slice(&empty_dir);
    let columnar_off = (128 + body.len()) as u64;
    body.extend_from_slice(&empty_dir);
    let store_off = (128 + body.len()) as u64;
    body.extend_from_slice(&store);

    let header = crate::segment::SegmentHeader {
        segment_id: bad_seg.segment_id,
        doc_count: 1,
        store_block_docs: crate::segment::STORE_BLOCK_DOCS as u32,
        zonemap_off,
        zonemap_len: zm.len() as u64,
        inverted_off,
        inverted_len: empty_dir.len() as u64,
        columnar_off,
        columnar_len: empty_dir.len() as u64,
        store_off,
        store_len: store.len() as u64,
        vector_off: 0,
        vector_len: 0,
        checksum: xxhash_rust::xxh3::xxh3_64(&body),
    };
    let mut corrupt_cold = Vec::with_capacity(128 + body.len());
    corrupt_cold.extend_from_slice(&header.to_bytes());
    corrupt_cold.extend_from_slice(&body);
    fetcher.insert("cold/bad_store", corrupt_cold);
    bad_h.shards[0]
        .offload_segment_to_cold(bad_seg.segment_id, "cold/bad_store".into())
        .unwrap();

    assert!(engine
        .clone_or_reshard_index("bad_src", "dst_should_rollback", None)
        .is_err());
    assert!(
        !engine.index_exists("dst_should_rollback"),
        "failed clone_or_reshard_index must delete partial target index"
    );

    // 4. Bulk shard-level error propagation (when shard.apply_batch itself returns Err).
    let err_bulk = engine
        .bulk(
            vec![BulkAction {
                index: "bad_src".into(),
                id: "x1".into(),
                routing: None,
                request: ShardWriteRequest::Update {
                    id: "x1".into(),
                    doc_patch: json!({"k": "v"}),
                    doc_as_upsert: false,
                    if_seq_no: None,
                    if_primary_term: None,
                },
            }],
            false,
        )
        .unwrap();
    assert_eq!(err_bulk.len(), 1);
    assert!(matches!(err_bulk[0].outcome, Err(RsError::Internal(_))));
}
