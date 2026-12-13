use super::*;
use rs_common::NodeConfig;
use rs_schema::IndexMapping;
use rs_storage::IndexSettings;
use tempfile::tempdir;

fn make_fs_spec(name: &str, location: String) -> SnapshotRepoSpec {
    SnapshotRepoSpec {
        name: name.into(),
        repo_type: "fs".into(),
        location,
        endpoint: None,
        region: None,
        access_key: None,
        secret_key: None,
    }
}

#[tokio::test]
async fn test_snapshot_repo_debug_redaction_reload_corrupt_and_delete() {
    let dir = tempdir().unwrap();
    let repo_dir_1 = dir.path().join("repo1");
    let repo_dir_2 = dir.path().join("repo2");
    let mgr = SnapshotManager::open(dir.path()).unwrap();

    // 1. Debug output must redact access_key & secret_key
    let s3_spec = SnapshotRepoSpec {
        name: "s3_prefixed".into(),
        repo_type: "s3".into(),
        location: "s3://bucket-a/prefix".into(),
        endpoint: Some("https://s3.us-west-2.amazonaws.com".into()),
        region: Some("us-west-2".into()),
        access_key: Some("AKIA_SENSITIVE".into()),
        secret_key: Some("SECRET_SENSITIVE".into()),
    };
    let dbg_str = format!("{s3_spec:?}");
    assert!(!dbg_str.contains("AKIA_SENSITIVE"));
    assert!(!dbg_str.contains("SECRET_SENSITIVE"));
    assert!(dbg_str.contains("<redacted>"));
    mgr.put_repository(s3_spec).unwrap();

    // 2. Register two FS repos (one with fs:// prefix, one plain path)
    mgr.put_repository(make_fs_spec(
        "repo1",
        format!("fs://{}", repo_dir_1.display()),
    ))
    .unwrap();
    mgr.put_repository(make_fs_spec(
        "repo2",
        repo_dir_2.to_string_lossy().to_string(),
    ))
    .unwrap();

    // Invalid repository names rejected
    assert!(
        mgr.put_repository(make_fs_spec("", repo_dir_1.to_string_lossy().to_string()))
            .is_err()
    );
    assert!(
        mgr.put_repository(make_fs_spec("..", repo_dir_1.to_string_lossy().to_string()))
            .is_err()
    );
    assert!(
        mgr.put_repository(make_fs_spec(
            "bad/name",
            repo_dir_1.to_string_lossy().to_string()
        ))
        .is_err()
    );

    // 3. Create snapshots across both repos and verify list_snapshots filtering
    let engine = StorageEngine::open(NodeConfig {
        data_dir: dir.path().join("data"),
        ..Default::default()
    })
    .unwrap();
    engine
        .index_doc(
            "logs-a",
            "1".into(),
            br#"{"msg":"one"}"#.to_vec(),
            None,
            WriteOpType::Index,
            None,
            None,
            true,
        )
        .unwrap();
    engine
        .index_doc(
            "logs-a",
            "2".into(),
            br#"{"msg":"two"}"#.to_vec(),
            None,
            WriteOpType::Index,
            None,
            None,
            true,
        )
        .unwrap();
    // Delete doc 2 so snapshot skips deleted docs in segment bitmap
    engine
        .delete_doc("logs-a", "2".into(), None, None, None, true)
        .unwrap();
    engine
        .index_doc(
            "metrics-b",
            "m1".into(),
            br#"{"val":99}"#.to_vec(),
            None,
            WriteOpType::Index,
            None,
            None,
            true,
        )
        .unwrap();

    let rec1 = mgr
        .create_snapshot(&engine, "repo1", "snap_logs", Some("logs-*"))
        .await
        .unwrap();
    assert_eq!(rec1.indices, vec!["logs-a"]);
    assert_eq!(rec1.total_docs, 1, "deleted doc must be excluded from snapshot");

    let rec2 = mgr
        .create_snapshot(&engine, "repo2", "snap_all", None)
        .await
        .unwrap();
    assert_eq!(rec2.indices.len(), 2);
    assert_eq!(rec2.total_docs, 2);

    assert_eq!(mgr.list_snapshots(None).len(), 2);
    assert_eq!(mgr.list_snapshots(Some("repo1")).len(), 1);
    assert_eq!(mgr.list_snapshots(Some("repo2")).len(), 1);
    assert_eq!(mgr.list_snapshots(Some("missing")).len(), 0);

    // Nonexistent repo, wildcard matching 0 indices (succeeds with empty snapshot per ES),
    // explicit missing index (IndexNotFound), and nonexistent snapshot delete
    assert!(
        mgr.create_snapshot(&engine, "no_such_repo", "s1", None)
            .await
            .is_err()
    );
    let empty_wild = mgr
        .create_snapshot(&engine, "repo1", "s_empty_wild", Some("nonexistent-*"))
        .await
        .unwrap();
    assert!(empty_wild.indices.is_empty());
    assert_eq!(empty_wild.total_docs, 0);
    assert!(mgr.delete_snapshot("repo1", "s_empty_wild").await.unwrap());
    assert!(
        mgr.create_snapshot(&engine, "repo1", "s_missing_idx", Some("nonexistent-exact"))
            .await
            .is_err()
    );
    assert!(!mgr.delete_snapshot("repo1", "no_such_snap").await.unwrap());

    // 4. Reopen SnapshotManager from disk reloads persisted repos & snapshots
    drop(mgr);
    let reopened = SnapshotManager::open(dir.path()).unwrap();
    assert_eq!(reopened.list_repositories().len(), 3);
    assert_eq!(reopened.list_snapshots(None).len(), 2);

    // 5. delete_repository removes repo and its snapshots; missing repo returns false
    assert!(reopened.delete_repository("repo1").unwrap());
    assert!(!reopened.delete_repository("repo1").unwrap());
    assert_eq!(reopened.list_snapshots(Some("repo1")).len(), 0);
    assert_eq!(reopened.list_snapshots(None).len(), 1);

    // 6. Corrupt snapshots_meta.json returns CorruptData on open
    std::fs::write(dir.path().join("snapshots_meta.json"), b"{corrupt json").unwrap();
    let corrupt_err = SnapshotManager::open(dir.path());
    assert!(matches!(corrupt_err, Err(RsError::CorruptData(_))));
}

#[tokio::test]
async fn test_snapshot_restore_full_rename_overwrite_and_error_paths() {
    let dir = tempdir().unwrap();
    let repo_dir = dir.path().join("repo");
    let mgr = SnapshotManager::open(dir.path()).unwrap();
    mgr.put_repository(make_fs_spec(
        "fs_repo",
        repo_dir.to_string_lossy().to_string(),
    ))
    .unwrap();

    let engine = StorageEngine::open(NodeConfig {
        data_dir: dir.path().join("data"),
        ..Default::default()
    })
    .unwrap();

    // Create index with explicit mapping, settings, and alias
    let mut settings = IndexSettings::default();
    settings.number_of_shards = 2;
    let mapping: IndexMapping =
        serde_json::from_value(json!({ "properties": { "count": { "type": "long" } } })).unwrap();
    let mut aliases = BTreeSet::new();
    aliases.insert("orders-read".into());
    engine
        .create_index("orders-2026", Some(settings), Some(mapping), Some(aliases))
        .unwrap();
    engine
        .index_doc(
            "orders-2026",
            "d1".into(),
            br#"{"count":10,"title":"first"}"#.to_vec(),
            None,
            WriteOpType::Index,
            None,
            None,
            true,
        )
        .unwrap();
    engine
        .index_doc(
            "orders-2026",
            "d2".into(),
            br#"{"count":20,"title":"second"}"#.to_vec(),
            None,
            WriteOpType::Index,
            None,
            None,
            true,
        )
        .unwrap();

    let snap = mgr
        .create_snapshot(&engine, "fs_repo", "snap_orders", Some("orders-2026"))
        .await
        .unwrap();
    assert_eq!(snap.total_docs, 2);

    // 1. Delete original index and restore cleanly -> preserves aliases, mapping & docs
    engine.delete_index("orders-2026").unwrap();
    assert!(!engine.index_exists("orders-2026"));

    let restored = mgr
        .restore_snapshot(&engine, "fs_repo", "snap_orders", None, None)
        .await
        .unwrap();
    assert_eq!(restored["snapshot"]["snapshot"], "snap_orders");
    assert_eq!(restored["snapshot"]["restored_docs"], 2);
    assert_eq!(restored["snapshot"]["failed_docs"], 0);
    assert_eq!(restored["snapshot"]["shards"]["total"], 1);
    assert_eq!(restored["snapshot"]["shards"]["failed"], 0);
    assert_eq!(restored["snapshot"]["shards"]["successful"], 1);

    let h = engine.get_index("orders-2026").unwrap();
    assert!(h.aliases.read().contains("orders-read"));
    let (_, doc1) = engine.get_doc("orders-2026", "d1", None).unwrap();
    assert!(doc1.is_some());

    // 2. Restore with rename_pattern + rename_replacement -> creates renamed index with empty aliases
    let renamed = mgr
        .restore_snapshot(
            &engine,
            "fs_repo",
            "snap_orders",
            Some("orders-(.+)"),
            Some("restored-$1"),
        )
        .await
        .unwrap();
    assert_eq!(renamed["snapshot"]["indices"], json!(["restored-2026"]));
    assert_eq!(renamed["snapshot"]["restored_docs"], 2);
    let h_ren = engine.get_index("restored-2026").unwrap();
    assert!(
        h_ren.aliases.read().is_empty(),
        "renamed restore must clear aliases to prevent conflicts"
    );

    // 3. Restore over existing open index updates docs in place without failing
    let overwrite = mgr
        .restore_snapshot(
            &engine,
            "fs_repo",
            "snap_orders",
            Some("orders-(.+)"),
            Some("restored-$1"),
        )
        .await
        .unwrap();
    assert_eq!(overwrite["snapshot"]["restored_docs"], 2);
    assert_eq!(overwrite["snapshot"]["failed_docs"], 0);

    // 4. Restore into a closed target index -> failed_docs > 0 path
    engine.close_index("restored-2026").unwrap();
    let failed_res = mgr
        .restore_snapshot(
            &engine,
            "fs_repo",
            "snap_orders",
            Some("orders-(.+)"),
            Some("restored-$1"),
        )
        .await
        .unwrap();
    assert_eq!(failed_res["snapshot"]["failed_docs"], 2);
    assert_eq!(failed_res["snapshot"]["shards"]["failed"], 1);
    assert_eq!(failed_res["snapshot"]["shards"]["successful"], 0);

    // 5. Validation & error paths in restore_snapshot
    assert!(
        mgr.restore_snapshot(&engine, "missing_repo", "snap_orders", None, None)
            .await
            .is_err()
    );
    assert!(
        mgr.restore_snapshot(&engine, "fs_repo", "missing_snap", None, None)
            .await
            .is_err()
    );
    let too_long_pat = "a".repeat(257);
    assert!(matches!(
        mgr.restore_snapshot(&engine, "fs_repo", "snap_orders", Some(&too_long_pat), Some("x"))
            .await,
        Err(RsError::IllegalArgument(_))
    ));
    assert!(matches!(
        mgr.restore_snapshot(&engine, "fs_repo", "snap_orders", Some("[unclosed"), Some("x"))
            .await,
        Err(RsError::IllegalArgument(_))
    ));

    // 6. Corrupt bundle zstd bytes -> CorruptData
    let bundle_path = repo_dir.join("snapshots/snap_orders/orders-2026.snap.zst");
    let orig_bundle = std::fs::read(&bundle_path).unwrap();
    std::fs::write(&bundle_path, b"not-valid-zstd-frame").unwrap();
    assert!(matches!(
        mgr.restore_snapshot(&engine, "fs_repo", "snap_orders", None, None)
            .await,
        Err(RsError::CorruptData(_))
    ));

    // 7. Valid zstd frame containing invalid JSON -> CorruptData
    let bad_json_zst = zstd::bulk::compress(b"{not-json", 3).unwrap();
    std::fs::write(&bundle_path, bad_json_zst).unwrap();
    assert!(matches!(
        mgr.restore_snapshot(&engine, "fs_repo", "snap_orders", None, None)
            .await,
        Err(RsError::CorruptData(_))
    ));
    std::fs::write(&bundle_path, orig_bundle).unwrap();

    // 8. Corrupt manifest JSON -> CorruptData
    let manifest_path = repo_dir.join("snapshots/snap_orders/manifest.json");
    std::fs::write(&manifest_path, b"{bad-manifest").unwrap();
    assert!(matches!(
        mgr.restore_snapshot(&engine, "fs_repo", "snap_orders", None, None)
            .await,
        Err(RsError::CorruptData(_))
    ));
}
