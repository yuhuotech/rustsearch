use super::*;
use rs_common::NodeConfig;
use rs_storage::{IndexSettings, WriteOpType};
use tempfile::tempdir;

#[test]
fn test_ilm_policy_crud_status_catalog_default_and_next_rollover_name() {
    let dir = tempdir().unwrap();

    // 1. Persisted catalog without "running" field defaults running=true via default_true()
    std::fs::write(
        dir.path().join("ilm_policies.json"),
        br#"{"policies":{},"states":{}}"#,
    )
    .unwrap();
    let ilm = IlmManager::open(dir.path()).unwrap();
    assert_eq!(ilm.operation_mode(), "RUNNING");

    // 2. Policy CRUD
    let mut phases = BTreeMap::new();
    phases.insert(
        "hot".into(),
        IlmPhaseSpec {
            min_age: Some("0ms".into()),
            actions: BTreeMap::new(),
        },
    );
    phases.insert(
        "warm".into(),
        IlmPhaseSpec {
            min_age: None,
            actions: BTreeMap::new(),
        },
    );
    ilm.put_policy("logs-policy".into(), phases).unwrap();
    let got = ilm.get_policy("logs-policy").expect("policy must exist");
    assert_eq!(got.name, "logs-policy");
    assert!(got.phases.contains_key("warm"));
    assert!(ilm.get_policy("missing").is_none());
    assert_eq!(ilm.list_policies().len(), 1);

    // 3. Stop / Start toggles operation_mode and persists across reload
    ilm.stop().unwrap();
    assert_eq!(ilm.operation_mode(), "STOPPED");
    let reloaded = IlmManager::open(dir.path()).unwrap();
    assert_eq!(reloaded.operation_mode(), "STOPPED");
    reloaded.start().unwrap();
    assert_eq!(reloaded.operation_mode(), "RUNNING");

    // 4. Delete policy (existed true then false)
    assert!(reloaded.delete_policy("logs-policy").unwrap());
    assert!(!reloaded.delete_policy("logs-policy").unwrap());
    assert!(reloaded.list_policies().is_empty());

    // 5. Helper coverage: parse_phase_min_age_ms & next_rollover_name
    assert_eq!(parse_phase_min_age_ms(None), Some(0));
    assert_eq!(parse_phase_min_age_ms(Some("10s")), Some(10_000));
    assert_eq!(next_rollover_name("logs-000001"), "logs-000002");
    assert_eq!(next_rollover_name("logs-9"), "logs-000010");
    assert_eq!(next_rollover_name("logs-plain"), "logs-plain-000002");
}

#[tokio::test]
async fn test_ilm_rollover_conditions_and_alias_swap() {
    let dir = tempdir().unwrap();
    let ilm = IlmManager::open(dir.path()).unwrap();
    let engine = StorageEngine::open(NodeConfig {
        data_dir: dir.path().join("storage"),
        ..Default::default()
    })
    .unwrap();

    // Missing alias fails
    assert!(
        ilm.rollover_alias(&engine, "missing-alias", &json!({}), None)
            .is_err()
    );

    let mut aliases = BTreeSet::new();
    aliases.insert("logs-write".into());
    engine
        .create_index("logs-000001", None, None, Some(aliases))
        .unwrap();
    engine
        .index_doc(
            "logs-000001",
            "1".into(),
            br#"{"msg":"hello"}"#.to_vec(),
            None,
            WriteOpType::Index,
            None,
            None,
            true,
        )
        .unwrap();

    // 1. max_docs not met & max_age not met -> no rollover
    let r1 = ilm
        .rollover_alias(
            &engine,
            "logs-write",
            &json!({ "max_docs": 10, "max_age": "365d" }),
            None,
        )
        .unwrap();
    assert_eq!(r1["rolled_over"], false);
    assert_eq!(r1["old_index"], "logs-000001");
    assert_eq!(r1["new_index"], "logs-000001");
    assert_eq!(r1["conditions"]["max_docs: 10"], false);
    assert_eq!(r1["conditions"]["max_age: 365d"], false);

    // 2. Invalid max_age rejected
    assert!(matches!(
        ilm.rollover_alias(&engine, "logs-write", &json!({ "max_age": "not-a-dur" }), None),
        Err(RsError::IllegalArgument(_))
    ));

    // 3. max_docs met -> rolls over automatically to logs-000002 and moves alias
    let r2 = ilm
        .rollover_alias(&engine, "logs-write", &json!({ "max_docs": 1 }), None)
        .unwrap();
    assert_eq!(r2["rolled_over"], true);
    assert_eq!(r2["old_index"], "logs-000001");
    assert_eq!(r2["new_index"], "logs-000002");
    assert!(engine.index_exists("logs-000002"));
    assert!(!engine.get_index("logs-000001").unwrap().aliases.read().contains("logs-write"));
    assert!(engine.get_index("logs-000002").unwrap().aliases.read().contains("logs-write"));

    // 4. max_age met ("0ms") with explicit new index name
    let r3 = ilm
        .rollover_alias(
            &engine,
            "logs-write",
            &json!({ "max_age": "0ms" }),
            Some("logs-custom-v3"),
        )
        .unwrap();
    assert_eq!(r3["rolled_over"], true);
    assert_eq!(r3["old_index"], "logs-000002");
    assert_eq!(r3["new_index"], "logs-custom-v3");
    assert!(engine.index_exists("logs-custom-v3"));

    // 5. Empty conditions object rolls over unconditionally using non-numbered fallback name
    let r4 = ilm
        .rollover_alias(&engine, "logs-write", &json!({}), None)
        .unwrap();
    assert_eq!(r4["rolled_over"], true);
    assert_eq!(r4["new_index"], "logs-custom-v3-000002");
}

#[tokio::test]
async fn test_ilm_move_to_step_explain_retry_and_evaluate_all_phases() {
    let dir = tempdir().unwrap();
    let cold_dir = tempdir().unwrap();
    let cold_store = ObjectStore::from_uri(
        &format!("fs://{}", cold_dir.path().display()),
        None,
        None,
        None,
        None,
    )
    .unwrap();
    let ilm = IlmManager::open(dir.path()).unwrap();
    let engine = StorageEngine::open(NodeConfig {
        data_dir: dir.path().join("storage"),
        ..Default::default()
    })
    .unwrap();

    // Unmanaged index + managed indices for move_to_step
    engine.create_index("unmanaged-idx", None, None, None).unwrap();
    engine.create_index("manual-idx", None, None, None).unwrap();
    // Write 2 refreshed docs to create 2 segments for force_merge in warm phase
    for i in 1..=2 {
        engine
            .index_doc(
                "manual-idx",
                format!("m{i}"),
                format!(r#"{{"n":{i}}}"#).into_bytes(),
                None,
                WriteOpType::Index,
                None,
                None,
                true,
            )
            .unwrap();
    }

    // Explain unmanaged index
    let exp_unmanaged = ilm.explain(&engine, "unmanaged-idx");
    assert_eq!(exp_unmanaged["indices"]["unmanaged-idx"]["managed"], false);

    // move_to_step: hot -> warm -> cold (missing store error, then valid store) -> invalid phase -> delete
    ilm.move_to_step(&engine, None, "manual-idx", "hot")
        .await
        .unwrap();
    assert_eq!(
        ilm.explain(&engine, "manual-idx")["indices"]["manual-idx"]["phase"],
        "hot"
    );

    ilm.move_to_step(&engine, None, "manual-idx", "warm")
        .await
        .unwrap();
    assert_eq!(
        ilm.explain(&engine, "manual-idx")["indices"]["manual-idx"]["phase"],
        "warm"
    );

    assert!(matches!(
        ilm.move_to_step(&engine, None, "manual-idx", "cold").await,
        Err(RsError::IllegalArgument(_))
    ));
    ilm.move_to_step(&engine, Some(&cold_store), "manual-idx", "cold")
        .await
        .unwrap();
    let exp_cold = ilm.explain(&engine, "manual-idx");
    assert_eq!(exp_cold["indices"]["manual-idx"]["phase"], "cold");
    assert!(
        exp_cold["indices"]["manual-idx"]["cold_archived_segments"]
            .as_u64()
            .unwrap()
            >= 1
    );

    assert!(matches!(
        ilm.move_to_step(&engine, Some(&cold_store), "manual-idx", "bogus")
            .await,
        Err(RsError::IllegalArgument(_))
    ));

    ilm.move_to_step(&engine, Some(&cold_store), "manual-idx", "delete")
        .await
        .unwrap();
    assert!(!engine.index_exists("manual-idx"));
    assert!(ilm.index_states().iter().all(|s| s.index != "manual-idx"));

    // --- Automated evaluate_once across warm, cold (success & error + retry), delete, missing policy, stopped ---
    let mut missing_pol_settings = IndexSettings::default();
    missing_pol_settings.ilm_policy = Some("does-not-exist".into());
    engine
        .create_index("orphan-pol-idx", Some(missing_pol_settings), None, None)
        .unwrap();

    // Warm policy (min_age: None -> immediate)
    let mut warm_phases = BTreeMap::new();
    warm_phases.insert(
        "warm".into(),
        IlmPhaseSpec {
            min_age: None,
            actions: BTreeMap::new(),
        },
    );
    ilm.put_policy("warm-pol".into(), warm_phases).unwrap();
    let mut warm_st = IndexSettings::default();
    warm_st.ilm_policy = Some("warm-pol".into());
    engine
        .create_index("warm-idx", Some(warm_st), None, None)
        .unwrap();
    for i in 1..=3 {
        engine
            .index_doc(
                "warm-idx",
                format!("w{i}"),
                format!(r#"{{"v":{i}}}"#).into_bytes(),
                None,
                WriteOpType::Index,
                None,
                None,
                true,
            )
            .unwrap();
    }

    // Cold policy (min_age: Some("0ms"))
    let mut cold_phases = BTreeMap::new();
    cold_phases.insert(
        "cold".into(),
        IlmPhaseSpec {
            min_age: Some("0ms".into()),
            actions: BTreeMap::new(),
        },
    );
    ilm.put_policy("cold-pol".into(), cold_phases).unwrap();
    let mut cold_st = IndexSettings::default();
    cold_st.ilm_policy = Some("cold-pol".into());
    engine
        .create_index("cold-idx", Some(cold_st), None, None)
        .unwrap();
    engine
        .index_doc(
            "cold-idx",
            "c1".into(),
            br#"{"v":1}"#.to_vec(),
            None,
            WriteOpType::Index,
            None,
            None,
            true,
        )
        .unwrap();

    // Delete policy (min_age: Some("0ms"))
    let mut del_phases = BTreeMap::new();
    del_phases.insert(
        "delete".into(),
        IlmPhaseSpec {
            min_age: Some("0ms".into()),
            actions: BTreeMap::new(),
        },
    );
    ilm.put_policy("del-pol".into(), del_phases).unwrap();
    let mut del_st = IndexSettings::default();
    del_st.ilm_policy = Some("del-pol".into());
    engine
        .create_index("del-idx", Some(del_st), None, None)
        .unwrap();

    // When stopped, evaluate_once must do nothing and return 0
    ilm.stop().unwrap();
    assert_eq!(ilm.evaluate_once(&engine, Some(&cold_store)).await.unwrap(), 0);
    assert!(engine.index_exists("del-idx"));

    // Start ILM and evaluate_once -> executes delete, cold archive, and warm forcemerge
    ilm.start().unwrap();
    let transitions = ilm.evaluate_once(&engine, Some(&cold_store)).await.unwrap();
    assert!(
        transitions >= 3,
        "expected delete + cold + warm transitions, got {transitions}"
    );
    assert!(!engine.index_exists("del-idx"));
    assert_eq!(
        ilm.explain(&engine, "warm-idx")["indices"]["warm-idx"]["phase"],
        "warm"
    );
    assert_eq!(
        ilm.explain(&engine, "cold-idx")["indices"]["cold-idx"]["phase"],
        "cold"
    );

    // Cold archive failure records failed_step + step_info, surfaced in explain(), cleared by retry()
    let mut cold_err_st = IndexSettings::default();
    cold_err_st.ilm_policy = Some("cold-pol".into());
    engine
        .create_index("cold-fail-idx", Some(cold_err_st), None, None)
        .unwrap();
    engine
        .index_doc(
            "cold-fail-idx",
            "f1".into(),
            br#"{"k":"v"}"#.to_vec(),
            None,
            WriteOpType::Index,
            None,
            None,
            true,
        )
        .unwrap();
    // Point S3 cold store to a closed local port so upload fails cleanly & fast
    let closed_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let closed_port = closed_listener.local_addr().unwrap().port();
    drop(closed_listener);
    let failing_s3 = ObjectStore::from_uri(
        "s3://bucket/prefix",
        Some(&format!("http://127.0.0.1:{closed_port}")),
        Some("us-east-1"),
        Some("ak"),
        Some("sk"),
    )
    .unwrap();

    let _ = ilm.evaluate_once(&engine, Some(&failing_s3)).await.unwrap();
    let exp_fail = ilm.explain(&engine, "cold-fail-idx");
    assert_eq!(exp_fail["indices"]["cold-fail-idx"]["step"], "cold_archive");
    assert!(exp_fail["indices"]["cold-fail-idx"]["step_info"]["reason"].is_string());

    // Retry clears failed_step & step_info (and unknown index is a safe no-op)
    ilm.retry("cold-fail-idx").unwrap();
    ilm.retry("no-such-index").unwrap();
    let exp_retried = ilm.explain(&engine, "cold-fail-idx");
    assert_eq!(exp_retried["indices"]["cold-fail-idx"]["step"], "complete");
    assert!(exp_retried["indices"]["cold-fail-idx"].get("step_info").is_none());
}
