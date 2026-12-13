use super::*;
use serde_json::json;

#[test]
fn test_task_lifecycle_json_fail_and_cancellation() {
    let tm = TaskManager::new("node-alpha".into());

    // Non-existent task queries & operations
    assert!(tm.get_task("node-alpha:999").is_none());
    assert!(tm.cancellation_token("node-alpha:999").is_none());
    assert!(!tm.is_cancelled("node-alpha:999"));
    assert!(tm.cancel_task("node-alpha:999").is_none());
    tm.complete_task("node-alpha:999", json!({ "ignored": true }));
    tm.fail_task("node-alpha:999", "ignored".into());

    // 1. Running task with owner & cooperative cancellation token
    let t1 = tm.start_task_with_owner(
        "indices:data/write/update/byquery",
        "update_by_query [logs]",
        true,
        Some("alice".into()),
    );
    let tok1 = tm.cancellation_token(&t1).expect("token must exist");
    assert!(!tok1.load(Ordering::Acquire));
    assert!(!tm.is_cancelled(&t1));

    let running_rec = tm.get_task(&t1).unwrap();
    assert_eq!(running_rec.owner.as_deref(), Some("alice"));
    assert!(running_rec.running_time_in_nanos() >= 0);
    let task_json = running_rec.to_es_task_json();
    assert_eq!(task_json["node"], "node-alpha");
    assert_eq!(task_json["id"], t1);
    assert_eq!(task_json["type"], "transport");
    assert_eq!(task_json["action"], "indices:data/write/update/byquery");
    assert_eq!(task_json["cancellable"], true);
    assert_eq!(task_json["cancelled"], false);

    let get_running = running_rec.to_es_get_json();
    assert_eq!(get_running["completed"], false);
    assert!(get_running.get("response").is_none());
    assert!(get_running.get("error").is_none());

    // 2. Non-cancellable task cannot be cancelled
    let t2 = tm.start_task("cluster:monitor/nodes", "non-cancellable", false);
    let cancel_t2 = tm.cancel_task(&t2).unwrap();
    assert!(!cancel_t2.cancelled);
    assert!(!cancel_t2.completed);
    assert!(!tm.is_cancelled(&t2));

    // Complete t2 and inspect ES JSON
    tm.complete_task(&t2, json!({ "total": 42 }));
    let rec2 = tm.get_task(&t2).unwrap();
    assert!(rec2.completed);
    assert!(rec2.completed_at_millis.is_some());
    assert!(rec2.running_time_in_nanos() >= 0);
    let get2 = rec2.to_es_get_json();
    assert_eq!(get2["completed"], true);
    assert_eq!(get2["response"]["total"], 42);
    assert!(get2.get("error").is_none());

    // 3. Fail task records error & marks completed
    let t3 = tm.start_task("indices:data/write/reindex", "failing reindex", true);
    tm.fail_task(&t3, "disk full".into());
    let rec3 = tm.get_task(&t3).unwrap();
    assert!(rec3.completed);
    assert_eq!(rec3.error.as_deref(), Some("disk full"));
    let get3 = rec3.to_es_get_json();
    assert_eq!(get3["completed"], true);
    assert_eq!(get3["error"]["type"], "task_failed");
    assert_eq!(get3["error"]["reason"], "disk full");

    // 4. list_tasks(false) returns only running tasks; list_tasks(true) returns all
    let running_only = tm.list_tasks(false);
    assert_eq!(running_only.len(), 1);
    assert_eq!(running_only[0].id, t1);
    assert_eq!(tm.list_tasks(true).len(), 3);

    // 5. Cancel t1 -> flips token, prevents subsequent fail_task from overwriting cancelled state
    let cancelled_t1 = tm.cancel_task(&t1).unwrap();
    assert!(cancelled_t1.cancelled);
    assert!(cancelled_t1.completed);
    assert!(tok1.load(Ordering::Acquire));
    assert!(tm.is_cancelled(&t1));

    tm.fail_task(&t1, "late failure after cancel".into());
    let rec1 = tm.get_task(&t1).unwrap();
    assert!(rec1.cancelled);
    assert!(rec1.error.is_none());
    assert!(tm.list_tasks(false).is_empty());
}

#[test]
fn test_async_search_lifecycle_expiration_and_eviction() {
    let tm = TaskManager::new("node-beta".into());

    // 1. Start, inspect running, complete, inspect completed JSON
    let s1 = tm.start_async_search(120_000);
    let rec1 = tm.get_async_search(&s1).unwrap();
    assert!(rec1.is_running);
    assert!(rec1.is_partial);
    let j1 = rec1.to_es_json();
    assert_eq!(j1["id"], s1);
    assert_eq!(j1["is_running"], true);
    assert!(j1.get("response").is_none());
    assert!(j1.get("error").is_none());

    tm.complete_async_search(&s1, json!({ "hits": { "total": { "value": 3 } } }));
    let rec1_done = tm.get_async_search(&s1).unwrap();
    assert!(!rec1_done.is_running);
    assert!(!rec1_done.is_partial);
    let j1_done = rec1_done.to_es_json();
    assert_eq!(j1_done["response"]["hits"]["total"]["value"], 3);

    // 2. Fail async search populates ES error object
    let s2 = tm.start_async_search_with_owner(60_000, Some("bob".into()));
    tm.fail_async_search(&s2, "shard query timeout".into());
    let rec2 = tm.get_async_search(&s2).unwrap();
    assert!(!rec2.is_running);
    assert!(!rec2.is_partial);
    assert_eq!(rec2.owner.as_deref(), Some("bob"));
    let j2 = rec2.to_es_json();
    assert_eq!(j2["error"]["type"], "search_phase_execution_exception");
    assert_eq!(j2["error"]["reason"], "shard query timeout");

    // 3. Delete async search
    assert!(tm.delete_async_search(&s1));
    assert!(!tm.delete_async_search(&s1));
    assert!(tm.get_async_search(&s1).is_none());

    // 4. Expired async search is pruned and returns None on get_async_search
    let s_exp = tm.start_async_search(60_000);
    tm.async_searches
        .get_mut(&s_exp)
        .unwrap()
        .expiration_time_in_millis = 1;
    assert!(tm.get_async_search(&s_exp).is_none());
    assert!(!tm.async_searches.contains_key(&s_exp));

    // 5. Capacity bound (MAX_ASYNC_SEARCHES = 512): oldest expiration evicted cleanly
    let earliest = tm.start_async_search(60_000);
    tm.async_searches
        .get_mut(&earliest)
        .unwrap()
        .expiration_time_in_millis = Utc::now().timestamp_millis() + 10_000;
    for _ in 0..520 {
        tm.start_async_search(3_600_000);
    }
    assert!(tm.async_searches.len() <= MAX_ASYNC_SEARCHES);
    assert!(
        tm.get_async_search(&earliest).is_none(),
        "earliest-expiring async search should have been evicted"
    );
}
