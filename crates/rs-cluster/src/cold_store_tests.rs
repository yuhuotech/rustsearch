use super::*;
use axum::Router;
use axum::body::Bytes;
use axum::extract::{OriginalUri, State};
use axum::http::{HeaderMap, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use parking_lot::RwLock;
use rs_storage::ColdSegmentFetcher;
use std::collections::HashMap;
use tempfile::tempdir;
use tokio::net::TcpListener;

#[derive(Default)]
struct MockS3State {
    objects: RwLock<HashMap<String, Vec<u8>>>,
    saw_auth_headers: RwLock<Vec<String>>,
}

async fn mock_s3_handler(
    State(state): State<Arc<MockS3State>>,
    method: Method,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let path = uri.path().to_string();

    // Verify SigV4 headers are always sent and well-formed
    let Some(auth) = headers.get("authorization").and_then(|v| v.to_str().ok()) else {
        return (StatusCode::FORBIDDEN, "missing Authorization").into_response();
    };
    if !auth.starts_with("AWS4-HMAC-SHA256 Credential=")
        || !auth.contains("SignedHeaders=host;x-amz-content-sha256;x-amz-date")
        || !auth.contains("Signature=")
    {
        return (StatusCode::FORBIDDEN, "malformed SigV4 header").into_response();
    }
    let Some(amz_sha) = headers
        .get("x-amz-content-sha256")
        .and_then(|v| v.to_str().ok())
    else {
        return (StatusCode::BAD_REQUEST, "missing x-amz-content-sha256").into_response();
    };
    let expected_sha = hex::encode(Sha256::digest(&body));
    if amz_sha != expected_sha {
        return (StatusCode::BAD_REQUEST, "payload hash mismatch").into_response();
    }
    state.saw_auth_headers.write().push(auth.to_string());

    if path.contains("force_500") {
        return (StatusCode::INTERNAL_SERVER_ERROR, "secret-backend-body").into_response();
    }

    match method {
        Method::PUT => {
            state.objects.write().insert(path, body.to_vec());
            (StatusCode::OK, "").into_response()
        }
        Method::GET => {
            let Some(data) = state.objects.read().get(&path).cloned() else {
                return (StatusCode::NOT_FOUND, "NoSuchKey").into_response();
            };
            if let Some(range_hdr) = headers.get("range").and_then(|v| v.to_str().ok()) {
                // Special path that ignores Range and responds 200 OK with full payload
                if path.contains("full_range_200") {
                    return (StatusCode::OK, data).into_response();
                }
                if let Some(spec) = range_hdr.strip_prefix("bytes=") {
                    if let Some((s, e)) = spec.split_once('-') {
                        if let (Ok(start), Ok(end)) = (s.parse::<usize>(), e.parse::<usize>()) {
                            if start <= end && end < data.len() {
                                return (StatusCode::PARTIAL_CONTENT, data[start..=end].to_vec())
                                    .into_response();
                            }
                        }
                    }
                }
                return (StatusCode::RANGE_NOT_SATISFIABLE, "").into_response();
            }
            (StatusCode::OK, data).into_response()
        }
        Method::DELETE => {
            state.objects.write().remove(&path);
            (StatusCode::NO_CONTENT, "").into_response()
        }
        _ => (StatusCode::METHOD_NOT_ALLOWED, "").into_response(),
    }
}

async fn spawn_mock_s3() -> (String, Arc<MockS3State>) {
    let state = Arc::new(MockS3State::default());
    let app = Router::new()
        .fallback(mock_s3_handler)
        .with_state(state.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}"), state)
}

#[test]
fn test_path_validation_endpoint_validation_and_uri_encoding() {
    let dir = tempdir().unwrap();

    // resolve_safe_fs_path: CurDir allowed; empty, NUL, backslash, dot-only rejected
    let ok_p = resolve_safe_fs_path(dir.path(), "./sub/./file.bin").unwrap();
    assert_eq!(ok_p, dir.path().join("sub/file.bin"));
    assert!(resolve_safe_fs_path(dir.path(), "").is_err());
    assert!(resolve_safe_fs_path(dir.path(), "bad\0key").is_err());
    assert!(resolve_safe_fs_path(dir.path(), r"win\path").is_err());
    assert!(resolve_safe_fs_path(dir.path(), ".").is_err());
    assert!(resolve_safe_fs_path(dir.path(), "./.").is_err());

    // validate_s3_endpoint: bad schemes, missing hosts, IPv6 metadata SSRF vs valid IPv6
    assert!(validate_s3_endpoint("ftp://s3.local").is_err());
    assert!(validate_s3_endpoint("https://").is_err());
    assert!(validate_s3_endpoint("http:///no-host").is_err());
    assert!(validate_s3_endpoint("http://[fd00:ec2::254]/meta").is_err());
    assert!(validate_s3_endpoint("http://169.254.0.1/meta").is_err());
    assert!(validate_s3_endpoint("http://[::1]:9000").is_ok());
    assert!(validate_s3_endpoint("https://s3.us-east-1.amazonaws.com").is_ok());

    // encode_s3_uri_path: RFC 3986 encoding
    assert_eq!(
        encode_s3_uri_path("/my-bucket/folder name/a+b~c_d-e.f"),
        "/my-bucket/folder%20name/a%2Bb~c_d-e.f"
    );
    assert_eq!(encode_s3_uri_path("plain/key"), "/plain/key");

    // Plain path URI (no fs://) defaults to FS backend
    let plain_dir = dir.path().join("plain_store");
    let plain_store =
        ObjectStore::from_uri(&plain_dir.to_string_lossy(), None, None, None, None).unwrap();
    assert!(plain_dir.exists());
    assert!(matches!(plain_store.backend, ObjectStoreBackend::Fs { .. }));

    // S3 URI without prefix & without explicit endpoint uses AWS default endpoint
    let aws_store = ObjectStore::from_uri("s3://only-bucket", None, Some("eu-west-1"), None, None)
        .unwrap();
    match aws_store.backend {
        ObjectStoreBackend::S3 { cfg, .. } => {
            assert_eq!(cfg.bucket, "only-bucket");
            assert_eq!(cfg.prefix, "");
            assert_eq!(cfg.endpoint, "https://s3.eu-west-1.amazonaws.com");
        }
        _ => panic!("expected S3 backend"),
    }
}

#[tokio::test]
async fn test_s3_object_store_sigv4_crud_range_and_error_paths() {
    let (ep, state) = spawn_mock_s3().await;

    // 1. S3 with prefix & custom endpoint path prefix
    let store = ObjectStore::from_uri(
        "s3://test-bucket/cold-prefix",
        Some(&format!("{ep}/proxy")),
        Some("us-east-1"),
        Some("AKIA_TEST"),
        Some("SECRET_KEY_TEST"),
    )
    .unwrap();

    let payload = b"0123456789abcdefghijklmnopqrstuvwxyz".to_vec();
    store.put("seg/obj 1.rseg", payload.clone()).await.unwrap();
    assert_eq!(store.get("seg/obj 1.rseg").await.unwrap(), payload);

    // 2. Range read (206 Partial Content), len=0 short-circuit, and overflow guard
    assert_eq!(store.get_range("seg/obj 1.rseg", 10, 5).await.unwrap(), b"abcde");
    assert!(store.get_range("seg/obj 1.rseg", 0, 0).await.unwrap().is_empty());
    assert!(matches!(
        store.get_range("seg/obj 1.rseg", u64::MAX, 2).await,
        Err(RsError::IllegalArgument(_))
    ));

    // 3. Server returning 200 OK full payload on Range request -> client slices locally or errors if OOB
    store
        .put("full_range_200.rseg", b"ABCDEFGHIJ".to_vec())
        .await
        .unwrap();
    assert_eq!(
        store.get_range("full_range_200.rseg", 2, 4).await.unwrap(),
        b"CDEF"
    );
    assert!(matches!(
        store.get_range("full_range_200.rseg", 8, 5).await,
        Err(RsError::CorruptData(_))
    ));

    // 4. Error responses do not leak raw remote body (SSRF protection)
    let err = store.put("force_500.rseg", b"x".to_vec()).await.unwrap_err();
    let err_str = err.to_string();
    assert!(err_str.contains("500"));
    assert!(!err_str.contains("secret-backend-body"));
    assert!(store.get("does_not_exist.rseg").await.is_err());

    // 5. Delete removes object
    store.delete("seg/obj 1.rseg").await.unwrap();
    assert!(store.get("seg/obj 1.rseg").await.is_err());

    // 6. S3 without prefix (empty prefix branch)
    let no_prefix = ObjectStore::from_uri(
        "s3://flat-bucket",
        Some(&ep),
        Some("ap-northeast-1"),
        Some("AKIA_TEST"),
        Some("SECRET_KEY_TEST"),
    )
    .unwrap();
    no_prefix.put("direct.bin", b"flat".to_vec()).await.unwrap();
    assert_eq!(no_prefix.get("direct.bin").await.unwrap(), b"flat");
    assert!(!state.saw_auth_headers.read().is_empty());

    // 7. HTTPS endpoint signing + connection failure error path
    let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let closed_port = closed.local_addr().unwrap().port();
    drop(closed);
    let https_store = ObjectStore::from_uri(
        "s3://tls-bucket/pfx",
        Some(&format!("https://127.0.0.1:{closed_port}")),
        Some("us-east-1"),
        Some("AKIA_TEST"),
        Some("SECRET_KEY_TEST"),
    )
    .unwrap();
    assert!(https_store.get("any.rseg").await.is_err());
}

#[tokio::test]
async fn test_cold_cache_startup_cleanup_eviction_stale_refetch_and_rename_err() {
    let store_dir = tempdir().unwrap();
    let cache_dir = tempdir().unwrap();

    // Seed cache_dir with stale .tmp file, non-.cache file, directory ending with .cache,
    // and two 9 MiB .cache files (> 16 MiB min max_bytes) to exercise open() cleanup + eviction!
    std::fs::write(cache_dir.path().join("orphan.tmp"), b"stale").unwrap();
    std::fs::write(cache_dir.path().join("readme.txt"), b"ignore").unwrap();
    std::fs::create_dir(cache_dir.path().join("dir_ignored.cache")).unwrap();

    let chunk_9mb = vec![b'A'; 9 * 1024 * 1024];
    std::fs::write(cache_dir.path().join("old1.cache"), &chunk_9mb).unwrap();
    // Ensure distinct mtime order if filesystem granularity allows
    std::thread::sleep(std::time::Duration::from_millis(20));
    std::fs::write(cache_dir.path().join("old2.cache"), &chunk_9mb).unwrap();

    let cache = ColdSegmentCache::open(cache_dir.path().to_path_buf(), 16 * 1024 * 1024).unwrap();
    assert!(!cache_dir.path().join("orphan.tmp").exists());
    assert!(cache_dir.path().join("readme.txt").exists());
    assert_eq!(cache.stats().cached_segments, 1);
    assert!(cache.stats().used_bytes <= 16 * 1024 * 1024);

    // Runtime eviction via insert_cached_bytes when adding another 9 MiB file
    let store = ObjectStore::from_uri(
        &format!("fs://{}", store_dir.path().display()),
        None,
        None,
        None,
        None,
    )
    .unwrap();
    store.put("big_seg", chunk_9mb.clone()).await.unwrap();
    let p_big = cache.fetch_or_get(&store, "big_seg").await.unwrap();
    assert!(p_big.exists());
    assert!(cache.stats().used_bytes <= 16 * 1024 * 1024);

    // Stale entry re-fetch (delete file on disk while key remains in entries map -> hits re-insert accounting!)
    std::fs::remove_file(&p_big).unwrap();
    let p_big_2 = cache.fetch_or_get(&store, "big_seg").await.unwrap();
    assert!(p_big_2.exists());
    assert_eq!(cache.stats().used_bytes, chunk_9mb.len() as u64);

    // fetch_or_get_fs_sync hit path (first miss, second hit)
    store.put("small_sync", b"sync-data".to_vec()).await.unwrap();
    let before_hits = cache.stats().hits;
    let ps1 = cache
        .fetch_or_get_fs_sync(store_dir.path(), "small_sync")
        .unwrap();
    let ps2 = cache
        .fetch_or_get_fs_sync(store_dir.path(), "small_sync")
        .unwrap();
    assert_eq!(ps1, ps2);
    assert_eq!(cache.stats().hits, before_hits + 1);

    // Rename error path: pre-create a non-empty directory at target cache_name
    let blocked_key = "blocked_key";
    let blocked_dir = cache_dir.path().join(cache_key_filename(blocked_key));
    std::fs::create_dir(&blocked_dir).unwrap();
    std::fs::write(blocked_dir.join("child"), b"x").unwrap();
    store.put(blocked_key, b"payload".to_vec()).await.unwrap();
    assert!(cache.fetch_or_get(&store, blocked_key).await.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_cold_store_fetcher_s3_all_runtime_flavors_and_archive_helpers() {
    let (ep, _state) = spawn_mock_s3().await;
    let s3_store = ObjectStore::from_uri(
        "s3://cold-test/prefix",
        Some(&ep),
        Some("us-east-1"),
        Some("AKIA_TEST"),
        Some("SECRET_KEY_TEST"),
    )
    .unwrap();
    s3_store.put("seg_mt", b"multi-thread-data".to_vec()).await.unwrap();
    s3_store.put("seg_ct", b"current-thread-data".to_vec()).await.unwrap();
    s3_store.put("seg_os", b"plain-os-thread-data".to_vec()).await.unwrap();

    let cache_dir = tempdir().unwrap();
    let cache = ColdSegmentCache::open(cache_dir.path().to_path_buf(), 16 * 1024 * 1024).unwrap();
    let fetcher = ColdStoreFetcher::new(s3_store.clone(), cache.clone(), tokio::runtime::Handle::current());

    // 1. Multi-thread runtime flavor (block_in_place path)
    assert_eq!(fetcher.fetch_segment("seg_mt").unwrap(), b"multi-thread-data");

    // 2. Plain OS thread outside tokio runtime (Err(_) => self.rt.block_on path)
    let fetcher_os = fetcher.clone();
    let os_bytes = std::thread::spawn(move || fetcher_os.fetch_segment("seg_os").unwrap())
        .join()
        .unwrap();
    assert_eq!(os_bytes, b"plain-os-thread-data");

    // 3. Current-thread tokio runtime flavor (spawns helper thread)
    let fetcher_ct = fetcher.clone();
    let ct_bytes = std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async move { fetcher_ct.fetch_segment("seg_ct").unwrap() })
    })
    .join()
    .unwrap();
    assert_eq!(ct_bytes, b"current-thread-data");

    // 4. archive_shard_segments_to_cold + archive_and_offload_shard_segments skip branches
    let eng_dir = tempdir().unwrap();
    let engine = rs_storage::StorageEngine::open(rs_common::NodeConfig {
        data_dir: eng_dir.path().to_path_buf(),
        ..Default::default()
    })
    .unwrap();
    let h = engine.create_index("arch-idx", None, None, None).unwrap();
    engine
        .index_doc(
            "arch-idx",
            "1".into(),
            br#"{"k":"v"}"#.to_vec(),
            None,
            rs_storage::WriteOpType::Index,
            None,
            None,
            true,
        )
        .unwrap();
    let segs = h.shards[0].hot_segments_snapshot();
    assert_eq!(segs.len(), 1);

    // First archive_shard_segments_to_cold uploads segment + zonemap & sets is_cold_archived=true
    let uploaded_1 = archive_shard_segments_to_cold(&s3_store, "arch-idx", 0, &segs)
        .await
        .unwrap();
    assert_eq!(uploaded_1, 1);
    // Second call skips already archived segment
    let uploaded_2 = archive_shard_segments_to_cold(&s3_store, "arch-idx", 0, &segs)
        .await
        .unwrap();
    assert_eq!(uploaded_2, 0);

    // archive_and_offload_shard_segments also skips segments where is_cold_archived is already true
    let offloaded_marked = archive_and_offload_shard_segments(&s3_store, "arch-idx", &h.shards[0])
        .await
        .unwrap();
    assert_eq!(offloaded_marked, 0);

    // Clear flag and delete underlying .rseg file on disk -> archive_and_offload skips missing path
    segs[0]
        .is_cold_archived
        .store(false, std::sync::atomic::Ordering::Relaxed);
    std::fs::remove_file(&segs[0].path).unwrap();
    let offloaded_missing =
        archive_and_offload_shard_segments(&s3_store, "arch-idx", &h.shards[0])
            .await
            .unwrap();
    assert_eq!(offloaded_missing, 0);
}
