use chrono::Utc;
use hmac::{Hmac, Mac};
use parking_lot::Mutex;
use rs_common::{Result, RsError};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, VecDeque};
use std::path::PathBuf;
use std::sync::Arc;

type HmacSha256 = Hmac<Sha256>;

#[derive(Clone, Serialize, Deserialize)]
pub struct S3Config {
    pub endpoint: String,
    pub bucket: String,
    pub prefix: String,
    pub region: String,
    pub access_key: String,
    pub secret_key: String,
}

impl std::fmt::Debug for S3Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3Config")
            .field("endpoint", &self.endpoint)
            .field("bucket", &self.bucket)
            .field("prefix", &self.prefix)
            .field("region", &self.region)
            .field("access_key", &self.access_key)
            .field("secret_key", &"<redacted>")
            .finish()
    }
}

/// Validates and joins a relative object key inside `root`, rejecting any path traversal
/// (`..`), absolute paths, NUL bytes, or Windows path prefixes.
fn resolve_safe_fs_path(root: &std::path::Path, key: &str) -> Result<PathBuf> {
    if key.is_empty() || key.contains('\0') || key.contains('\\') {
        return Err(RsError::IllegalArgument(format!(
            "invalid object store key [{key}]"
        )));
    }
    let rel = std::path::Path::new(key);
    let mut safe = PathBuf::new();
    for comp in rel.components() {
        match comp {
            std::path::Component::Normal(seg) => safe.push(seg),
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir
            | std::path::Component::RootDir
            | std::path::Component::Prefix(_) => {
                return Err(RsError::IllegalArgument(format!(
                    "object store key [{key}] contains forbidden path traversal or root component"
                )));
            }
        }
    }
    if safe.as_os_str().is_empty() {
        return Err(RsError::IllegalArgument(format!(
            "object store key [{key}] resolves to empty path"
        )));
    }
    Ok(root.join(safe))
}

/// Validates S3 endpoint URL scheme and blocks cloud instance metadata endpoints (SSRF protection).
fn validate_s3_endpoint(endpoint: &str) -> Result<()> {
    let trimmed = endpoint.trim();
    let lower = trimmed.to_ascii_lowercase();
    let rest = if let Some(r) = lower.strip_prefix("https://") {
        r
    } else if let Some(r) = lower.strip_prefix("http://") {
        r
    } else {
        return Err(RsError::IllegalArgument(format!(
            "invalid S3 endpoint [{endpoint}]: must start with http:// or https://"
        )));
    };
    let authority = rest.split('/').next().unwrap_or("");
    let host_only = if let Some(h) = authority.strip_prefix('[') {
        h.split(']').next().unwrap_or("")
    } else {
        authority.split(':').next().unwrap_or("")
    };
    if host_only.is_empty() {
        return Err(RsError::IllegalArgument(format!(
            "invalid S3 endpoint [{endpoint}]: missing host"
        )));
    }
    if matches!(
        host_only,
        "169.254.169.254"
            | "169.254.170.2"
            | "100.100.100.200"
            | "metadata.google.internal"
            | "metadata.goog"
            | "fd00:ec2::254"
    ) || host_only.starts_with("169.254.")
    {
        return Err(RsError::IllegalArgument(format!(
            "disallowed S3 endpoint host [{host_only}]: cloud metadata addresses are blocked"
        )));
    }
    Ok(())
}

/// RFC 3986 percent-encoding for S3 SigV4 canonical URI path segments.
fn encode_s3_uri_path(path: &str) -> String {
    let mut out = String::with_capacity(path.len());
    for seg in path.split('/') {
        if !out.is_empty() {
            out.push('/');
        }
        for &b in seg.as_bytes() {
            if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
                out.push(b as char);
            } else {
                out.push_str(&format!("%{:02X}", b));
            }
        }
    }
    if !out.starts_with('/') {
        format!("/{out}")
    } else {
        out
    }
}

#[derive(Debug, Clone)]
pub enum ObjectStoreBackend {
    Fs { root: PathBuf },
    S3 { cfg: S3Config, client: reqwest::Client },
}

/// Unified Object Store abstraction supporting Local/NFS FS (`fs://`) and S3/MinIO/OSS (`s3://` with SigV4).
#[derive(Clone)]
pub struct ObjectStore {
    backend: ObjectStoreBackend,
}

impl ObjectStore {
    pub fn from_uri(
        uri: &str,
        endpoint: Option<&str>,
        region: Option<&str>,
        access_key: Option<&str>,
        secret_key: Option<&str>,
    ) -> Result<Self> {
        if let Some(path_str) = uri.strip_prefix("fs://") {
            let root = PathBuf::from(path_str);
            std::fs::create_dir_all(&root)?;
            return Ok(Self {
                backend: ObjectStoreBackend::Fs { root },
            });
        }
        if let Some(rest) = uri.strip_prefix("s3://") {
            let (bucket, prefix) = match rest.split_once('/') {
                Some((b, p)) => (b.to_string(), p.trim_matches('/').to_string()),
                None => (rest.to_string(), String::new()),
            };
            let ep = endpoint
                .map(|s| s.trim_end_matches('/').to_string())
                .unwrap_or_else(|| {
                    format!(
                        "https://s3.{}.amazonaws.com",
                        region.unwrap_or("us-east-1")
                    )
                });
            validate_s3_endpoint(&ep)?;
            let cfg = S3Config {
                endpoint: ep,
                bucket,
                prefix,
                region: region.unwrap_or("us-east-1").to_string(),
                access_key: access_key.unwrap_or_default().to_string(),
                secret_key: secret_key.unwrap_or_default().to_string(),
            };
            let client = reqwest::Client::builder()
                .connect_timeout(std::time::Duration::from_secs(10))
                .timeout(std::time::Duration::from_secs(60))
                .build()
                .map_err(|e| RsError::Internal(format!("s3 http client init: {e}")))?;
            return Ok(Self {
                backend: ObjectStoreBackend::S3 { cfg, client },
            });
        }
        // Treat plain directory path as FS backend
        let root = PathBuf::from(uri);
        std::fs::create_dir_all(&root)?;
        Ok(Self {
            backend: ObjectStoreBackend::Fs { root },
        })
    }

    pub async fn put(&self, key: &str, data: Vec<u8>) -> Result<()> {
        match &self.backend {
            ObjectStoreBackend::Fs { root } => {
                let p = resolve_safe_fs_path(root, key)?;
                if let Some(parent) = p.parent() {
                    std::fs::create_dir_all(parent)?;
                }
                let unique = uuid::Uuid::now_v7().simple();
                let tmp = p.with_extension(format!("tmp.{unique}"));
                std::fs::write(&tmp, &data)?;
                std::fs::rename(&tmp, &p)?;
                Ok(())
            }
            ObjectStoreBackend::S3 { cfg, client } => {
                s3_signed_request(client, cfg, "PUT", key, Some(data), None).await?;
                Ok(())
            }
        }
    }

    pub async fn get(&self, key: &str) -> Result<Vec<u8>> {
        match &self.backend {
            ObjectStoreBackend::Fs { root } => {
                let p = resolve_safe_fs_path(root, key)?;
                std::fs::read(&p).map_err(RsError::from)
            }
            ObjectStoreBackend::S3 { cfg, client } => {
                s3_signed_request(client, cfg, "GET", key, None, None).await
            }
        }
    }

    /// HTTP Range Read (or file seek read) for zero-waste partial cold segment fetching.
    pub async fn get_range(&self, key: &str, start: u64, len: u64) -> Result<Vec<u8>> {
        if len == 0 {
            return Ok(Vec::new());
        }
        let end = start
            .checked_add(len - 1)
            .ok_or_else(|| RsError::IllegalArgument("range read offset overflow".into()))?;
        match &self.backend {
            ObjectStoreBackend::Fs { root } => {
                use std::io::{Read, Seek, SeekFrom};
                let p = resolve_safe_fs_path(root, key)?;
                let mut f = std::fs::File::open(p)?;
                f.seek(SeekFrom::Start(start))?;
                let len_usize = usize::try_from(len)
                    .map_err(|_| RsError::IllegalArgument("range length exceeds usize".into()))?;
                let mut buf = vec![0u8; len_usize];
                f.read_exact(&mut buf)?;
                Ok(buf)
            }
            ObjectStoreBackend::S3 { cfg, client } => {
                s3_signed_request(client, cfg, "GET", key, None, Some((start, end))).await
            }
        }
    }

    pub async fn delete(&self, key: &str) -> Result<()> {
        match &self.backend {
            ObjectStoreBackend::Fs { root } => {
                let p = resolve_safe_fs_path(root, key)?;
                if p.exists() {
                    let _ = std::fs::remove_file(p);
                }
                Ok(())
            }
            ObjectStoreBackend::S3 { cfg, client } => {
                let _ = s3_signed_request(client, cfg, "DELETE", key, None, None).await;
                Ok(())
            }
        }
    }
}

/// Complete AWS Signature Version 4 request signer for S3 / MinIO / OSS / COS compatibility.
async fn s3_signed_request(
    client: &reqwest::Client,
    cfg: &S3Config,
    method: &str,
    key: &str,
    body: Option<Vec<u8>>,
    range: Option<(u64, u64)>,
) -> Result<Vec<u8>> {
    let clean_key = key.trim_start_matches('/');
    let full_key = if cfg.prefix.is_empty() {
        clean_key.to_string()
    } else {
        format!("{}/{}", cfg.prefix, clean_key)
    };
    let ep_trimmed = cfg.endpoint.trim_end_matches('/');
    let (scheme_is_https, after_scheme) = if let Some(r) = ep_trimmed.strip_prefix("https://").or_else(|| ep_trimmed.strip_prefix("HTTPS://")) {
        (true, r)
    } else if let Some(r) = ep_trimmed.strip_prefix("http://").or_else(|| ep_trimmed.strip_prefix("HTTP://")) {
        (false, r)
    } else {
        (true, ep_trimmed)
    };
    let (raw_host, ep_path) = match after_scheme.split_once('/') {
        Some((h, p)) => (h, format!("/{}", p.trim_matches('/'))),
        None => (after_scheme, String::new()),
    };
    let host = if scheme_is_https {
        raw_host.strip_suffix(":443").unwrap_or(raw_host)
    } else {
        raw_host.strip_suffix(":80").unwrap_or(raw_host)
    };
    let object_uri = encode_s3_uri_path(&format!("/{}/{}", cfg.bucket, full_key));
    let canonical_uri = if ep_path.is_empty() {
        object_uri.clone()
    } else {
        format!("{ep_path}{object_uri}")
    };
    let url = format!("{}{}", ep_trimmed, object_uri);

    let payload = body.unwrap_or_default();
    let payload_hash = hex::encode(Sha256::digest(&payload));

    let now = Utc::now();
    let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
    let date_stamp = now.format("%Y%m%d").to_string();

    let canonical_headers = format!(
        "host:{host}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date}\n"
    );
    let signed_headers = "host;x-amz-content-sha256;x-amz-date";
    let canonical_request = format!(
        "{method}\n{canonical_uri}\n\n{canonical_headers}\n{signed_headers}\n{payload_hash}"
    );

    let credential_scope = format!("{date_stamp}/{}/s3/aws4_request", cfg.region);
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{credential_scope}\n{}",
        hex::encode(Sha256::digest(canonical_request.as_bytes()))
    );

    let k_date = hmac_sha256(format!("AWS4{}", cfg.secret_key).as_bytes(), date_stamp.as_bytes());
    let k_region = hmac_sha256(&k_date, cfg.region.as_bytes());
    let k_service = hmac_sha256(&k_region, b"s3");
    let k_signing = hmac_sha256(&k_service, b"aws4_request");
    let signature = hex::encode(hmac_sha256(&k_signing, string_to_sign.as_bytes()));

    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={}/{credential_scope}, SignedHeaders={signed_headers}, Signature={signature}",
        cfg.access_key
    );

    let mut req = match method {
        "PUT" => client.put(&url).body(payload),
        "DELETE" => client.delete(&url),
        _ => client.get(&url),
    };
    req = req
        .header("x-amz-date", &amz_date)
        .header("x-amz-content-sha256", &payload_hash)
        .header("Authorization", authorization);
    if let Some((s, e)) = range {
        req = req.header("Range", format!("bytes={s}-{e}"));
    }

    let resp = req
        .send()
        .await
        .map_err(|e| RsError::Internal(format!("s3 {method} request failed: {e}")))?;
    let code = resp.status();
    if !code.is_success() {
        // Do not echo raw remote response bodies back to callers (prevents SSRF response reflection).
        return Err(RsError::Internal(format!(
            "s3 {method} object [{full_key}] failed with HTTP {code}"
        )));
    }
    let bytes = resp
        .bytes()
        .await
        .map(|b| b.to_vec())
        .map_err(|e| RsError::Internal(format!("s3 read body error: {e}")))?;
    if let Some((s, e)) = range {
        let expected_len = (e - s + 1) as usize;
        if code == reqwest::StatusCode::OK && bytes.len() > expected_len {
            let start_u = s as usize;
            let end_u = start_u.saturating_add(expected_len);
            if end_u <= bytes.len() {
                return Ok(bytes[start_u..end_u].to_vec());
            }
            return Err(RsError::CorruptData(
                "s3 range response out of bounds".into(),
            ));
        }
    }
    Ok(bytes)
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = HmacSha256::new_from_slice(key).expect("hmac");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

fn sha256_hex(data: &[u8]) -> String {
    let digest = Sha256::digest(data);
    let mut s = String::with_capacity(digest.len() * 2);
    for b in digest {
        use std::fmt::Write;
        let _ = write!(&mut s, "{b:02x}");
    }
    s
}

fn cache_key_filename(key: &str) -> String {
    format!("{}.cache", sha256_hex(key.as_bytes()))
}

static TMP_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

/// Bounded local NVMe block cache for Cold Tier segments fetched on-demand via Range Read.
pub struct ColdSegmentCache {
    cache_dir: PathBuf,
    max_bytes: u64,
    state: Mutex<ColdCacheState>,
}

struct ColdCacheState {
    used_bytes: u64,
    order: VecDeque<(String, u64)>,
    entries: BTreeMap<String, PathBuf>,
    hits: u64,
    misses: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColdCacheStats {
    pub used_bytes: u64,
    pub max_bytes: u64,
    pub cached_segments: usize,
    pub hits: u64,
    pub misses: u64,
}

impl ColdSegmentCache {
    pub fn open(cache_dir: PathBuf, max_bytes: u64) -> Result<Arc<Self>> {
        std::fs::create_dir_all(&cache_dir)?;
        let max_bytes = max_bytes.max(16 * 1024 * 1024);

        let mut existing: Vec<(std::time::SystemTime, String, PathBuf, u64)> = Vec::new();
        if let Ok(rd) = std::fs::read_dir(&cache_dir) {
            for ent in rd.flatten() {
                let p = ent.path();
                let Some(name) = p.file_name().and_then(|n| n.to_str()).map(|s| s.to_string())
                else {
                    continue;
                };
                if name.ends_with(".tmp") {
                    let _ = std::fs::remove_file(&p);
                    continue;
                }
                if !name.ends_with(".cache") {
                    continue;
                }
                if let Ok(meta) = ent.metadata() {
                    if meta.is_file() {
                        let mtime = meta.modified().unwrap_or(std::time::UNIX_EPOCH);
                        existing.push((mtime, name, p, meta.len()));
                    }
                }
            }
        }
        existing.sort_by_key(|(mtime, _, _, _)| *mtime);

        let mut state = ColdCacheState {
            used_bytes: 0,
            order: VecDeque::new(),
            entries: BTreeMap::new(),
            hits: 0,
            misses: 0,
        };
        for (_, name, path, sz) in existing {
            state.used_bytes = state.used_bytes.saturating_add(sz);
            state.order.push_back((name.clone(), sz));
            state.entries.insert(name, path);
        }
        while state.used_bytes > max_bytes {
            let Some((old_name, old_sz)) = state.order.pop_front() else {
                break;
            };
            if let Some(old_p) = state.entries.remove(&old_name) {
                let _ = std::fs::remove_file(old_p);
            }
            state.used_bytes = state.used_bytes.saturating_sub(old_sz);
        }

        Ok(Arc::new(Self {
            cache_dir,
            max_bytes,
            state: Mutex::new(state),
        }))
    }

    /// Synchronous cache lookup/fetch helper for `ObjectStoreBackend::Fs` (avoids nested runtime blocking).
    pub fn fetch_or_get_fs_sync(&self, root: &std::path::Path, key: &str) -> Result<PathBuf> {
        let src_path = resolve_safe_fs_path(root, key)?;
        let cache_name = cache_key_filename(key);
        {
            let mut st = self.state.lock();
            if let Some(p) = st.entries.get(&cache_name).cloned() {
                if p.exists() {
                    st.hits += 1;
                    return Ok(p);
                }
            }
            st.misses += 1;
        }
        let data = std::fs::read(&src_path)?;
        self.insert_cached_bytes(&cache_name, &data)
    }

    fn insert_cached_bytes(&self, cache_name: &str, data: &[u8]) -> Result<PathBuf> {
        use std::io::Write;
        let sz = data.len() as u64;
        let local_path = self.cache_dir.join(cache_name);
        let seq = TMP_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let tmp_path = self
            .cache_dir
            .join(format!("{cache_name}.{}.{seq}.tmp", std::process::id()));
        {
            let mut f = std::fs::OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&tmp_path)?;
            f.write_all(data)?;
            f.sync_all()?;
        }

        let mut st = self.state.lock();
        if st.entries.contains_key(cache_name) {
            let mut removed_sz = 0u64;
            st.order.retain(|(k, s)| {
                if k == cache_name {
                    removed_sz = removed_sz.saturating_add(*s);
                    false
                } else {
                    true
                }
            });
            st.used_bytes = st.used_bytes.saturating_sub(removed_sz);
        }
        while st.used_bytes.saturating_add(sz) > self.max_bytes {
            let Some((old_k, old_sz)) = st.order.pop_front() else {
                break;
            };
            if old_k == cache_name {
                continue;
            }
            if let Some(old_p) = st.entries.remove(&old_k) {
                let _ = std::fs::remove_file(old_p);
            }
            st.used_bytes = st.used_bytes.saturating_sub(old_sz);
        }
        if let Err(e) = std::fs::rename(&tmp_path, &local_path) {
            let _ = std::fs::remove_file(&tmp_path);
            return Err(RsError::from(e));
        }
        st.used_bytes = st.used_bytes.saturating_add(sz);
        st.order.push_back((cache_name.to_string(), sz));
        st.entries.insert(cache_name.to_string(), local_path.clone());
        Ok(local_path)
    }

    /// Fetches a cold object (or byte range) from `ObjectStore`, caching locally up to `max_bytes`.
    pub async fn fetch_or_get(
        &self,
        store: &ObjectStore,
        key: &str,
    ) -> Result<PathBuf> {
        let cache_name = cache_key_filename(key);
        {
            let mut st = self.state.lock();
            if let Some(p) = st.entries.get(&cache_name).cloned() {
                if p.exists() {
                    st.hits += 1;
                    return Ok(p);
                }
            }
            st.misses += 1;
        }

        let data = store.get(key).await?;
        self.insert_cached_bytes(&cache_name, &data)
    }

    pub fn stats(&self) -> ColdCacheStats {
        let st = self.state.lock();
        ColdCacheStats {
            used_bytes: st.used_bytes,
            max_bytes: self.max_bytes,
            cached_segments: st.entries.len(),
            hits: st.hits,
            misses: st.misses,
        }
    }
}

/// Transparent cold-tier segment fetcher bridging `rs-storage::Shard` with `ObjectStore` + `ColdSegmentCache`.
pub struct ColdStoreFetcher {
    store: ObjectStore,
    cache: Arc<ColdSegmentCache>,
    rt: tokio::runtime::Handle,
}

impl ColdStoreFetcher {
    pub fn new(store: ObjectStore, cache: Arc<ColdSegmentCache>, rt: tokio::runtime::Handle) -> Arc<Self> {
        Arc::new(Self { store, cache, rt })
    }
}

impl rs_storage::ColdSegmentFetcher for ColdStoreFetcher {
    fn fetch_segment(&self, object_key: &str) -> Result<Vec<u8>> {
        match &self.store.backend {
            ObjectStoreBackend::Fs { root } => {
                let p = self.cache.fetch_or_get_fs_sync(root, object_key)?;
                std::fs::read(&p).map_err(RsError::from)
            }
            ObjectStoreBackend::S3 { .. } => {
                let p = match tokio::runtime::Handle::try_current() {
                    Ok(h) if h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
                        tokio::task::block_in_place(|| {
                            self.rt
                                .block_on(self.cache.fetch_or_get(&self.store, object_key))
                        })?
                    }
                    Ok(_) => {
                        let store = self.store.clone();
                        let cache = self.cache.clone();
                        let key = object_key.to_string();
                        std::thread::spawn(move || -> Result<PathBuf> {
                            let rt = tokio::runtime::Builder::new_current_thread()
                                .enable_all()
                                .build()
                                .map_err(|e| RsError::Internal(e.to_string()))?;
                            rt.block_on(cache.fetch_or_get(&store, &key))
                        })
                        .join()
                        .map_err(|_| RsError::Internal("cold fetch thread panicked".into()))??
                    }
                    Err(_) => self
                        .rt
                        .block_on(self.cache.fetch_or_get(&self.store, object_key))?,
                };
                std::fs::read(&p).map_err(RsError::from)
            }
        }
    }
}

/// Archives immutable local `.rseg` segments of a shard into Cold Object Storage AND offloads them
/// from local hot disk (`Shard::offload_segment_to_cold`), keeping them 100% transparently searchable!
pub async fn archive_and_offload_shard_segments(
    store: &ObjectStore,
    index_name: &str,
    shard: &Arc<rs_storage::Shard>,
) -> Result<usize> {
    let _ = shard.refresh();
    // Use hot_segments_snapshot() so already-cold segments are NEVER re-hydrated on ILM ticks.
    let segments = shard.hot_segments_snapshot();
    let mut offloaded = 0usize;
    for seg in segments.iter() {
        if seg
            .is_cold_archived
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            continue;
        }
        if !seg.path.exists() {
            continue;
        }
        let raw = std::fs::read(&seg.path)?;
        let content_tag = &sha256_hex(&raw)[..16];
        let key = format!(
            "cold/{index_name}/shard_{}/seg_{:016x}_{content_tag}.rseg",
            shard.shard_id, seg.segment_id
        );
        store.put(&key, raw).await?;
        let zm_key = format!(
            "cold/{index_name}/shard_{}/seg_{:016x}_{content_tag}.zonemap.json",
            shard.shard_id, seg.segment_id
        );
        store.put(&zm_key, serde_json::to_vec(&seg.zonemap)?).await?;
        shard.offload_segment_to_cold(seg.segment_id, key)?;
        offloaded += 1;
    }
    Ok(offloaded)
}

/// Archives all immutable `.rseg` segments of a shard into Cold Object Storage, keeping local ZoneMap summaries.
pub async fn archive_shard_segments_to_cold(
    store: &ObjectStore,
    index_name: &str,
    shard_id: u32,
    segments: &[Arc<rs_storage::SegmentReader>],
) -> Result<usize> {
    let mut uploaded = 0usize;
    for seg in segments {
        if seg
            .is_cold_archived
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            continue;
        }
        let raw = std::fs::read(&seg.path)?;
        let content_tag = &sha256_hex(&raw)[..16];
        let key = format!(
            "cold/{index_name}/shard_{shard_id}/seg_{:016x}_{content_tag}.rseg",
            seg.segment_id
        );
        store.put(&key, raw).await?;
        // Persist lightweight ZoneMap summary alongside object
        let zm_key = format!(
            "cold/{index_name}/shard_{shard_id}/seg_{:016x}_{content_tag}.zonemap.json",
            seg.segment_id
        );
        store.put(&zm_key, serde_json::to_vec(&seg.zonemap)?).await?;
        seg.is_cold_archived
            .store(true, std::sync::atomic::Ordering::Relaxed);
        uploaded += 1;
    }
    Ok(uploaded)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[tokio::test]
    async fn test_fs_object_store_range_read_and_cold_cache() {
        let store_dir = tempdir().unwrap();
        let cache_dir = tempdir().unwrap();
        let uri = format!("fs://{}", store_dir.path().display());
        let store = ObjectStore::from_uri(&uri, None, None, None, None).unwrap();

        let payload = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ".to_vec();
        store.put("cold/logs/seg_1.rseg", payload.clone()).await.unwrap();

        // Range read test (zero-waste partial read)
        let slice = store.get_range("cold/logs/seg_1.rseg", 10, 6).await.unwrap();
        assert_eq!(&slice, b"ABCDEF");

        // Cache hit/miss verification
        let cache = ColdSegmentCache::open(cache_dir.path().to_path_buf(), 16 * 1024 * 1024).unwrap();
        let p1 = cache.fetch_or_get(&store, "cold/logs/seg_1.rseg").await.unwrap();
        let p2 = cache.fetch_or_get(&store, "cold/logs/seg_1.rseg").await.unwrap();
        assert_eq!(p1, p2);
        assert_eq!(std::fs::read(&p1).unwrap(), payload);
        let st = cache.stats();
        assert_eq!(st.misses, 1);
        assert_eq!(st.hits, 1);
    }

    #[tokio::test]
    async fn test_fs_object_store_blocks_path_traversal_and_s3_ssrf_and_redacts_debug() {
        let dir = tempdir().unwrap();
        let store = ObjectStore::from_uri(
            &format!("fs://{}", dir.path().display()),
            None,
            None,
            None,
            None,
        )
        .unwrap();

        assert!(store.put("../escape.txt", b"pwn".to_vec()).await.is_err());
        assert!(store.get("../../etc/passwd").await.is_err());
        assert!(store.put("/tmp/rs_escape_test.txt", b"pwn".to_vec()).await.is_err());
        assert!(store.delete("../escape.txt").await.is_err());

        let ssrf = ObjectStore::from_uri(
            "s3://bucket/prefix",
            Some("http://169.254.169.254/latest/meta-data"),
            Some("us-east-1"),
            Some("ak"),
            Some("super-secret-key-value"),
        );
        assert!(ssrf.is_err());

        let cfg = S3Config {
            endpoint: "https://s3.us-east-1.amazonaws.com".into(),
            bucket: "b".into(),
            prefix: String::new(),
            region: "us-east-1".into(),
            access_key: "AKIA123".into(),
            secret_key: "TOP_SECRET_VALUE".into(),
        };
        let dbg = format!("{cfg:?}");
        assert!(!dbg.contains("TOP_SECRET_VALUE"));
    }

    struct CountingFetcher {
        fetches: std::sync::atomic::AtomicUsize,
        store: ObjectStore,
        cache: Arc<ColdSegmentCache>,
    }

    impl rs_storage::ColdSegmentFetcher for CountingFetcher {
        fn fetch_segment(&self, object_key: &str) -> Result<Vec<u8>> {
            self.fetches
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            match &self.store.backend {
                ObjectStoreBackend::Fs { root } => {
                    let p = self.cache.fetch_or_get_fs_sync(root, object_key)?;
                    std::fs::read(&p).map_err(RsError::from)
                }
                _ => unreachable!(),
            }
        }
    }

    #[tokio::test]
    async fn test_cold_cache_collision_restart_accounting_and_no_cold_reload_loop() {
        let store_dir = tempdir().unwrap();
        let cache_dir = tempdir().unwrap();
        let store = ObjectStore::from_uri(
            &format!("fs://{}", store_dir.path().display()),
            None,
            None,
            None,
            None,
        )
        .unwrap();

        // 1. Distinct keys that share the same naive '/' -> '_' replacement must not collide.
        store.put("a/b_c", b"payload-one".to_vec()).await.unwrap();
        store.put("a_b/c", b"payload-two".to_vec()).await.unwrap();
        let cache = ColdSegmentCache::open(cache_dir.path().to_path_buf(), 16 * 1024 * 1024).unwrap();
        let p1 = cache.fetch_or_get(&store, "a/b_c").await.unwrap();
        let p2 = cache.fetch_or_get(&store, "a_b/c").await.unwrap();
        assert_ne!(p1, p2, "keys with different slash/underscore placement must not collide");
        assert_eq!(std::fs::read(&p1).unwrap(), b"payload-one");
        assert_eq!(std::fs::read(&p2).unwrap(), b"payload-two");

        // 2. fetch_or_get_fs_sync must reject path traversal.
        assert!(cache.fetch_or_get_fs_sync(store_dir.path(), "../escape").is_err());

        // 3. Reopening ColdSegmentCache must account for existing files on disk and serve warm hits.
        drop(cache);
        let reopened =
            ColdSegmentCache::open(cache_dir.path().to_path_buf(), 16 * 1024 * 1024).unwrap();
        assert_eq!(reopened.stats().cached_segments, 2);
        assert_eq!(
            reopened.stats().used_bytes,
            (b"payload-one".len() + b"payload-two".len()) as u64
        );
        let p1_again = reopened.fetch_or_get(&store, "a/b_c").await.unwrap();
        assert_eq!(std::fs::read(&p1_again).unwrap(), b"payload-one");
        assert_eq!(reopened.stats().hits, 1);
        assert_eq!(reopened.stats().misses, 0);

        // 4. Repeated archive_and_offload_shard_segments must NOT re-hydrate already-cold segments.
        let shard_dir_a = tempdir().unwrap();
        let shard_dir_b = tempdir().unwrap();
        let fetcher = Arc::new(CountingFetcher {
            fetches: std::sync::atomic::AtomicUsize::new(0),
            store: store.clone(),
            cache: reopened.clone(),
        });
        let engine_a = rs_storage::StorageEngine::open(rs_common::NodeConfig {
            data_dir: shard_dir_a.path().to_path_buf(),
            ..rs_common::NodeConfig::default()
        })
        .unwrap();
        engine_a.set_cold_fetcher(fetcher.clone());
        let h_a = engine_a.create_index("logs", None, None, None).unwrap();
        engine_a
            .index_doc(
                "logs",
                "1".into(),
                br#"{"msg":"node-a-doc"}"#.to_vec(),
                None,
                rs_storage::WriteOpType::Index,
                None,
                None,
                true,
            )
            .unwrap();
        let off1 = archive_and_offload_shard_segments(&store, "logs", &h_a.shards[0])
            .await
            .unwrap();
        assert_eq!(off1, 1);
        // Second ILM tick must not call ColdSegmentFetcher to re-hydrate cold segments!
        let off2 = archive_and_offload_shard_segments(&store, "logs", &h_a.shards[0])
            .await
            .unwrap();
        assert_eq!(off2, 0);
        assert_eq!(
            fetcher.fetches.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "second archive tick must not re-hydrate already-cold segments"
        );

        // 5. Another node archiving a different segment with the same segment_id must not clobber node A.
        let engine_b = rs_storage::StorageEngine::open(rs_common::NodeConfig {
            data_dir: shard_dir_b.path().to_path_buf(),
            ..rs_common::NodeConfig::default()
        })
        .unwrap();
        engine_b.set_cold_fetcher(fetcher.clone());
        let h_b = engine_b.create_index("logs", None, None, None).unwrap();
        engine_b
            .index_doc(
                "logs",
                "2".into(),
                br#"{"msg":"node-b-doc"}"#.to_vec(),
                None,
                rs_storage::WriteOpType::Index,
                None,
                None,
                true,
            )
            .unwrap();
        let off_b = archive_and_offload_shard_segments(&store, "logs", &h_b.shards[0])
            .await
            .unwrap();
        assert_eq!(off_b, 1);

        // Node A's cold segment must still return node-a-doc when queried/read!
        let doc_a = h_a.shards[0]
            .get_doc("1")
            .unwrap()
            .expect("node A doc must survive");
        assert!(String::from_utf8_lossy(&doc_a.source).contains("node-a-doc"));
    }
}

#[cfg(test)]
#[path = "cold_store_tests.rs"]
mod cold_store_tests;
