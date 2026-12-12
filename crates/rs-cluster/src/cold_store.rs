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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct S3Config {
    pub endpoint: String,
    pub bucket: String,
    pub prefix: String,
    pub region: String,
    pub access_key: String,
    pub secret_key: String,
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
            let cfg = S3Config {
                endpoint: ep,
                bucket,
                prefix,
                region: region.unwrap_or("us-east-1").to_string(),
                access_key: access_key.unwrap_or_default().to_string(),
                secret_key: secret_key.unwrap_or_default().to_string(),
            };
            let client = reqwest::Client::builder()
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
                let p = root.join(key);
                if let Some(parent) = p.parent() {
                    std::fs::create_dir_all(parent)?;
                }
                let tmp = p.with_extension("tmp");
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
                let p = root.join(key);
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
        match &self.backend {
            ObjectStoreBackend::Fs { root } => {
                use std::io::{Read, Seek, SeekFrom};
                let mut f = std::fs::File::open(root.join(key))?;
                f.seek(SeekFrom::Start(start))?;
                let mut buf = vec![0u8; len as usize];
                f.read_exact(&mut buf)?;
                Ok(buf)
            }
            ObjectStoreBackend::S3 { cfg, client } => {
                let end = start + len - 1;
                s3_signed_request(client, cfg, "GET", key, None, Some((start, end))).await
            }
        }
    }

    pub async fn delete(&self, key: &str) -> Result<()> {
        match &self.backend {
            ObjectStoreBackend::Fs { root } => {
                let p = root.join(key);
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
    let canonical_uri = format!("/{}/{}", cfg.bucket, full_key);
    let url = format!("{}{}", cfg.endpoint, canonical_uri);

    let payload = body.unwrap_or_default();
    let payload_hash = hex::encode(Sha256::digest(&payload));

    let now = Utc::now();
    let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
    let date_stamp = now.format("%Y%m%d").to_string();

    let host = cfg
        .endpoint
        .trim_start_matches("https://")
        .trim_start_matches("http://")
        .split('/')
        .next()
        .unwrap_or("localhost");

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
        .map_err(|e| RsError::Internal(format!("s3 {method} {url} failed: {e}")))?;
    if !resp.status().is_success() {
        let code = resp.status();
        let txt = resp.text().await.unwrap_or_default();
        return Err(RsError::Internal(format!("s3 {method} {url} returned {code}: {txt}")));
    }
    resp.bytes()
        .await
        .map(|b| b.to_vec())
        .map_err(|e| RsError::Internal(format!("s3 read body error: {e}")))
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = HmacSha256::new_from_slice(key).expect("hmac");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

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
        Ok(Arc::new(Self {
            cache_dir,
            max_bytes: max_bytes.max(16 * 1024 * 1024),
            state: Mutex::new(ColdCacheState {
                used_bytes: 0,
                order: VecDeque::new(),
                entries: BTreeMap::new(),
                hits: 0,
                misses: 0,
            }),
        }))
    }

    /// Synchronous cache lookup/fetch helper for `ObjectStoreBackend::Fs` (avoids nested runtime blocking).
    pub fn fetch_or_get_fs_sync(&self, root: &std::path::Path, key: &str) -> Result<PathBuf> {
        {
            let mut st = self.state.lock();
            if let Some(p) = st.entries.get(key).cloned() {
                if p.exists() {
                    st.hits += 1;
                    return Ok(p);
                }
            }
            st.misses += 1;
        }
        let data = std::fs::read(root.join(key))?;
        self.insert_cached_bytes(key, &data)
    }

    fn insert_cached_bytes(&self, key: &str, data: &[u8]) -> Result<PathBuf> {
        let sz = data.len() as u64;
        let safe_name = key.replace('/', "_");
        let local_path = self.cache_dir.join(safe_name);
        std::fs::write(&local_path, data)?;

        let mut st = self.state.lock();
        while st.used_bytes + sz > self.max_bytes {
            let Some((old_k, old_sz)) = st.order.pop_front() else {
                break;
            };
            if let Some(old_p) = st.entries.remove(&old_k) {
                let _ = std::fs::remove_file(old_p);
            }
            st.used_bytes = st.used_bytes.saturating_sub(old_sz);
        }
        st.used_bytes += sz;
        st.order.push_back((key.to_string(), sz));
        st.entries.insert(key.to_string(), local_path.clone());
        Ok(local_path)
    }

    /// Fetches a cold object (or byte range) from `ObjectStore`, caching locally up to `max_bytes`.
    pub async fn fetch_or_get(
        &self,
        store: &ObjectStore,
        key: &str,
    ) -> Result<PathBuf> {
        {
            let mut st = self.state.lock();
            if let Some(p) = st.entries.get(key).cloned() {
                if p.exists() {
                    st.hits += 1;
                    return Ok(p);
                }
            }
            st.misses += 1;
        }

        let data = store.get(key).await?;
        self.insert_cached_bytes(key, &data)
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
                let p = if tokio::runtime::Handle::try_current().is_ok() {
                    tokio::task::block_in_place(|| {
                        self.rt.block_on(self.cache.fetch_or_get(&self.store, object_key))
                    })?
                } else {
                    self.rt.block_on(self.cache.fetch_or_get(&self.store, object_key))?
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
    let segments = shard.segments_snapshot();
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
        let key = format!(
            "cold/{index_name}/shard_{}/seg_{:016x}.rseg",
            shard.shard_id, seg.segment_id
        );
        store.put(&key, raw).await?;
        let zm_key = format!(
            "cold/{index_name}/shard_{}/seg_{:016x}.zonemap.json",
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
        let key = format!(
            "cold/{index_name}/shard_{shard_id}/seg_{:016x}.rseg",
            seg.segment_id
        );
        store.put(&key, raw).await?;
        // Persist lightweight ZoneMap summary alongside object
        let zm_key = format!(
            "cold/{index_name}/shard_{shard_id}/seg_{:016x}.zonemap.json",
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
}
