use clap::{Parser, Subcommand};
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Debug, Parser)]
#[command(name = "rsctl", version, about = "RustSearch operational CLI, benchmark suite & live ES migrator")]
struct Cli {
    #[arg(long, default_value = "http://127.0.0.1:9200")]
    url: String,

    /// Optional Authorization header value (e.g. "Basic ..." or "ApiKey ..."; falls back to RSCTL_AUTH)
    #[arg(long)]
    auth: Option<String>,

    /// Allow insecure TLS connections (skip certificate verification; disabled by default)
    #[arg(long, default_value_t = false)]
    insecure: bool,

    #[command(subcommand)]
    cmd: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Inspect node handshake, ES protocol headers, and cluster health
    Health,
    /// Run standardized concurrent bulk indexing + full-text + columnar aggregation benchmark
    Bench {
        #[arg(long, default_value = "bench-logs")]
        index: String,
        #[arg(long, default_value_t = 50_000)]
        docs: usize,
        #[arg(long, default_value_t = 5_000)]
        batch: usize,
        #[arg(long, default_value_t = 4)]
        shards: u32,
        #[arg(long, default_value_t = 4)]
        concurrency: usize,
        #[arg(long, default_value_t = 100)]
        queries: usize,
    },
    /// High-speed live migration from an existing Elasticsearch 7.x/8.x or RustSearch cluster
    Migrate {
        /// Source ES/RustSearch URL (e.g. http://old-es:9200)
        #[arg(long)]
        source: String,
        /// Target RustSearch URL (e.g. http://127.0.0.1:9200)
        #[arg(long)]
        target: String,
        /// Source index name
        #[arg(long)]
        index: String,
        /// Optional target index name (defaults to source index name)
        #[arg(long)]
        target_index: Option<String>,
        /// Optional source Authorization header (falls back to RSCTL_SOURCE_AUTH)
        #[arg(long)]
        source_auth: Option<String>,
        /// Optional target Authorization header (falls back to RSCTL_TARGET_AUTH)
        #[arg(long)]
        target_auth: Option<String>,
        /// Batch size per scroll/bulk page
        #[arg(long, default_value_t = 2_000)]
        batch: usize,
        /// Verify document counts and sampled document parity after migration
        #[arg(long, default_value_t = true)]
        verify: bool,
    },
}

fn resolve_auth(cli_val: Option<String>, env_key: &str) -> Option<String> {
    cli_val.or_else(|| {
        std::env::var(env_key)
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
    })
}

fn encode_path_segment(seg: &str) -> String {
    let mut out = String::with_capacity(seg.len());
    for &b in seg.as_bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            use std::fmt::Write;
            let _ = write!(&mut out, "%{b:02X}");
        }
    }
    out
}

fn format_bulk_index_meta_line(index: &str, id: &str) -> anyhow::Result<String> {
    let mut s = serde_json::to_string(&json!({
        "index": { "_index": index, "_id": id }
    }))?;
    s.push('\n');
    Ok(s)
}

fn validate_bench_params(batch: usize, shards: u32) -> anyhow::Result<()> {
    if batch == 0 {
        anyhow::bail!("--batch must be >= 1");
    }
    if shards == 0 {
        anyhow::bail!("--shards must be >= 1");
    }
    Ok(())
}

fn compute_latency_percentiles(lats: &mut [f64]) -> Option<(f64, f64)> {
    if lats.is_empty() {
        return None;
    }
    lats.sort_by(|a, b| a.total_cmp(b));
    let p50 = lats[lats.len() / 2];
    let p99 = lats[((lats.len() - 1) * 99) / 100];
    Some((p50, p99))
}

fn check_bulk_response_for_errors(body: &Value) -> anyhow::Result<()> {
    if body.get("errors").and_then(|v| v.as_bool()) == Some(true) {
        let first_err = body
            .get("items")
            .and_then(|v| v.as_array())
            .and_then(|items| {
                items.iter().find_map(|item| {
                    item.as_object().and_then(|m| {
                        m.values()
                            .find_map(|entry| entry.get("error").map(|e| e.to_string()))
                    })
                })
            })
            .unwrap_or_else(|| "unknown bulk item error".into());
        anyhow::bail!("bulk request reported item errors: {first_err}");
    }
    Ok(())
}

async fn ensure_json_ok(resp: reqwest::Response, context: &str) -> anyhow::Result<Value> {
    let status = resp.status();
    if !status.is_success() {
        let txt = resp.text().await.unwrap_or_default();
        anyhow::bail!("{context} failed with HTTP {status}: {txt}");
    }
    Ok(resp.json().await?)
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let auth = resolve_auth(cli.auth, "RSCTL_AUTH");
    let client = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(300))
        .danger_accept_invalid_certs(cli.insecure)
        .build()?;
    let base = cli.url.trim_end_matches('/');

    match cli.cmd {
        Command::Health => {
            let mut req = client
                .get(format!("{base}/"))
                .header("Accept", "application/vnd.elasticsearch+json; compatible-with=8");
            if let Some(a) = &auth {
                req = req.header("Authorization", a);
            }
            let resp = req.send().await?;
            let product = resp
                .headers()
                .get("x-elastic-product")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("<missing>")
                .to_string();
            let ctype = resp
                .headers()
                .get("content-type")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_string();
            let info = ensure_json_ok(resp, "GET /").await?;
            let mut hreq = client.get(format!("{base}/_cluster/health"));
            if let Some(a) = &auth {
                hreq = hreq.header("Authorization", a);
            }
            let health = ensure_json_ok(hreq.send().await?, "GET /_cluster/health").await?;

            println!("X-Elastic-Product: {product}");
            println!("Content-Type:      {ctype}");
            println!("Node Info:         {}", serde_json::to_string_pretty(&info)?);
            println!("Cluster Health:    {}", serde_json::to_string_pretty(&health)?);
        }
        Command::Bench {
            index,
            docs,
            batch,
            shards,
            concurrency,
            queries,
        } => {
            validate_bench_params(batch, shards)?;
            let enc_index = encode_path_segment(&index);
            println!(
                "==> Preparing benchmark index [{index}] (shards={shards}, docs={docs}, batch={batch}, concurrency={concurrency})"
            );
            let mut del = client.delete(format!("{base}/{enc_index}"));
            if let Some(a) = &auth {
                del = del.header("Authorization", a);
            }
            let _ = del.send().await;

            let mut cre = client.put(format!("{base}/{enc_index}")).json(&json!({
                "settings": { "number_of_shards": shards, "number_of_replicas": 0 },
                "mappings": {
                    "properties": {
                        "@timestamp": { "type": "date" },
                        "service": { "type": "keyword" },
                        "region": { "type": "keyword" },
                        "status": { "type": "long" },
                        "latency_ms": { "type": "double" },
                        "message": { "type": "text" }
                    }
                }
            }));
            if let Some(a) = &auth {
                cre = cre.header("Authorization", a);
            }
            let create_resp = cre.send().await?;
            if !create_resp.status().is_success() {
                anyhow::bail!("create index failed: {}", create_resp.text().await?);
            }

            let base_ts = chrono::Utc::now().timestamp_millis() - 30 * 86_400_000;
            let workers = concurrency.max(1);
            let per_worker = docs.div_ceil(workers);
            let bulk_start = Instant::now();
            let total_bytes = Arc::new(std::sync::atomic::AtomicUsize::new(0));

            let mut handles = Vec::new();
            for w in 0..workers {
                let start_id = w * per_worker;
                let end_id = ((w + 1) * per_worker).min(docs);
                if start_id >= end_id {
                    continue;
                }
                let cl = client.clone();
                let url = format!("{base}/_bulk");
                let idx = index.clone();
                let auth_w = auth.clone();
                let bytes_acc = total_bytes.clone();
                handles.push(tokio::spawn(async move {
                    let services = ["gateway", "order", "payment", "search", "inventory", "auth"];
                    let regions = ["cn-east", "cn-north", "us-west", "eu-central"];
                    let msgs = [
                        "request processed successfully within sla budget",
                        "upstream payment gateway timeout connection reset",
                        "vectorized columnar aggregation cache hit fast path",
                        "fulltext bm25 query executed on distributed shard",
                    ];
                    let mut cur = start_id;
                    while cur < end_id {
                        let n = batch.min(end_id - cur);
                        let mut ndjson = String::with_capacity(n * 220);
                        for i in 0..n {
                            let id = cur + i;
                            let ts = base_ts + ((id as i64 * 30 * 86_400_000) / (docs.max(1) as i64));
                            let status = if id % 20 == 0 { 500 } else { 200 };
                            let latency = if status == 500 {
                                420.5 + (id % 300) as f64
                            } else {
                                3.2 + (id % 40) as f64
                            };
                            ndjson.push_str(&format_bulk_index_meta_line(&idx, &format!("d{id}"))?);
                            ndjson.push_str(&format!(
                                "{{\"@timestamp\":{ts},\"service\":\"{}\",\"region\":\"{}\",\"status\":{status},\"latency_ms\":{latency:.1},\"message\":\"{} req_{id}\"}}\n",
                                services[id % services.len()],
                                regions[id % regions.len()],
                                msgs[id % msgs.len()]
                            ));
                        }
                        bytes_acc.fetch_add(ndjson.len(), std::sync::atomic::Ordering::Relaxed);
                        let mut req = cl
                            .post(&url)
                            .header("Content-Type", "application/x-ndjson")
                            .body(ndjson);
                        if let Some(a) = &auth_w {
                            req = req.header("Authorization", a);
                        }
                        let resp_val = ensure_json_ok(req.send().await?, "POST /_bulk").await?;
                        check_bulk_response_for_errors(&resp_val)?;
                        cur += n;
                    }
                    Ok::<_, anyhow::Error>(())
                }));
            }
            for h in handles {
                h.await??;
            }
            let mut ref_req = client.post(format!("{base}/{enc_index}/_refresh"));
            if let Some(a) = &auth {
                ref_req = ref_req.header("Authorization", a);
            }
            let _ = ensure_json_ok(ref_req.send().await?, "POST /_refresh").await?;

            let bulk_elapsed = bulk_start.elapsed().as_secs_f64().max(1e-6);
            let bytes = total_bytes.load(std::sync::atomic::Ordering::Relaxed);
            println!(
                "[Bulk Ingest] {docs} docs ({:.1} MB) in {:.2}s => {:.0} docs/s ({:.1} MB/s)",
                bytes as f64 / (1024.0 * 1024.0),
                bulk_elapsed,
                docs as f64 / bulk_elapsed,
                (bytes as f64 / (1024.0 * 1024.0)) / bulk_elapsed
            );

            if queries == 0 {
                return Ok(());
            }

            let workloads: Vec<(&str, Value)> = vec![
                (
                    "Full-Text BM25 Top-10 (BMW)",
                    json!({
                        "size": 10,
                        "track_total_hits": false,
                        "query": { "match": { "message": "timeout" } }
                    }),
                ),
                (
                    "Recent 1-Day Range + Filter (Block ZoneMap + FilterCache)",
                    json!({
                        "size": 10,
                        "query": {
                            "bool": {
                                "filter": [
                                    { "range": { "@timestamp": { "gte": chrono::Utc::now().timestamp_millis() - 86_400_000 } } },
                                    { "term": { "status": 500 } }
                                ]
                            }
                        }
                    }),
                ),
                (
                    "SIMD Columnar Terms + Stats + Percentiles (All Docs)",
                    json!({
                        "size": 0,
                        "aggs": {
                            "by_service": {
                                "terms": { "field": "service", "size": 10 },
                                "aggs": {
                                    "lat": { "stats": { "field": "latency_ms" } },
                                    "p99": { "percentiles": { "field": "latency_ms", "percents": [50.0, 99.0] } }
                                }
                            }
                        }
                    }),
                ),
            ];

            for (label, body) in workloads {
                let mut lats = Vec::with_capacity(queries);
                let w_start = Instant::now();
                let mut last_hits = 0u64;
                for _ in 0..queries {
                    let t0 = Instant::now();
                    let mut req = client
                        .post(format!("{base}/{enc_index}/_search"))
                        .json(&body);
                    if let Some(a) = &auth {
                        req = req.header("Authorization", a);
                    }
                    let r = ensure_json_ok(req.send().await?, "POST /_search").await?;
                    lats.push(t0.elapsed().as_secs_f64() * 1000.0);
                    last_hits = r["hits"]["total"]["value"].as_u64().unwrap_or(0);
                }
                if let Some((p50, p99)) = compute_latency_percentiles(&mut lats) {
                    let qps = queries as f64 / w_start.elapsed().as_secs_f64().max(1e-6);
                    println!(
                        "[{label}] hits={last_hits} | QPS={qps:.1} | p50={p50:.2}ms | p99={p99:.2}ms"
                    );
                }
            }
        }
        Command::Migrate {
            source,
            target,
            index,
            target_index,
            source_auth,
            target_auth,
            batch,
            verify,
        } => {
            if batch == 0 {
                anyhow::bail!("--batch must be >= 1");
            }
            let src = source.trim_end_matches('/');
            let dst = target.trim_end_matches('/');
            let dst_index = target_index.unwrap_or_else(|| index.clone());
            let enc_src_index = encode_path_segment(&index);
            let enc_dst_index = encode_path_segment(&dst_index);
            let src_auth = resolve_auth(source_auth, "RSCTL_SOURCE_AUTH");
            let dst_auth = resolve_auth(target_auth, "RSCTL_TARGET_AUTH");
            let start = Instant::now();

            println!("==> Migrating [{src}/{index}] -> [{dst}/{dst_index}] (batch={batch})");

            // 1. Copy mapping from source index
            let mut m_req = client.get(format!("{src}/{enc_src_index}/_mapping"));
            if let Some(a) = &src_auth {
                m_req = m_req.header("Authorization", a);
            }
            let mapping_resp = ensure_json_ok(m_req.send().await?, "GET source _mapping").await?;
            let mappings = mapping_resp
                .get(&index)
                .and_then(|v| v.get("mappings"))
                .cloned()
                .unwrap_or_else(|| json!({}));

            let mut c_req = client
                .put(format!("{dst}/{enc_dst_index}"))
                .json(&json!({ "mappings": mappings }));
            if let Some(a) = &dst_auth {
                c_req = c_req.header("Authorization", a);
            }
            let c_resp = c_req.send().await?;
            if !c_resp.status().is_success() && c_resp.status().as_u16() != 400 {
                anyhow::bail!(
                    "create target index failed with HTTP {}: {}",
                    c_resp.status(),
                    c_resp.text().await.unwrap_or_default()
                );
            }

            // 2. Stream source documents via ES Scroll API into target `_bulk`
            let mut init_req = client
                .post(format!("{src}/{enc_src_index}/_search?scroll=2m"))
                .json(&json!({ "size": batch, "query": { "match_all": {} } }));
            if let Some(a) = &src_auth {
                init_req = init_req.header("Authorization", a);
            }
            let mut page = ensure_json_ok(init_req.send().await?, "POST source scroll init").await?;
            let mut scroll_id = page
                .get("_scroll_id")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string());
            let mut migrated = 0usize;
            let mut sample_ids: Vec<(String, Value)> = Vec::new();

            loop {
                let hits = page
                    .get("hits")
                    .and_then(|h| h.get("hits"))
                    .and_then(|a| a.as_array())
                    .cloned()
                    .unwrap_or_default();
                if hits.is_empty() {
                    break;
                }
                let mut ndjson = String::with_capacity(hits.len() * 256);
                for h in &hits {
                    let id = h["_id"].as_str().unwrap_or_default();
                    let src_doc = &h["_source"];
                    if sample_ids.len() < 5 {
                        sample_ids.push((id.to_string(), src_doc.clone()));
                    }
                    ndjson.push_str(&format_bulk_index_meta_line(&dst_index, id)?);
                    ndjson.push_str(&serde_json::to_string(src_doc)?);
                    ndjson.push('\n');
                }

                let mut b_req = client
                    .post(format!("{dst}/_bulk"))
                    .header("Content-Type", "application/x-ndjson")
                    .body(ndjson);
                if let Some(a) = &dst_auth {
                    b_req = b_req.header("Authorization", a);
                }
                let b_val = ensure_json_ok(b_req.send().await?, "POST target _bulk").await?;
                check_bulk_response_for_errors(&b_val)?;
                migrated += hits.len();

                let Some(sid) = &scroll_id else {
                    break;
                };
                let mut next_req = client
                    .post(format!("{src}/_search/scroll"))
                    .json(&json!({ "scroll": "2m", "scroll_id": sid }));
                if let Some(a) = &src_auth {
                    next_req = next_req.header("Authorization", a);
                }
                page = ensure_json_ok(next_req.send().await?, "POST source scroll next").await?;
                if let Some(new_sid) = page.get("_scroll_id").and_then(|v| v.as_str()) {
                    scroll_id = Some(new_sid.to_string());
                }
            }

            if let Some(sid) = scroll_id {
                let mut del_s = client
                    .delete(format!("{src}/_search/scroll"))
                    .json(&json!({ "scroll_id": sid }));
                if let Some(a) = &src_auth {
                    del_s = del_s.header("Authorization", a);
                }
                let _ = del_s.send().await;
            }

            let mut rf = client.post(format!("{dst}/{enc_dst_index}/_refresh"));
            if let Some(a) = &dst_auth {
                rf = rf.header("Authorization", a);
            }
            let _ = ensure_json_ok(rf.send().await?, "POST target _refresh").await?;

            let elapsed = start.elapsed().as_secs_f64();
            println!(
                "[Migrate Complete] {migrated} docs migrated in {:.2}s ({:.0} docs/s)",
                elapsed,
                migrated as f64 / elapsed.max(0.001)
            );

            if verify {
                let mut sc_req = client.get(format!("{src}/{enc_src_index}/_count"));
                if let Some(a) = &src_auth {
                    sc_req = sc_req.header("Authorization", a);
                }
                let src_cnt = ensure_json_ok(sc_req.send().await?, "GET source _count").await?["count"]
                    .as_u64()
                    .unwrap_or(0);

                let mut tc_req = client.get(format!("{dst}/{enc_dst_index}/_count"));
                if let Some(a) = &dst_auth {
                    tc_req = tc_req.header("Authorization", a);
                }
                let dst_cnt = ensure_json_ok(tc_req.send().await?, "GET target _count").await?["count"]
                    .as_u64()
                    .unwrap_or(0);

                let mut sample_ok = 0usize;
                for (id, expected) in &sample_ids {
                    let enc_id = encode_path_segment(id);
                    let mut g_req = client.get(format!("{dst}/{enc_dst_index}/_doc/{enc_id}"));
                    if let Some(a) = &dst_auth {
                        g_req = g_req.header("Authorization", a);
                    }
                    let got = ensure_json_ok(g_req.send().await?, "GET target verify doc").await?;
                    if got["_source"] == *expected {
                        sample_ok += 1;
                    }
                }
                println!(
                    "[Verify Parity] source_count={src_cnt} target_count={dst_cnt} sampled_match={sample_ok}/{}",
                    sample_ids.len()
                );
                if src_cnt != dst_cnt || sample_ok != sample_ids.len() {
                    anyhow::bail!("migration parity check failed!");
                }
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_rsctl_ndjson_escaping_path_encoding_bench_validation_and_bulk_errors() {
        // 1. NDJSON metadata escaping prevents JSON/NDJSON injection
        let meta = format_bulk_index_meta_line("my-idx", "a\"b\\c\nd").unwrap();
        assert_eq!(meta.matches('\n').count(), 1);
        let parsed: Value = serde_json::from_str(meta.trim()).unwrap();
        assert_eq!(parsed["index"]["_index"], "my-idx");
        assert_eq!(parsed["index"]["_id"], "a\"b\\c\nd");

        // 2. Path segment encoding handles reserved URI characters
        assert_eq!(encode_path_segment("a/b?c#d e%f"), "a%2Fb%3Fc%23d%20e%25f");
        assert_eq!(encode_path_segment("logs-2026_01.0"), "logs-2026_01.0");

        // 3. Bench parameter validation & safe percentile computation
        assert!(validate_bench_params(0, 1).is_err());
        assert!(validate_bench_params(10, 0).is_err());
        assert!(validate_bench_params(10, 1).is_ok());
        assert!(compute_latency_percentiles(&mut []).is_none());
        let mut lats = [5.0, f64::NAN, 1.0, 10.0];
        assert!(compute_latency_percentiles(&mut lats).is_some());

        // 4. Bulk error inspection catches HTTP 200 responses with item errors
        assert!(check_bulk_response_for_errors(&json!({"errors": false, "items": []})).is_ok());
        assert!(
            check_bulk_response_for_errors(&json!({
                "errors": true,
                "items": [{"index": {"status": 400, "error": {"type": "mapper_parsing_exception"}}}]
            }))
            .is_err()
        );
    }
}
