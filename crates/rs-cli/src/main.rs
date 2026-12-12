use clap::{Parser, Subcommand};
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::Instant;

#[derive(Debug, Parser)]
#[command(name = "rsctl", version, about = "RustSearch operational CLI, benchmark suite & live ES migrator")]
struct Cli {
    #[arg(long, default_value = "http://127.0.0.1:9200")]
    url: String,

    /// Optional Authorization header value (e.g. "Basic ..." or "ApiKey ...")
    #[arg(long)]
    auth: Option<String>,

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
        /// Optional source Authorization header
        #[arg(long)]
        source_auth: Option<String>,
        /// Optional target Authorization header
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

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let client = reqwest::Client::builder()
        .danger_accept_invalid_certs(true)
        .build()?;
    let base = cli.url.trim_end_matches('/');

    match cli.cmd {
        Command::Health => {
            let mut req = client
                .get(format!("{base}/"))
                .header("Accept", "application/vnd.elasticsearch+json; compatible-with=8");
            if let Some(a) = &cli.auth {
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
            let info: Value = resp.json().await?;
            let mut hreq = client.get(format!("{base}/_cluster/health"));
            if let Some(a) = &cli.auth {
                hreq = hreq.header("Authorization", a);
            }
            let health: Value = hreq.send().await?.json().await?;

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
            println!(
                "==> Preparing benchmark index [{index}] (shards={shards}, docs={docs}, batch={batch}, concurrency={concurrency})"
            );
            let mut del = client.delete(format!("{base}/{index}"));
            if let Some(a) = &cli.auth {
                del = del.header("Authorization", a);
            }
            let _ = del.send().await;

            let mut cre = client.put(format!("{base}/{index}")).json(&json!({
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
            if let Some(a) = &cli.auth {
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
                let auth = cli.auth.clone();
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
                            ndjson.push_str(&format!(
                                "{{\"index\":{{\"_index\":\"{idx}\",\"_id\":\"d{id}\"}}}}\n"
                            ));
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
                        if let Some(a) = &auth {
                            req = req.header("Authorization", a);
                        }
                        let resp = req.send().await?;
                        if !resp.status().is_success() {
                            anyhow::bail!("bulk failed: {}", resp.text().await?);
                        }
                        cur += n;
                    }
                    Ok::<_, anyhow::Error>(())
                }));
            }
            for h in handles {
                h.await??;
            }
            let mut ref_req = client.post(format!("{base}/{index}/_refresh"));
            if let Some(a) = &cli.auth {
                ref_req = ref_req.header("Authorization", a);
            }
            let _ = ref_req.send().await?;

            let bulk_elapsed = bulk_start.elapsed().as_secs_f64();
            let bytes = total_bytes.load(std::sync::atomic::Ordering::Relaxed);
            println!(
                "[Bulk Ingest] {docs} docs ({:.1} MB) in {:.2}s => {:.0} docs/s ({:.1} MB/s)",
                bytes as f64 / (1024.0 * 1024.0),
                bulk_elapsed,
                docs as f64 / bulk_elapsed,
                (bytes as f64 / (1024.0 * 1024.0)) / bulk_elapsed
            );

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
                        .post(format!("{base}/{index}/_search"))
                        .json(&body);
                    if let Some(a) = &cli.auth {
                        req = req.header("Authorization", a);
                    }
                    let r: Value = req.send().await?.json().await?;
                    lats.push(t0.elapsed().as_secs_f64() * 1000.0);
                    last_hits = r["hits"]["total"]["value"].as_u64().unwrap_or(0);
                }
                lats.sort_by(|a, b| a.partial_cmp(b).unwrap());
                let p50 = lats[lats.len() / 2];
                let p99 = lats[(lats.len() * 99) / 100];
                let qps = queries as f64 / w_start.elapsed().as_secs_f64();
                println!(
                    "[{label}] hits={last_hits} | QPS={qps:.1} | p50={p50:.2}ms | p99={p99:.2}ms"
                );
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
            let src = source.trim_end_matches('/');
            let dst = target.trim_end_matches('/');
            let dst_index = target_index.unwrap_or_else(|| index.clone());
            let start = Instant::now();

            println!("==> Migrating [{src}/{index}] -> [{dst}/{dst_index}] (batch={batch})");

            // 1. Copy mapping from source index
            let mut m_req = client.get(format!("{src}/{index}/_mapping"));
            if let Some(a) = &source_auth {
                m_req = m_req.header("Authorization", a);
            }
            let mapping_resp: Value = m_req.send().await?.json().await?;
            let mappings = mapping_resp
                .get(&index)
                .and_then(|v| v.get("mappings"))
                .cloned()
                .unwrap_or_else(|| json!({}));

            let mut c_req = client
                .put(format!("{dst}/{dst_index}"))
                .json(&json!({ "mappings": mappings }));
            if let Some(a) = &target_auth {
                c_req = c_req.header("Authorization", a);
            }
            let _ = c_req.send().await;

            // 2. Stream source documents via ES Scroll API into target `_bulk`
            let mut init_req = client
                .post(format!("{src}/{index}/_search?scroll=2m"))
                .json(&json!({ "size": batch, "query": { "match_all": {} } }));
            if let Some(a) = &source_auth {
                init_req = init_req.header("Authorization", a);
            }
            let mut page: Value = init_req.send().await?.json().await?;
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
                    ndjson.push_str(&format!(
                        "{{\"index\":{{\"_index\":\"{dst_index}\",\"_id\":\"{id}\"}}}}\n"
                    ));
                    ndjson.push_str(&serde_json::to_string(src_doc)?);
                    ndjson.push('\n');
                }

                let mut b_req = client
                    .post(format!("{dst}/_bulk"))
                    .header("Content-Type", "application/x-ndjson")
                    .body(ndjson);
                if let Some(a) = &target_auth {
                    b_req = b_req.header("Authorization", a);
                }
                let b_resp = b_req.send().await?;
                if !b_resp.status().is_success() {
                    anyhow::bail!("target bulk error: {}", b_resp.text().await?);
                }
                migrated += hits.len();

                let Some(sid) = &scroll_id else {
                    break;
                };
                let mut next_req = client
                    .post(format!("{src}/_search/scroll"))
                    .json(&json!({ "scroll": "2m", "scroll_id": sid }));
                if let Some(a) = &source_auth {
                    next_req = next_req.header("Authorization", a);
                }
                page = next_req.send().await?.json().await?;
                if let Some(new_sid) = page.get("_scroll_id").and_then(|v| v.as_str()) {
                    scroll_id = Some(new_sid.to_string());
                }
            }

            if let Some(sid) = scroll_id {
                let mut del_s = client
                    .delete(format!("{src}/_search/scroll"))
                    .json(&json!({ "scroll_id": sid }));
                if let Some(a) = &source_auth {
                    del_s = del_s.header("Authorization", a);
                }
                let _ = del_s.send().await;
            }

            let mut rf = client.post(format!("{dst}/{dst_index}/_refresh"));
            if let Some(a) = &target_auth {
                rf = rf.header("Authorization", a);
            }
            let _ = rf.send().await?;

            let elapsed = start.elapsed().as_secs_f64();
            println!(
                "[Migrate Complete] {migrated} docs migrated in {:.2}s ({:.0} docs/s)",
                elapsed,
                migrated as f64 / elapsed.max(0.001)
            );

            if verify {
                let mut sc_req = client.get(format!("{src}/{index}/_count"));
                if let Some(a) = &source_auth {
                    sc_req = sc_req.header("Authorization", a);
                }
                let src_cnt = sc_req.send().await?.json::<Value>().await?["count"]
                    .as_u64()
                    .unwrap_or(0);

                let mut tc_req = client.get(format!("{dst}/{dst_index}/_count"));
                if let Some(a) = &target_auth {
                    tc_req = tc_req.header("Authorization", a);
                }
                let dst_cnt = tc_req.send().await?.json::<Value>().await?["count"]
                    .as_u64()
                    .unwrap_or(0);

                let mut sample_ok = 0usize;
                for (id, expected) in &sample_ids {
                    let mut g_req = client.get(format!("{dst}/{dst_index}/_doc/{id}"));
                    if let Some(a) = &target_auth {
                        g_req = g_req.header("Authorization", a);
                    }
                    let got: Value = g_req.send().await?.json().await?;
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
