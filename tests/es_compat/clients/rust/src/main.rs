use elasticsearch::cat::CatIndicesParts;
use elasticsearch::cluster::ClusterHealthParts;
use elasticsearch::http::headers::{HeaderName, HeaderValue};
use elasticsearch::http::request::JsonBody;
use elasticsearch::http::transport::TransportBuilder;
use elasticsearch::http::Url;
use elasticsearch::indices::{
    IndicesCreateParts, IndicesDeleteParts, IndicesExistsParts, IndicesGetMappingParts,
    IndicesPutAliasParts, IndicesStatsParts,
};
use elasticsearch::{
    BulkParts, ClearScrollParts, CountParts, CreateParts, DeleteByQueryParts, Elasticsearch,
    GetParts, MgetParts, MsearchParts, OpenPointInTimeParts, ScrollParts, SearchParts, UpdateParts,
};
use serde_json::{json, Value};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let base = std::env::var("RS_TEST_URL")
        .unwrap_or_else(|_| "http://127.0.0.1:19210".to_string())
        .trim_end_matches('/')
        .to_string();
    let auth = std::env::var("RS_TEST_AUTH").unwrap_or_default();

    let mut tb = TransportBuilder::new(
        elasticsearch::http::transport::SingleNodeConnectionPool::new(Url::parse(&base)?),
    );
    if !auth.is_empty() {
        tb = tb.header(
            HeaderName::from_static("authorization"),
            HeaderValue::from_str(&auth)?,
        );
    }
    let client = Elasticsearch::new(tb.build()?);

    let idx = "compat-rust-items";
    let idx_copy = "compat-rust-items-copy";
    let alias = "compat-rust-alias";

    // 1. Handshake: ping, info, cluster health + verify X-Elastic-Product header
    let ping_resp = client.ping().send().await?;
    assert!(ping_resp.status_code().is_success(), "ping failed");

    let info_resp = client.info().send().await?;
    assert_eq!(info_resp.status_code().as_u16(), 200);
    assert_eq!(
        info_resp
            .headers()
            .get("x-elastic-product")
            .and_then(|v| v.to_str().ok()),
        Some("Elasticsearch")
    );
    let info_json: Value = info_resp.json().await?;
    assert!(
        info_json["version"]["number"]
            .as_str()
            .unwrap_or("")
            .starts_with("8."),
        "unexpected version: {info_json}"
    );

    let health: Value = client
        .cluster()
        .health(ClusterHealthParts::None)
        .send()
        .await?
        .json()
        .await?;
    assert!(matches!(
        health["status"].as_str(),
        Some("green" | "yellow")
    ));

    // Cleanup prior runs
    for name in [idx, idx_copy] {
        let ex = client.indices().exists(IndicesExistsParts::Index(&[name])).send().await?;
        if ex.status_code().as_u16() == 200 {
            let _ = client.indices().delete(IndicesDeleteParts::Index(&[name])).send().await?;
        }
    }

    // 2. Create Index + Alias + Mapping
    let cr_idx = client
        .indices()
        .create(IndicesCreateParts::Index(idx))
        .body(json!({
            "settings": { "number_of_shards": 2 },
            "mappings": {
                "properties": {
                    "title": { "type": "text", "analyzer": "ik_max_word" },
                    "category": { "type": "keyword" },
                    "price": { "type": "double" },
                    "embedding": { "type": "dense_vector", "dims": 4, "similarity": "cosine" },
                    "items": {
                        "type": "nested",
                        "properties": {
                            "sku": { "type": "keyword" },
                            "qty": { "type": "long" }
                        }
                    }
                }
            }
        }))
        .send()
        .await?;
    assert_eq!(cr_idx.status_code().as_u16(), 200);

    let al_resp = client
        .indices()
        .put_alias(IndicesPutAliasParts::IndexName(&[idx], alias))
        .send()
        .await?;
    assert_eq!(al_resp.status_code().as_u16(), 200);

    let mp: Value = client
        .indices()
        .get_mapping(IndicesGetMappingParts::Index(&[idx]))
        .send()
        .await?
        .json()
        .await?;
    assert!(mp[idx]["mappings"]["properties"]["title"].is_object());

    // 3. Single doc CRUD + 409 conflict + script update
    let c1 = client
        .create(CreateParts::IndexId(idx, "r1"))
        .refresh(elasticsearch::params::Refresh::True)
        .body(json!({
            "title": "Rust 官方 Elasticsearch 8 客户端验证",
            "category": "rust",
            "price": 120.0,
            "embedding": [1.0, 0.0, 0.0, 0.0],
            "items": [{"sku": "R1", "qty": 6}]
        }))
        .send()
        .await?;
    assert_eq!(c1.status_code().as_u16(), 201);

    let dup = client
        .create(CreateParts::IndexId(idx, "r1"))
        .body(json!({"title": "dup"}))
        .send()
        .await?;
    assert_eq!(dup.status_code().as_u16(), 409);

    let upd = client
        .update(UpdateParts::IndexId(idx, "r1"))
        .refresh(elasticsearch::params::Refresh::True)
        .body(json!({
            "script": { "source": "ctx._source.price += params.inc", "params": { "inc": 30.0 } }
        }))
        .send()
        .await?;
    assert_eq!(upd.status_code().as_u16(), 200);

    let g1: Value = client
        .get(GetParts::IndexId(idx, "r1"))
        .send()
        .await?
        .json()
        .await?;
    assert_eq!(g1["found"], true);
    assert_eq!(g1["_source"]["price"], 150.0);

    // 4. Bulk + Count + MGet + MSearch
    let bulk_body: Vec<JsonBody<Value>> = vec![
        json!({"index": {"_index": idx, "_id": "r2"}}).into(),
        json!({"title": "向量混合检索系统", "category": "ai", "price": 260.0, "embedding": [0.96, 0.08, 0.0, 0.0], "items": [{"sku": "R1", "qty": 1}]}).into(),
        json!({"index": {"_index": idx, "_id": "r3"}}).into(),
        json!({"title": "SIMD 列存聚合查询", "category": "rust", "price": 190.0, "embedding": [0.0, 1.0, 0.0, 0.0], "items": [{"sku": "R2", "qty": 4}]}).into(),
    ];
    let bulk_res: Value = client
        .bulk(BulkParts::None)
        .refresh(elasticsearch::params::Refresh::True)
        .body(bulk_body)
        .send()
        .await?
        .json()
        .await?;
    assert_eq!(bulk_res["errors"], false, "{bulk_res}");

    let cnt: Value = client
        .count(CountParts::Index(&[idx]))
        .send()
        .await?
        .json()
        .await?;
    assert_eq!(cnt["count"], 3);

    let mg: Value = client
        .mget(MgetParts::Index(idx))
        .body(json!({"ids": ["r1", "r2", "missing"]}))
        .send()
        .await?
        .json()
        .await?;
    assert_eq!(mg["docs"].as_array().unwrap().len(), 3);
    assert_eq!(mg["docs"][2]["found"], false);

    let ms_body: Vec<JsonBody<Value>> = vec![
        json!({"index": idx}).into(),
        json!({"query": {"term": {"category": "rust"}}}).into(),
        json!({"index": idx}).into(),
        json!({"query": {"range": {"price": {"gte": 200}}}}).into(),
    ];
    let ms: Value = client
        .msearch(MsearchParts::None)
        .body(ms_body)
        .send()
        .await?
        .json()
        .await?;
    assert_eq!(ms["responses"][0]["hits"]["total"]["value"], 2);
    assert_eq!(ms["responses"][1]["hits"]["total"]["value"], 1);

    // 5. Nested + Hybrid KNN/RRF + Aggs
    let sr: Value = client
        .search(SearchParts::Index(&[alias]))
        .body(json!({
            "query": {
                "nested": {
                    "path": "items",
                    "query": {
                        "bool": {
                            "must": [
                                {"term": {"items.sku": "R1"}},
                                {"range": {"items.qty": {"gte": 5}}}
                            ]
                        }
                    }
                }
            },
            "aggs": {
                "price_stats": { "stats": { "field": "price" } },
                "uniq_cat": { "cardinality": { "field": "category" } }
            }
        }))
        .send()
        .await?
        .json()
        .await?;
    assert_eq!(sr["hits"]["total"]["value"], 1);
    assert_eq!(sr["hits"]["hits"][0]["_id"], "r1");

    let hybrid: Value = client
        .search(SearchParts::Index(&[idx]))
        .body(json!({
            "query": { "match": { "title": "客户端" } },
            "knn": { "field": "embedding", "query_vector": [0.99, 0.01, 0.0, 0.0], "k": 3, "num_candidates": 10 },
            "rank": { "rrf": { "window_size": 10, "rank_constant": 60 } }
        }))
        .send()
        .await?
        .json()
        .await?;
    assert_eq!(hybrid["hits"]["hits"][0]["_id"], "r1");

    // 6. PIT + search_after & Scroll
    let pit: Value = client
        .open_point_in_time(OpenPointInTimeParts::Index(&[idx]))
        .keep_alive("1m")
        .send()
        .await?
        .json()
        .await?;
    let pit_id = pit["id"].as_str().unwrap();
    let p1: Value = client
        .search(SearchParts::None)
        .body(json!({"size": 1, "pit": {"id": pit_id}, "sort": [{"price": "asc"}]}))
        .send()
        .await?
        .json()
        .await?;
    let p2: Value = client
        .search(SearchParts::None)
        .body(json!({
            "size": 1,
            "pit": {"id": pit_id},
            "sort": [{"price": "asc"}],
            "search_after": p1["hits"]["hits"][0]["sort"]
        }))
        .send()
        .await?
        .json()
        .await?;
    assert_ne!(p1["hits"]["hits"][0]["_id"], p2["hits"]["hits"][0]["_id"]);
    let _ = client
        .close_point_in_time()
        .body(json!({"id": pit_id}))
        .send()
        .await?;

    let sc: Value = client
        .search(SearchParts::Index(&[idx]))
        .scroll("1m")
        .size(2)
        .body(json!({"query": {"match_all": {}}}))
        .send()
        .await?
        .json()
        .await?;
    let sid = sc["_scroll_id"].as_str().unwrap().to_string();
    let mut scrolled = sc["hits"]["hits"].as_array().unwrap().len();
    loop {
        let nxt: Value = client
            .scroll(ScrollParts::None)
            .body(json!({"scroll_id": sid, "scroll": "1m"}))
            .send()
            .await?
            .json()
            .await?;
        let batch = nxt["hits"]["hits"].as_array().unwrap().len();
        if batch == 0 {
            break;
        }
        scrolled += batch;
    }
    assert_eq!(scrolled, 3);
    let _ = client
        .clear_scroll(ClearScrollParts::None)
        .body(json!({"scroll_id": sid}))
        .send()
        .await?;

    // 7. Reindex + DeleteByQuery + Cat + Stats + 404 Error Envelope
    let ri: Value = client
        .reindex()
        .refresh(true)
        .body(json!({"source": {"index": idx}, "dest": {"index": idx_copy}}))
        .send()
        .await?
        .json()
        .await?;
    assert_eq!(ri["created"], 3);

    let dbq: Value = client
        .delete_by_query(DeleteByQueryParts::Index(&[idx_copy]))
        .refresh(true)
        .body(json!({"query": {"term": {"category": "ai"}}}))
        .send()
        .await?
        .json()
        .await?;
    assert_eq!(dbq["deleted"], 1);

    let cat_resp = client
        .cat()
        .indices(CatIndicesParts::Index(&["compat-rust-*"]))
        .format("json")
        .send()
        .await?;
    assert_eq!(cat_resp.status_code().as_u16(), 200);

    let st_resp = client
        .indices()
        .stats(IndicesStatsParts::Index(&[idx]))
        .send()
        .await?;
    assert_eq!(st_resp.status_code().as_u16(), 200);

    let nf_resp = client
        .search(SearchParts::Index(&["nonexistent-rust-index-xyz"]))
        .send()
        .await?;
    assert_eq!(nf_resp.status_code().as_u16(), 404);
    let nf_json: Value = nf_resp.json().await?;
    assert_eq!(nf_json["error"]["type"], "index_not_found_exception");

    // Cleanup
    client.indices().delete(IndicesDeleteParts::Index(&[idx])).send().await?;
    client.indices().delete(IndicesDeleteParts::Index(&[idx_copy])).send().await?;

    println!("[PASS] Rust official elasticsearch 8.x client compatibility suite passed!");
    Ok(())
}
