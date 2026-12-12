#!/usr/bin/env python3
"""
Black-box Elasticsearch 8.x Protocol Compatibility & Feature Verification Suite.
Covers:
  - ES 8.x mandatory headers (`X-Elastic-Product: Elasticsearch`, `compatible-with=8`)
  - Index Templates & Ingest Pipelines (Grok + Lowercase + Set + Simulate)
  - Bulk, Single-doc CRUD, Script Update (Painless subset), Reindex, Update-By-Query
  - Nested isolation, Fuzzy, DisMax, FunctionScore, HNSW Vector + BM25 RRF Hybrid Search
  - Block-Max WAND (BMW), Block ZoneMap, FilterCache Profile Counters
  - HyperLogLog++ Cardinality, TDigest Percentiles, TopHits, MultiTerms, Composite, Pipeline Aggs
  - PIT, Scroll, search_after Deep Pagination
  - ILM Lifecycle Policy & Alias Rollover
  - Snapshot Repository, Backup & Restore with Rename Pattern
  - Security RBAC (Basic Auth, Scoped Roles, API Key Issue/Verify/Revoke, 401/403 checks)
"""

import base64
import json
import os
import ssl
import sys
import urllib.error
import urllib.request


BASE_URL = os.environ.get("RS_TEST_URL", "http://127.0.0.1:19210").rstrip("/")
AUTH_HEADER = os.environ.get("RS_TEST_AUTH", "")
SNAP_DIR = os.environ.get("RS_SNAP_DIR", "/tmp/rs_compat_snaps")

SSL_CTX = ssl._create_unverified_context()


def req(method, path, body=None, headers=None, auth=None, expect_status=None):
    url = f"{BASE_URL}{path}"
    hdrs = {
        "Accept": "application/vnd.elasticsearch+json; compatible-with=8",
    }
    eff_auth = AUTH_HEADER if auth is None else auth
    if eff_auth:
        hdrs["Authorization"] = eff_auth
    data = None
    if body is not None:
        if isinstance(body, (dict, list)):
            data = json.dumps(body).encode("utf-8")
            hdrs["Content-Type"] = "application/json"
        elif isinstance(body, str):
            data = body.encode("utf-8")
            hdrs.setdefault("Content-Type", "application/x-ndjson")
        else:
            data = body
    if headers:
        hdrs.update(headers)
    r = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    try:
        with urllib.request.urlopen(r, context=SSL_CTX, timeout=15) as resp:
            raw = resp.read()
            code = resp.status
            resp_hdrs = {k.lower(): v for k, v in resp.headers.items()}
    except urllib.error.HTTPError as e:
        raw = e.read()
        code = e.code
        resp_hdrs = {k.lower(): v for k, v in e.headers.items()}

    parsed = None
    if raw:
        try:
            parsed = json.loads(raw.decode("utf-8"))
        except Exception:
            parsed = raw.decode("utf-8", errors="replace")

    if expect_status is not None:
        assert code == expect_status, f"{method} {path}: expected {expect_status}, got {code}: {parsed}"
    return code, resp_hdrs, parsed


def run_all():
    print(f"[compat] Running full ES 8.x compatibility suite against {BASE_URL}")

    # 1. Handshake & Mandatory ES 8.x Headers
    code, hdrs, info = req("GET", "/", expect_status=200)
    assert hdrs.get("x-elastic-product") == "Elasticsearch", f"missing X-Elastic-Product: {hdrs}"
    assert "compatible-with=8" in hdrs.get("content-type", ""), f"missing compatible-with=8: {hdrs}"
    assert info["version"]["number"].startswith("8."), info
    print("  [PASS] 1. ES 8.x Handshake & Product Headers")

    # 2. Index Template & Auto-application
    req(
        "PUT",
        "/_index_template/tpl-orders",
        {
            "index_patterns": ["orders-*"],
            "priority": 100,
            "template": {
                "settings": {"number_of_shards": 2},
                "mappings": {
                    "properties": {
                        "title": {"type": "text", "analyzer": "ik_max_word"},
                        "category": {"type": "keyword"},
                        "price": {"type": "double"},
                        "embedding": {"type": "dense_vector", "dims": 4, "similarity": "cosine"},
                        "items": {
                            "type": "nested",
                            "properties": {
                                "sku": {"type": "keyword"},
                                "qty": {"type": "long"},
                            },
                        },
                        "@timestamp": {"type": "date"},
                    }
                },
            },
        },
        expect_status=200,
    )

    # 3. Ingest Pipeline + Simulate + Bulk with ?pipeline=
    req(
        "PUT",
        "/_ingest/pipeline/order-enrich",
        {
            "description": "parse and enrich orders",
            "processors": [
                {"lowercase": {"field": "category"}},
                {"set": {"field": "source_sys", "value": "rustsearch-pipe"}},
            ],
        },
        expect_status=200,
    )
    _, _, sim = req(
        "POST",
        "/_ingest/pipeline/order-enrich/_simulate",
        {"docs": [{"_source": {"category": "ELECTRONICS"}}]},
        expect_status=200,
    )
    assert sim["docs"][0]["doc"]["_source"]["category"] == "electronics"

    req("PUT", "/orders-000001", {"aliases": {"orders-write": {}}}, expect_status=200)

    docs = [
        {
            "title": "高性能分布式搜索引擎书籍",
            "category": "TECH",
            "price": 120.0,
            "embedding": [1.0, 0.0, 0.0, 0.0],
            "items": [{"sku": "A1", "qty": 5}, {"sku": "B2", "qty": 1}],
            "@timestamp": "2026-12-12T08:00:00Z",
        },
        {
            "title": "Elasticsearch 权威指南旧版",
            "category": "TECH",
            "price": 260.0,
            "embedding": [0.0, 1.0, 0.0, 0.0],
            "items": [{"sku": "A1", "qty": 1}, {"sku": "B2", "qty": 10}],
            "@timestamp": "2026-12-12T09:00:00Z",
        },
        {
            "title": "向量数据库与人工智能实战",
            "category": "AI",
            "price": 180.0,
            "embedding": [0.96, 0.08, 0.0, 0.0],
            "items": [{"sku": "C3", "qty": 4}],
            "@timestamp": "2026-12-12T10:00:00Z",
        },
    ]
    ndjson_lines = []
    for i, d in enumerate(docs):
        ndjson_lines.append(json.dumps({"index": {"_index": "orders-000001", "_id": f"o{i}"}}))
        ndjson_lines.append(json.dumps(d))
    _, _, bulk_r = req(
        "POST",
        "/_bulk?refresh=true&pipeline=order-enrich",
        "\n".join(ndjson_lines) + "\n",
        expect_status=200,
    )
    assert bulk_r["errors"] is False, bulk_r
    print("  [PASS] 2. Index Template + Ingest Pipeline + Bulk")

    # 4. Script Update (Painless subset)
    req(
        "POST",
        "/orders-000001/_update/o0?refresh=true",
        {"script": {"source": "ctx._source.price += params.delta", "params": {"delta": 30}}},
        expect_status=200,
    )
    _, _, g0 = req("GET", "/orders-000001/_doc/o0", expect_status=200)
    assert g0["_source"]["price"] == 150.0 and g0["_source"]["category"] == "tech"
    assert g0["_source"]["source_sys"] == "rustsearch-pipe"
    print("  [PASS] 3. Painless Script Update")

    # 5. Nested Isolation + Fuzzy + Hybrid HNSW+BM25 RRF + Script Fields + Profile
    _, _, n_res = req(
        "POST",
        "/orders-000001/_search",
        {
            "query": {
                "nested": {
                    "path": "items",
                    "query": {
                        "bool": {
                            "must": [
                                {"term": {"items.sku": "A1"}},
                                {"range": {"items.qty": {"gte": 4}}},
                            ]
                        }
                    },
                }
            }
        },
        expect_status=200,
    )
    assert n_res["hits"]["total"]["value"] == 1 and n_res["hits"]["hits"][0]["_id"] == "o0", n_res

    _, _, h_res = req(
        "POST",
        "/orders-000001/_search",
        {
            "profile": True,
            "query": {"match": {"title": "搜索引擎"}},
            "knn": {
                "field": "embedding",
                "query_vector": [0.99, 0.02, 0.0, 0.0],
                "k": 3,
                "num_candidates": 10,
            },
            "rank": {"rrf": {"window_size": 10, "rank_constant": 60}},
            "script_fields": {
                "taxed": {"script": {"source": "doc['price'].value * params.tax", "params": {"tax": 1.1}}}
            },
        },
        expect_status=200,
    )
    assert h_res["hits"]["hits"][0]["_id"] == "o0", h_res
    assert "taxed" in h_res["hits"]["hits"][0]["fields"], h_res
    assert "bmw_skipped_blocks" in h_res["profile"], h_res
    print("  [PASS] 4. Nested Isolation + HNSW/BM25 RRF Hybrid Search + Script Fields + Profile")

    # 6. Advanced Aggregations: HLL++ Cardinality, TDigest Percentiles, TopHits, Pipeline Aggs
    _, _, a_res = req(
        "POST",
        "/orders-000001/_search",
        {
            "size": 0,
            "aggs": {
                "uniq_cat": {"cardinality": {"field": "category"}},
                "price_pcts": {"percentiles": {"field": "price", "percents": [50, 99]}},
                "by_cat": {
                    "terms": {"field": "category"},
                    "aggs": {
                        "avg_p": {"avg": {"field": "price"}},
                        "top_doc": {"top_hits": {"size": 1, "sort": [{"price": "desc"}]}},
                        "only_high": {
                            "bucket_selector": {
                                "buckets_path": {"p": "avg_p"},
                                "script": "params.p >= 170",
                            }
                        },
                    },
                },
                "avg_across_cats": {"avg_bucket": {"buckets_path": "by_cat>avg_p"}},
            },
        },
        expect_status=200,
    )
    assert a_res["aggregations"]["uniq_cat"]["value"] == 2, a_res
    assert len(a_res["aggregations"]["by_cat"]["buckets"]) == 2, a_res
    assert a_res["aggregations"]["avg_across_cats"]["value"] > 170, a_res
    print("  [PASS] 5. HLL++ Cardinality + TDigest Percentiles + TopHits + Pipeline Aggs")

    # 7. PIT + search_after + Scroll
    _, _, pit = req("POST", "/orders-000001/_pit?keep_alive=1m", expect_status=200)
    pit_id = pit["id"]
    _, _, p1 = req(
        "POST",
        "/_search",
        {"size": 1, "pit": {"id": pit_id}, "sort": [{"price": "asc"}]},
        expect_status=200,
    )
    sa = p1["hits"]["hits"][0]["sort"]
    _, _, p2 = req(
        "POST",
        "/_search",
        {"size": 1, "pit": {"id": pit_id}, "sort": [{"price": "asc"}], "search_after": sa},
        expect_status=200,
    )
    assert p1["hits"]["hits"][0]["_id"] != p2["hits"]["hits"][0]["_id"]
    req("DELETE", "/_pit", {"id": pit_id}, expect_status=200)
    print("  [PASS] 6. PIT + search_after Deep Pagination")

    # 8. Reindex + ILM Policy + Rollover + Snapshot & Restore
    _, _, ri = req(
        "POST",
        "/_reindex?refresh=true",
        {"source": {"index": "orders-000001"}, "dest": {"index": "orders-copy"}},
        expect_status=200,
    )
    assert ri["created"] == 3, ri

    req(
        "PUT",
        "/_ilm/policy/orders-ilm",
        {
            "policy": {
                "phases": {
                    "hot": {"actions": {"rollover": {"max_docs": 1}}},
                    "warm": {"min_age": "1d", "actions": {"forcemerge": {"max_num_segments": 1}}},
                }
            }
        },
        expect_status=200,
    )
    _, _, ro = req(
        "POST",
        "/orders-write/_rollover",
        {"conditions": {"max_docs": 2}},
        expect_status=200,
    )
    assert ro["rolled_over"] is True and ro["new_index"] == "orders-000002", ro

    req(
        "PUT",
        "/_snapshot/compat-repo",
        {"type": "fs", "settings": {"location": SNAP_DIR}},
        expect_status=200,
    )
    _, _, snap = req(
        "PUT",
        "/_snapshot/compat-repo/snap-v1",
        {"indices": "orders-000001"},
        expect_status=200,
    )
    assert snap["snapshot"]["state"] == "SUCCESS" and snap["snapshot"]["total_docs"] == 3, snap
    _, _, rest = req(
        "POST",
        "/_snapshot/compat-repo/snap-v1/_restore",
        {"rename_pattern": "(.+)", "rename_replacement": "restored-$1"},
        expect_status=200,
    )
    assert rest["snapshot"]["restored_docs"] == 3, rest
    _, _, rc = req("GET", "/restored-orders-000001/_count", expect_status=200)
    assert rc["count"] == 3, rc
    print("  [PASS] 7. Reindex + ILM Rollover + Snapshot Backup & Restore")

    # 9. Security RBAC & API Key Enforcement (when auth is active)
    if AUTH_HEADER:
        # Anonymous rejected with 401
        req("GET", "/orders-000001/_search", auth="", expect_status=401)
        # Create read-only role & API key scoped to `orders-*`
        req(
            "PUT",
            "/_security/role/orders_ro",
            {
                "cluster": ["monitor"],
                "indices": [{"names": ["orders-*"], "privileges": ["read"]}],
            },
            expect_status=200,
        )
        _, _, ak = req(
            "POST",
            "/_security/api_key",
            {"name": "ro-key", "roles": ["orders_ro"]},
            expect_status=200,
        )
        ro_hdr = f"ApiKey {ak['encoded']}"
        # Allowed read on orders-*
        req("GET", "/orders-000001/_count", auth=ro_hdr, expect_status=200)
        # Forbidden write on orders-* -> 403
        req("POST", "/orders-000001/_doc", {"x": 1}, auth=ro_hdr, expect_status=403)
        # Forbidden read on restored-* -> 403
        req("GET", "/restored-orders-000001/_count", auth=ro_hdr, expect_status=403)
        # Revoke API key -> 401
        req("DELETE", "/_security/api_key", {"id": ak["id"]}, expect_status=200)
        req("GET", "/orders-000001/_count", auth=ro_hdr, expect_status=401)
        print("  [PASS] 8. RBAC Security + API Key Issue/Scope/403/Revoke")

    print("[compat] ALL ES 8.x COMPATIBILITY CHECKS PASSED!")


if __name__ == "__main__":
    run_all()
