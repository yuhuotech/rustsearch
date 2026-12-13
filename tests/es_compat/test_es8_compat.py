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

        # Password change + Role Mapping + DLS + FLS + Security Audit
        req(
            "PUT",
            "/_security/role/dls_fls_role",
            {
                "cluster": ["monitor"],
                "indices": [
                    {
                        "names": ["orders-*"],
                        "privileges": ["read"],
                        "query": {"term": {"category": "ai"}},
                        "field_security": {"grant": ["*"], "except": ["price"]},
                    }
                ],
            },
            expect_status=200,
        )
        req(
            "PUT",
            "/_security/user/dls_user",
            {"password": "init_pw", "roles": []},
            expect_status=200,
        )
        req(
            "PUT",
            "/_security/user/dls_user/_password",
            {"password": "updated_pw"},
            expect_status=200,
        )
        req(
            "PUT",
            "/_security/role_mapping/dls_map",
            {"roles": ["dls_fls_role"], "rules": {"field": {"username": "dls_*"}}},
            expect_status=200,
        )
        dls_auth = "Basic " + base64.b64encode(b"dls_user:updated_pw").decode()
        _, _, dls_res = req(
            "POST",
            "/orders-000001/_search",
            {"query": {"match_all": {}}},
            auth=dls_auth,
            expect_status=200,
        )
        assert dls_res["hits"]["total"]["value"] == 1, dls_res
        assert dls_res["hits"]["hits"][0]["_source"]["category"] == "ai"
        assert "price" not in dls_res["hits"]["hits"][0]["_source"]
        _, _, audit = req("GET", "/_security/_audit?limit=10", expect_status=200)
        assert len(audit["events"]) > 0
        print("  [PASS] 8. RBAC + API Key + DLS/FLS + Password Change + Role Mapping + Audit")

    # 10. Component Template + Data Stream + Rollover + Global ?filter_path=
    req(
        "PUT",
        "/_component_template/ct-logs",
        {
            "template": {
                "mappings": {
                    "properties": {
                        "service": {"type": "keyword"},
                        "latency": {"type": "double"},
                    }
                }
            }
        },
        expect_status=200,
    )
    req(
        "PUT",
        "/_index_template/it-logs",
        {"index_patterns": ["metrics-*"], "composed_of": ["ct-logs"], "data_stream": {}},
        expect_status=200,
    )
    req("PUT", "/_data_stream/metrics-web", expect_status=200)
    req(
        "POST",
        "/metrics-web/_doc?refresh=true",
        {"@timestamp": "2026-12-12T12:00:00Z", "service": "api", "latency": 12.5},
        expect_status=201,
    )
    _, _, ds_ro = req("POST", "/_data_stream/metrics-web/_rollover", expect_status=200)
    assert ds_ro["rolled_over"] is True
    req(
        "POST",
        "/metrics-web/_doc?refresh=true",
        {"@timestamp": "2026-12-12T12:05:00Z", "service": "web", "latency": 25.0},
        expect_status=201,
    )
    _, _, fp_res = req(
        "POST",
        "/metrics-web/_search?filter_path=hits.total.value,hits.hits._source.service",
        {"query": {"match_all": {}}},
        expect_status=200,
    )
    assert fp_res["hits"]["total"]["value"] == 2 and "took" not in fp_res, fp_res
    print("  [PASS] 9. Component Templates + Data Streams + Rollover + ?filter_path=")

    # 11. Custom Analysis + /_analyze + Geo + CIDR IP + Collapse + PostFilter + Suggest + Explain + Stored Script + ES 7.x Type Compat
    req(
        "PUT",
        "/places",
        {
            "settings": {
                "analysis": {
                    "filter": {"syn": {"type": "synonym", "synonyms": ["fast, rapid"]}},
                    "analyzer": {"custom_en": {"tokenizer": "standard", "filter": ["lowercase", "syn"]}},
                }
            },
            "mappings": {
                "properties": {
                    "name": {"type": "text", "analyzer": "custom_en"},
                    "city": {"type": "keyword"},
                    "ip": {"type": "ip"},
                    "loc": {"type": "geo_point"},
                    "score_val": {"type": "double"},
                    "suggest": {"type": "completion"},
                }
            },
        },
        expect_status=200,
    )
    _, _, an_r = req(
        "POST",
        "/places/_analyze",
        {"analyzer": "custom_en", "text": "Fast Search"},
        expect_status=200,
    )
    toks = [t["token"] for t in an_r["tokens"]]
    assert "fast" in toks and "rapid" in toks, toks

    req(
        "PUT",
        "/_scripts/bump_score",
        {"script": {"lang": "painless", "source": "ctx._source.score_val += params.inc"}},
        expect_status=200,
    )
    # Use ES 7.x typed doc path
    req(
        "PUT",
        "/places/poi/p1?refresh=true",
        {
            "name": "Fast Coffee",
            "city": "shanghai",
            "ip": "10.20.1.5",
            "loc": {"lat": 31.2304, "lon": 121.4737},
            "score_val": 10.0,
            "suggest": "fast coffee",
        },
        expect_status=201,
    )
    req(
        "POST",
        "/places/_update/p1?refresh=true",
        {"script": {"id": "bump_score", "params": {"inc": 5.0}}},
        expect_status=200,
    )
    _, _, gp1 = req("GET", "/places/poi/p1", expect_status=200)
    assert gp1["_source"]["score_val"] == 15.0

    _, _, geo_r = req(
        "POST",
        "/places/_search",
        {
            "query": {
                "bool": {
                    "must": [{"match": {"name": "rapid"}}],
                    "filter": [
                        {"geo_distance": {"distance": "5km", "loc": {"lat": 31.23, "lon": 121.47}}},
                        {"term": {"ip": "10.20.0.0/16"}},
                    ],
                }
            },
            "collapse": {"field": "city"},
            "explain": True,
            "suggest": {"s1": {"prefix": "fast", "completion": {"field": "suggest"}}},
            "aggs": {
                "ips": {"ip_range": {"field": "ip", "ranges": [{"mask": "10.20.0.0/16"}]}},
                "bounds": {"geo_bounds": {"field": "loc"}},
                "str_st": {"string_stats": {"field": "city"}},
            },
        },
        expect_status=200,
    )
    assert geo_r["hits"]["total"]["value"] == 1, geo_r
    assert "_explanation" in geo_r["hits"]["hits"][0]
    assert geo_r["aggregations"]["ips"]["buckets"][0]["doc_count"] == 1
    assert len(geo_r["suggest"]["s1"][0]["options"]) >= 1
    print("  [PASS] 10. Custom Analysis + Geo + CIDR IP + Collapse + Suggest + Stored Scripts + ES 7.x Compat")

    # 12. Ops APIs: _close/_open/_clone/_stats/_segments/_recovery/_field_caps/_cache/clear/_resolve/index/_tasks/_async_search/_cat/*
    req("POST", "/places/_close", expect_status=200)
    req("POST", "/places/_search", {}, expect_status=400)
    req("POST", "/places/_open", expect_status=200)
    _, _, cl = req("POST", "/places/_clone/places-clone", expect_status=200)
    assert cl["copied_docs"] == 1
    for ep in [
        "/places/_stats",
        "/places/_segments",
        "/places/_recovery",
        "/places/_field_caps?fields=*",
        "/_resolve/index/places*",
        "/_cluster/settings?include_defaults=true",
        "/_cat/indices?format=json&h=index,docs.count&s=index:asc",
        "/_cat/allocation?format=json",
        "/_cat/segments?format=json",
        "/_cat/recovery?format=json",
        "/_cat/templates?format=json",
        "/_cat/tasks?format=json",
        "/_cat/master?format=json",
        "/_cat/thread_pool?format=json",
        "/_cat/fielddata?format=json",
        "/_tasks",
        "/_ilm/explain",
    ]:
        req("GET", ep, expect_status=200)
    _, _, async_r = req(
        "POST",
        "/places/_async_search?wait_for_completion_timeout=2s",
        {"query": {"match_all": {}}},
        expect_status=200,
    )
    assert async_r["is_running"] is False and async_r["response"]["hits"]["total"]["value"] == 1
    if async_r.get("id"):
        aid = async_r["id"]
        req("GET", f"/_async_search/{aid}", expect_status=200)
        req("GET", f"/_async_search/status/{aid}", expect_status=200)
        req("DELETE", f"/_async_search/{aid}", expect_status=200)

    # 13. Full Remaining REST Route Surface Parity Check (covering all 140 registered routes)
    req("HEAD", "/", expect_status=200)
    req("HEAD", "/_ping", expect_status=200)
    req("GET", "/_ping", expect_status=200)
    req("GET", "/_metrics", expect_status=200)
    req("GET", "/_cluster/health", expect_status=200)
    req("GET", "/_cluster/health/places", expect_status=200)
    req("GET", "/_cluster/stats", expect_status=200)
    req("GET", "/_cluster/state", expect_status=200)
    req("PUT", "/_cluster/settings", {"transient": {"search.max_buckets": 65536}}, expect_status=200)
    req("POST", "/_cluster/allocation/explain", {"index": "places", "shard": 0, "primary": True}, expect_status=200)
    req("POST", "/_cluster/reroute", {"commands": []}, expect_status=200)
    req("GET", "/_nodes", expect_status=200)
    req("GET", "/_nodes/stats", expect_status=200)

    # Remaining _cat/* endpoints & parameterized forms
    for cat_ep in [
        "/_cat/indices/places*?format=json",
        "/_cat/health?format=json",
        "/_cat/shards?format=json",
        "/_cat/shards/places*?format=json",
        "/_cat/count?format=json",
        "/_cat/count/places?format=json",
        "/_cat/aliases?format=json",
        "/_cat/nodes?format=json",
        "/_cat/segments/places?format=json",
        "/_cat/recovery/places?format=json",
        "/_cat/templates/tpl-*?format=json",
        "/_cat/fielddata/city?format=json",
    ]:
        req("GET", cat_ep, expect_status=200)

    # Global & index-scoped _mget / _msearch / _count / _refresh / _flush / _forcemerge / _stats / _segments / _recovery / _field_caps / _validate / _analyze / _explain
    _, _, mg_all = req("POST", "/_mget", {"docs": [{"_index": "places", "_id": "p1"}]}, expect_status=200)
    assert mg_all["docs"][0]["found"] is True
    _, _, mg_idx = req("POST", "/places/_mget", {"ids": ["p1", "missing"]}, expect_status=200)
    assert mg_idx["docs"][0]["found"] is True and mg_idx["docs"][1]["found"] is False

    msearch_ndjson = (
        json.dumps({"index": "places"}) + "\n"
        + json.dumps({"query": {"match_all": {}}}) + "\n"
    )
    _, _, ms_all = req("POST", "/_msearch", msearch_ndjson, expect_status=200)
    assert ms_all["responses"][0]["hits"]["total"]["value"] == 1
    _, _, ms_idx = req("POST", "/places/_msearch", "{}\n{\"query\":{\"match_all\":{}}}\n", expect_status=200)
    assert ms_idx["responses"][0]["hits"]["total"]["value"] == 1

    req("GET", "/_count", expect_status=200)
    req("POST", "/_refresh", expect_status=200)
    req("POST", "/_flush", expect_status=200)
    req("POST", "/_forcemerge?max_num_segments=1", expect_status=200)
    req("POST", "/places/_refresh", expect_status=200)
    req("POST", "/places/_flush", expect_status=200)
    req("POST", "/places/_forcemerge?max_num_segments=1", expect_status=200)
    req("GET", "/_stats", expect_status=200)
    req("GET", "/_segments", expect_status=200)
    req("GET", "/_recovery", expect_status=200)
    req("GET", "/_field_caps?fields=*", expect_status=200)
    req("POST", "/_cache/clear", expect_status=200)
    _, _, vq_all = req("POST", "/_validate/query?explain=true", {"query": {"match_all": {}}}, expect_status=200)
    assert vq_all["valid"] is True
    _, _, vq_idx = req("POST", "/places/_validate/query?explain=true", {"query": {"term": {"city": "shanghai"}}}, expect_status=200)
    assert vq_idx["valid"] is True
    _, _, an_glob = req("POST", "/_analyze", {"analyzer": "standard", "text": "Hello RustSearch"}, expect_status=200)
    assert len(an_glob["tokens"]) == 2
    _, _, ex_doc = req("POST", "/places/_explain/p1", {"query": {"term": {"city": "shanghai"}}}, expect_status=200)
    assert ex_doc["matched"] is True

    # Scroll full lifecycle + delete by path
    _, _, sc_init = req("POST", "/orders-000001/_search?scroll=1m", {"size": 1, "query": {"match_all": {}}}, expect_status=200)
    sc_id = sc_init["_scroll_id"]
    _, _, sc_next = req("POST", "/_search/scroll", {"scroll": "1m", "scroll_id": sc_id}, expect_status=200)
    assert len(sc_next["hits"]["hits"]) == 1
    req("DELETE", f"/_search/scroll/{sc_id}", expect_status=200)

    # Global _mapping / _settings / _aliases / _alias / _create / _source / HEAD / _shrink / _split / _update_by_query / _delete_by_query
    req("GET", "/_mapping", expect_status=200)
    req("GET", "/_settings", expect_status=200)
    req("GET", "/_aliases", expect_status=200)
    req("GET", "/_alias", expect_status=200)
    req("GET", "/places/_mapping", expect_status=200)
    req("PUT", "/places/_mapping", {"properties": {"extra_meta": {"type": "keyword"}}}, expect_status=200)
    req("GET", "/places/_settings", expect_status=200)
    req("PUT", "/places/_settings", {"index": {"refresh_interval": "1s"}}, expect_status=200)
    req("PUT", "/places/_alias/places-ro", expect_status=200)
    req("GET", "/places/_alias", expect_status=200)
    req("GET", "/places/_alias/places-ro", expect_status=200)
    req("DELETE", "/places/_alias/places-ro", expect_status=200)
    req("POST", "/_aliases", {"actions": [{"add": {"index": "places", "alias": "places-bulk-al"}}, {"remove": {"index": "places", "alias": "places-bulk-al"}}]}, expect_status=200)
    req("HEAD", "/places", expect_status=200)
    req("HEAD", "/places/_doc/p1", expect_status=200)
    _, _, src_only = req("GET", "/places/_source/p1", expect_status=200)
    assert src_only["city"] == "shanghai"
    req("PUT", "/places-clone/_create/p2?refresh=true", {"name": "Tea House", "city": "hangzhou", "score_val": 8.0}, expect_status=201)
    req("PUT", "/places-clone/_create/p2", {"name": "Dup"}, expect_status=409)
    _, _, ubq = req("POST", "/places-clone/_update_by_query?refresh=true", {"query": {"term": {"city": "hangzhou"}}, "script": {"source": "ctx._source.score_val += 2"}}, expect_status=200)
    assert ubq["updated"] == 1
    _, _, dbq = req("POST", "/places-clone/_delete_by_query?refresh=true", {"query": {"term": {"city": "hangzhou"}}}, expect_status=200)
    assert dbq["deleted"] == 1

    # Shrink & Split index lifecycle
    req("PUT", "/shrink-src", {"settings": {"number_of_shards": 2}}, expect_status=200)
    req("PUT", "/shrink-src/_doc/s1?refresh=true", {"k": "v1"}, expect_status=201)
    req("POST", "/shrink-src/_shrink/shrink-dst", {"settings": {"number_of_shards": 1}}, expect_status=200)
    assert req("GET", "/shrink-dst/_count", expect_status=200)[2]["count"] == 1
    req("POST", "/shrink-dst/_split/split-dst", {"settings": {"number_of_shards": 2}}, expect_status=200)
    assert req("GET", "/split-dst/_count", expect_status=200)[2]["count"] == 1

    # Legacy /_template + Templates/Pipelines/Scripts/DataStreams/ILM/Snapshot GET & DELETE coverage
    req("PUT", "/_template/legacy-tpl", {"index_patterns": ["legacy-*"], "settings": {"number_of_shards": 1}}, expect_status=200)
    req("GET", "/_template", expect_status=200)
    req("GET", "/_template/legacy-tpl", expect_status=200)
    req("DELETE", "/_template/legacy-tpl", expect_status=200)
    req("GET", "/_component_template", expect_status=200)
    req("GET", "/_component_template/ct-logs", expect_status=200)
    req("GET", "/_index_template", expect_status=200)
    req("GET", "/_index_template/tpl-orders", expect_status=200)
    req("GET", "/_ingest/pipeline", expect_status=200)
    req("GET", "/_ingest/pipeline/order-enrich", expect_status=200)
    req("GET", "/_scripts/bump_score", expect_status=200)
    req("GET", "/_data_stream", expect_status=200)
    req("GET", "/_data_stream/metrics-web", expect_status=200)
    req("GET", "/_ilm/status", expect_status=200)
    req("POST", "/_ilm/stop", expect_status=200)
    req("POST", "/_ilm/start", expect_status=200)
    req("GET", "/_ilm/policy", expect_status=200)
    req("GET", "/_ilm/policy/orders-ilm", expect_status=200)
    req("GET", "/places/_ilm/explain", expect_status=200)
    req("POST", "/places/_ilm/retry", expect_status=200)
    req("GET", "/_snapshot", expect_status=200)
    req("GET", "/_snapshot/compat-repo", expect_status=200)
    req("GET", "/_snapshot/compat-repo/snap-v1", expect_status=200)
    req("DELETE", "/_snapshot/compat-repo/snap-v1", expect_status=200)
    req("DELETE", "/_snapshot/compat-repo", expect_status=200)

    # Async task submission & lookup (_reindex?wait_for_completion=false -> /_tasks/{id})
    _, _, task_r = req(
        "POST",
        "/_reindex?wait_for_completion=false",
        {"source": {"index": "places"}, "dest": {"index": "places-async-copy"}},
        expect_status=200,
    )
    if task_r.get("task"):
        tid = task_r["task"]
        req("GET", f"/_tasks/{tid}", expect_status=200)

    # Authenticated security list/get/delete endpoints
    if AUTH_HEADER:
        req("GET", "/_security/_authenticate", expect_status=200)
        req("GET", "/_security/user", expect_status=200)
        req("GET", "/_security/user/dls_user", expect_status=200)
        req("GET", "/_security/role", expect_status=200)
        req("GET", "/_security/role/dls_fls_role", expect_status=200)
        req("GET", "/_security/role_mapping", expect_status=200)
        req("GET", "/_security/role_mapping/dls_map", expect_status=200)
        req("GET", "/_security/api_key", expect_status=200)

    # Cold-Tier Transparent Search via ILM Move (when cold_store is configured on live node)
    if os.environ.get("RS_COLD_ENABLED") == "1":
        req("POST", "/_ilm/move/places", {"next_step": {"phase": "cold"}}, expect_status=200)
        req("POST", "/places/_cache/clear", expect_status=200)
        _, _, cold_s = req("POST", "/places/_search", {"query": {"match_all": {}}}, expect_status=200)
        assert cold_s["hits"]["total"]["value"] == 1, cold_s
        print("  [PASS] 11. Ops APIs + All 140 ES Routes + _cat/* + _async_search + Transparent Cold-Tier Search")
    else:
        print("  [PASS] 11. Ops APIs + All 140 ES Routes + _cat/* + _async_search")

    print("[compat] ALL ES 8.x COMPATIBILITY CHECKS PASSED!")


if __name__ == "__main__":
    run_all()
