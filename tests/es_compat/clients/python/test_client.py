#!/usr/bin/env python3
"""Official Python elasticsearch 8.x client compatibility suite against RustSearch."""

import os
import sys
from elasticsearch import Elasticsearch, ConflictError, NotFoundError, helpers


def make_client() -> Elasticsearch:
    url = os.environ.get("RS_TEST_URL", "http://127.0.0.1:19210").rstrip("/")
    auth = os.environ.get("RS_TEST_AUTH", "")
    headers = {}
    if auth:
        headers["Authorization"] = auth
    return Elasticsearch(
        url,
        headers=headers or None,
        verify_certs=False,
        request_timeout=15,
    )


def main() -> None:
    idx = "compat-py-orders"
    idx_copy = "compat-py-orders-copy"
    alias_name = "compat-py-alias"
    pipe_id = "compat-py-enrich"
    tpl_name = "compat-py-tpl"

    es = make_client()
    try:
        # 1. Handshake, ping, cluster & cat APIs (official client enforces X-Elastic-Product & compatible-with=8)
        assert es.ping() is True, "ping() returned False"
        info = es.info()
        assert info["version"]["number"].startswith("8."), f"unexpected version: {info}"
        health = es.cluster.health()
        assert health["status"] in ("green", "yellow"), health
        stats = es.cluster.stats()
        assert "indices" in stats and "nodes" in stats, stats
        nodes = es.nodes.info()
        assert "nodes" in nodes, nodes

        # Cleanup prior runs if any
        for name in (idx, idx_copy):
            if es.indices.exists(index=name):
                es.indices.delete(index=name)

        # 2. Index template + Ingest pipeline + Simulate
        es.indices.put_index_template(
            name=tpl_name,
            index_patterns=["compat-py-*"],
            priority=50,
            template={"settings": {"number_of_shards": 2}},
        )
        es.ingest.put_pipeline(
            id=pipe_id,
            description="python compat enrich",
            processors=[
                {"lowercase": {"field": "category"}},
                {"set": {"field": "sdk", "value": "python-es8"}},
            ],
        )
        sim = es.ingest.simulate(
            id=pipe_id,
            docs=[{"_source": {"category": "BOOKS"}}],
        )
        assert sim["docs"][0]["doc"]["_source"]["category"] == "books", sim
        assert sim["docs"][0]["doc"]["_source"]["sdk"] == "python-es8", sim

        # 3. Create index with rich ES 8.x mapping types
        es.indices.create(
            index=idx,
            mappings={
                "properties": {
                    "title": {"type": "text", "analyzer": "ik_max_word", "search_analyzer": "ik_smart"},
                    "category": {"type": "keyword"},
                    "price": {"type": "double"},
                    "ip": {"type": "ip"},
                    "loc": {"type": "geo_point"},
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
        )
        assert es.indices.exists(index=idx)
        mp = es.indices.get_mapping(index=idx)
        assert "title" in mp[idx]["mappings"]["properties"], mp
        es.indices.put_mapping(
            index=idx,
            properties={"extra_tag": {"type": "keyword"}},
        )
        es.indices.put_alias(index=idx, name=alias_name)
        al = es.indices.get_alias(index=idx)
        assert alias_name in al[idx]["aliases"], al

        # 4. Single-doc CRUD, create 409 conflict, update (doc + script), delete, 404
        c1 = es.create(
            index=idx,
            id="doc1",
            document={
                "title": "RustSearch 分布式搜索引擎实战",
                "category": "TECH",
                "price": 100.0,
                "ip": "10.1.2.3",
                "loc": {"lat": 31.23, "lon": 121.47},
                "embedding": [1.0, 0.0, 0.0, 0.0],
                "items": [{"sku": "S1", "qty": 5}, {"sku": "S2", "qty": 1}],
                "@timestamp": "2026-12-12T08:00:00Z",
            },
            pipeline=pipe_id,
            refresh="true",
        )
        assert c1["result"] == "created", c1

        # Duplicate _create must raise 409 ConflictError
        try:
            es.create(index=idx, id="doc1", document={"title": "dup"})
            raise AssertionError("expected ConflictError on duplicate create")
        except ConflictError as exc:
            assert exc.status_code == 409

        g1 = es.get(index=idx, id="doc1")
        assert g1["found"] is True
        assert g1["_source"]["category"] == "tech"
        assert g1["_source"]["sdk"] == "python-es8"
        assert es.exists(index=idx, id="doc1")
        assert not es.exists(index=idx, id="does-not-exist")

        # Partial doc update + Painless script update
        es.update(index=idx, id="doc1", doc={"extra_tag": "featured"}, refresh="true")
        es.update(
            index=idx,
            id="doc1",
            script={"source": "ctx._source.price += params.inc", "params": {"inc": 25.0}},
            refresh="true",
        )
        g1_after = es.get(index=idx, id="doc1")
        assert g1_after["_source"]["price"] == 125.0
        assert g1_after["_source"]["extra_tag"] == "featured"

        # 5. Bulk via official helpers.bulk + mget + msearch + count
        bulk_actions = [
            {
                "_index": idx,
                "_id": "doc2",
                "_source": {
                    "title": "向量检索与混合排序指南",
                    "category": "AI",
                    "price": 220.0,
                    "ip": "10.1.9.8",
                    "loc": {"lat": 31.24, "lon": 121.48},
                    "embedding": [0.95, 0.1, 0.0, 0.0],
                    "items": [{"sku": "S1", "qty": 1}, {"sku": "S2", "qty": 9}],
                    "@timestamp": "2026-12-12T09:00:00Z",
                },
            },
            {
                "_index": idx,
                "_id": "doc3",
                "_source": {
                    "title": "数据库内核存储引擎剖析",
                    "category": "DB",
                    "price": 180.0,
                    "ip": "192.168.1.5",
                    "loc": {"lat": 39.90, "lon": 116.40},
                    "embedding": [0.0, 1.0, 0.0, 0.0],
                    "items": [{"sku": "S3", "qty": 3}],
                    "@timestamp": "2026-12-12T10:00:00Z",
                },
            },
        ]
        ok_cnt, errors = helpers.bulk(es, bulk_actions, pipeline=pipe_id, refresh="true")
        assert ok_cnt == 2 and not errors, (ok_cnt, errors)

        cnt = es.count(index=idx)
        assert cnt["count"] == 3, cnt

        mg = es.mget(index=idx, ids=["doc1", "doc2", "missing"])
        assert len(mg["docs"]) == 3
        assert mg["docs"][0]["found"] is True and mg["docs"][2]["found"] is False

        ms = es.msearch(
            searches=[
                {"index": idx},
                {"query": {"term": {"category": "ai"}}},
                {"index": idx},
                {"query": {"range": {"price": {"gte": 150}}}},
            ]
        )
        assert len(ms["responses"]) == 2
        assert ms["responses"][0]["hits"]["total"]["value"] == 1
        assert ms["responses"][1]["hits"]["total"]["value"] == 2

        # 6. Complex search: Nested + Geo + CIDR IP + Highlight + Explain + ScriptFields + Hybrid KNN/RRF + Aggs
        nested_res = es.search(
            index=alias_name,
            query={
                "bool": {
                    "must": [
                        {
                            "nested": {
                                "path": "items",
                                "query": {
                                    "bool": {
                                        "must": [
                                            {"term": {"items.sku": "S1"}},
                                            {"range": {"items.qty": {"gte": 4}}},
                                        ]
                                    }
                                },
                            }
                        }
                    ],
                    "filter": [
                        {"geo_distance": {"distance": "20km", "loc": {"lat": 31.23, "lon": 121.47}}},
                        {"term": {"ip": "10.1.0.0/16"}},
                    ],
                }
            },
            highlight={"fields": {"title": {}}},
            explain=True,
            script_fields={
                "discounted": {"script": {"source": "doc['price'].value * 0.8"}}
            },
        )
        assert nested_res["hits"]["total"]["value"] == 1, nested_res
        hit0 = nested_res["hits"]["hits"][0]
        assert hit0["_id"] == "doc1"
        assert "_explanation" in hit0
        assert abs(hit0["fields"]["discounted"][0] - 100.0) < 1e-6

        hybrid_res = es.search(
            index=idx,
            query={"match": {"title": "搜索引擎"}},
            knn={
                "field": "embedding",
                "query_vector": [0.99, 0.02, 0.0, 0.0],
                "k": 3,
                "num_candidates": 10,
            },
            rank={"rrf": {"window_size": 10, "rank_constant": 60}},
        )
        assert hybrid_res["hits"]["hits"][0]["_id"] == "doc1", hybrid_res

        agg_res = es.search(
            index=idx,
            size=0,
            aggs={
                "uniq_cat": {"cardinality": {"field": "category"}},
                "price_stats": {"stats": {"field": "price"}},
                "price_pcts": {"percentiles": {"field": "price", "percents": [50, 99]}},
                "by_cat": {
                    "terms": {"field": "category"},
                    "aggs": {"avg_price": {"avg": {"field": "price"}}},
                },
                "overall_avg_bucket": {"avg_bucket": {"buckets_path": "by_cat>avg_price"}},
            },
        )
        assert agg_res["aggregations"]["uniq_cat"]["value"] == 3, agg_res
        assert agg_res["aggregations"]["price_stats"]["count"] == 3, agg_res
        assert len(agg_res["aggregations"]["by_cat"]["buckets"]) == 3, agg_res

        # 7. PIT + search_after & Scroll
        pit = es.open_point_in_time(index=idx, keep_alive="1m")
        pit_id = pit["id"]
        p1 = es.search(size=1, pit={"id": pit_id}, sort=[{"price": "asc"}])
        p2 = es.search(
            size=1,
            pit={"id": pit_id},
            sort=[{"price": "asc"}],
            search_after=p1["hits"]["hits"][0]["sort"],
        )
        assert p1["hits"]["hits"][0]["_id"] != p2["hits"]["hits"][0]["_id"]
        es.close_point_in_time(id=pit_id)

        sc = es.search(index=idx, scroll="1m", size=2, query={"match_all": {}})
        sid = sc["_scroll_id"]
        total_scrolled = len(sc["hits"]["hits"])
        while True:
            nxt = es.scroll(scroll_id=sid, scroll="1m")
            batch = nxt["hits"]["hits"]
            if not batch:
                break
            total_scrolled += len(batch)
        assert total_scrolled == 3, total_scrolled
        es.clear_scroll(scroll_id=sid)

        # 8. Reindex, UpdateByQuery, DeleteByQuery, _cat, close/open, 404 error contract
        ri = es.reindex(source={"index": idx}, dest={"index": idx_copy}, refresh=True)
        assert ri["created"] == 3, ri

        ubq = es.update_by_query(
            index=idx_copy,
            query={"term": {"category": "db"}},
            script={"source": "ctx._source.price += 20"},
            refresh=True,
        )
        assert ubq["updated"] == 1, ubq

        dbq = es.delete_by_query(
            index=idx_copy,
            query={"term": {"category": "db"}},
            refresh=True,
        )
        assert dbq["deleted"] == 1, dbq
        assert es.count(index=idx_copy)["count"] == 2

        cat_idx = es.cat.indices(index="compat-py-*", format="json")
        assert len(cat_idx) >= 2, cat_idx

        es.indices.close(index=idx_copy)
        es.indices.open(index=idx_copy)
        es.indices.forcemerge(index=idx_copy, max_num_segments=1)

        # Verify standard ES 404 error envelope via official exception
        try:
            es.search(index="nonexistent-py-index-xyz", query={"match_all": {}})
            raise AssertionError("expected NotFoundError")
        except NotFoundError as exc:
            assert exc.status_code == 404
            assert exc.error == "index_not_found_exception", exc.body

        # Cleanup
        es.indices.delete(index=idx)
        es.indices.delete(index=idx_copy)
        es.ingest.delete_pipeline(id=pipe_id)
        es.indices.delete_index_template(name=tpl_name)
        print("[PASS] Python official elasticsearch 8.x client compatibility suite passed!")
    finally:
        es.close()


if __name__ == "__main__":
    main()
