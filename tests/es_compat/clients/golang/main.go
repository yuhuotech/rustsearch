package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"

	"github.com/elastic/go-elasticsearch/v8"
	"github.com/elastic/go-elasticsearch/v8/typedapi/core/search"
	"github.com/elastic/go-elasticsearch/v8/typedapi/types"
)

func must(err error, ctx string) {
	if err != nil {
		panic(fmt.Sprintf("[FAIL] %s: %v", ctx, err))
	}
}

func assertTrue(cond bool, msg string) {
	if !cond {
		panic("[FAIL] assertion failed: " + msg)
	}
}

func decodeJSON(r io.Reader) map[string]any {
	var m map[string]any
	must(json.NewDecoder(r).Decode(&m), "decode JSON")
	return m
}

func main() {
	baseURL := strings.TrimRight(os.Getenv("RS_TEST_URL"), "/")
	if baseURL == "" {
		baseURL = "http://127.0.0.1:19210"
	}
	authHeader := os.Getenv("RS_TEST_AUTH")
	var hdr http.Header
	if authHeader != "" {
		hdr = http.Header{"Authorization": []string{authHeader}}
	}

	cfg := elasticsearch.Config{
		Addresses: []string{baseURL},
		Header:    hdr,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
		},
	}

	es, err := elasticsearch.NewClient(cfg)
	must(err, "NewClient")
	typed, err := elasticsearch.NewTypedClient(cfg)
	must(err, "NewTypedClient")
	ctx := context.Background()

	idx := "compat-go-events"
	idxCopy := "compat-go-events-copy"
	aliasName := "compat-go-alias"

	// 1. Handshake & typed Info / Ping / Cluster Health / Cat
	pingOk, err := typed.Ping().IsSuccess(ctx)
	must(err, "Ping")
	assertTrue(pingOk, "ping must succeed")

	info, err := typed.Info().Do(ctx)
	must(err, "Typed Info")
	assertTrue(strings.HasPrefix(info.Version.Int, "8."), "version must start with 8.")

	health, err := typed.Cluster.Health().Do(ctx)
	must(err, "Cluster Health")
	assertTrue(health.Status.Name == "green" || health.Status.Name == "yellow", "health status")

	// Cleanup prior runs
	for _, name := range []string{idx, idxCopy} {
		ex, _ := typed.Indices.Exists(name).IsSuccess(ctx)
		if ex {
			_, _ = typed.Indices.Delete(name).Do(ctx)
		}
	}

	// 2. Create Index + Alias + Mapping
	createBody := `{
		"settings": {"number_of_shards": 2},
		"mappings": {
			"properties": {
				"title": {"type": "text", "analyzer": "ik_max_word"},
				"service": {"type": "keyword"},
				"latency": {"type": "double"},
				"embedding": {"type": "dense_vector", "dims": 4, "similarity": "cosine"},
				"items": {
					"type": "nested",
					"properties": {
						"sku": {"type": "keyword"},
						"qty": {"type": "long"}
					}
				},
				"@timestamp": {"type": "date"}
			}
		}
	}`
	res, err := es.Indices.Create(idx, es.Indices.Create.WithBody(strings.NewReader(createBody)))
	must(err, "Indices.Create")
	assertTrue(res.StatusCode == 200, fmt.Sprintf("create status=%d", res.StatusCode))
	res.Body.Close()

	res, err = es.Indices.PutAlias([]string{idx}, aliasName)
	must(err, "PutAlias")
	assertTrue(res.StatusCode == 200, "put alias 200")
	res.Body.Close()

	// 3. Single doc CRUD + 409 conflict + script update
	doc1 := `{"title":"高并发 Go 搜索引擎客户端","service":"gateway","latency":12.5,"embedding":[1,0,0,0],"items":[{"sku":"G1","qty":8}],"@timestamp":"2026-12-12T08:00:00Z"}`
	res, err = es.Create(idx, "g1", strings.NewReader(doc1), es.Create.WithRefresh("true"))
	must(err, "Create g1")
	assertTrue(res.StatusCode == 201, fmt.Sprintf("create g1 status=%d", res.StatusCode))
	res.Body.Close()

	// Duplicate create -> 409
	res, err = es.Create(idx, "g1", strings.NewReader(doc1))
	must(err, "Duplicate create")
	assertTrue(res.StatusCode == 409, fmt.Sprintf("expected 409, got %d", res.StatusCode))
	res.Body.Close()

	// Script update
	updBody := `{"script":{"source":"ctx._source.latency += params.add","params":{"add":7.5}}}`
	res, err = es.Update(idx, "g1", strings.NewReader(updBody), es.Update.WithRefresh("true"))
	must(err, "Update g1")
	assertTrue(res.StatusCode == 200, "update 200")
	res.Body.Close()

	gotRes, err := typed.Get(idx, "g1").Do(ctx)
	must(err, "Typed Get g1")
	assertTrue(gotRes.Found, "g1 must be found")
	var gotSrc map[string]any
	must(json.Unmarshal(gotRes.Source_, &gotSrc), "unmarshal g1 source")
	assertTrue(gotSrc["latency"].(float64) == 20.0, "updated latency must be 20.0")

	// 4. Bulk NDJSON + MGet + MSearch + Count
	var bulkBuf bytes.Buffer
	bulkBuf.WriteString(fmt.Sprintf(`{"index":{"_index":"%s","_id":"g2"}}`+"\n", idx))
	bulkBuf.WriteString(`{"title":"分布式共识算法与存储","service":"raft","latency":45.0,"embedding":[0.9,0.1,0,0],"items":[{"sku":"G1","qty":2}],"@timestamp":"2026-12-12T09:00:00Z"}` + "\n")
	bulkBuf.WriteString(fmt.Sprintf(`{"index":{"_index":"%s","_id":"g3"}}`+"\n", idx))
	bulkBuf.WriteString(`{"title":"列存向量化聚合引擎","service":"gateway","latency":88.0,"embedding":[0,1,0,0],"items":[{"sku":"G2","qty":5}],"@timestamp":"2026-12-12T10:00:00Z"}` + "\n")

	res, err = es.Bulk(&bulkBuf, es.Bulk.WithRefresh("true"))
	must(err, "Bulk")
	assertTrue(res.StatusCode == 200, "bulk 200")
	bulkJSON := decodeJSON(res.Body)
	res.Body.Close()
	assertTrue(bulkJSON["errors"] == false, "bulk errors must be false")

	cntRes, err := typed.Count().Index(idx).Do(ctx)
	must(err, "Typed Count")
	assertTrue(cntRes.Count == 3, fmt.Sprintf("expected count 3, got %d", cntRes.Count))

	mgetRes, err := es.Mget(strings.NewReader(`{"ids":["g1","g2","missing"]}`), es.Mget.WithIndex(idx))
	must(err, "Mget")
	mgetJSON := decodeJSON(mgetRes.Body)
	mgetRes.Body.Close()
	assertTrue(len(mgetJSON["docs"].([]any)) == 3, "mget 3 docs")

	// 5. Typed Search with Query DSL + Aggregations + Sort
	svcField := "service"
	latField := "latency"
	searchRes, err := typed.Search().Index(aliasName).Request(&search.Request{
		Query: &types.Query{
			Bool: &types.BoolQuery{
				Filter: []types.Query{
					{Term: map[string]types.TermQuery{"service": {Value: "gateway"}}},
				},
			},
		},
		Aggregations: map[string]types.Aggregations{
			"by_service": {
				Terms: &types.TermsAggregation{Field: &svcField},
			},
			"lat_stats": {
				Stats: &types.StatsAggregation{Field: &latField},
			},
		},
	}).Do(ctx)
	must(err, "Typed Search")
	assertTrue(searchRes.Hits.Total.Value == 2, fmt.Sprintf("expected 2 gateway hits, got %d", searchRes.Hits.Total.Value))
	assertTrue(searchRes.Aggregations["lat_stats"] != nil, "lat_stats present")

	// 6. Hybrid KNN + RRF + Nested via low-level API
	hybridBody := `{
		"query": {"match": {"title": "搜索引擎"}},
		"knn": {"field": "embedding", "query_vector": [0.99, 0.01, 0, 0], "k": 3, "num_candidates": 10},
		"rank": {"rrf": {"window_size": 10, "rank_constant": 60}}
	}`
	res, err = es.Search(es.Search.WithIndex(idx), es.Search.WithBody(strings.NewReader(hybridBody)))
	must(err, "Hybrid Search")
	assertTrue(res.StatusCode == 200, "hybrid 200")
	hJSON := decodeJSON(res.Body)
	res.Body.Close()
	hits := hJSON["hits"].(map[string]any)["hits"].([]any)
	assertTrue(hits[0].(map[string]any)["_id"].(string) == "g1", "hybrid top hit g1")

	// 7. PIT + search_after & Scroll
	pitRes, err := typed.OpenPointInTime(idx).KeepAlive("1m").Do(ctx)
	must(err, "OpenPointInTime")
	assertTrue(pitRes.Id != "", "pit id non-empty")

	p1Body := fmt.Sprintf(`{"size":1,"pit":{"id":"%s"},"sort":[{"latency":"asc"}]}`, pitRes.Id)
	res, err = es.Search(es.Search.WithBody(strings.NewReader(p1Body)))
	must(err, "PIT page 1")
	p1JSON := decodeJSON(res.Body)
	res.Body.Close()
	sortVal, _ := json.Marshal(p1JSON["hits"].(map[string]any)["hits"].([]any)[0].(map[string]any)["sort"])

	p2Body := fmt.Sprintf(`{"size":1,"pit":{"id":"%s"},"sort":[{"latency":"asc"}],"search_after":%s}`, pitRes.Id, string(sortVal))
	res, err = es.Search(es.Search.WithBody(strings.NewReader(p2Body)))
	must(err, "PIT page 2")
	p2JSON := decodeJSON(res.Body)
	res.Body.Close()
	id1 := p1JSON["hits"].(map[string]any)["hits"].([]any)[0].(map[string]any)["_id"].(string)
	id2 := p2JSON["hits"].(map[string]any)["hits"].([]any)[0].(map[string]any)["_id"].(string)
	assertTrue(id1 != id2, "PIT search_after advanced")

	_, err = typed.ClosePointInTime().Id(pitRes.Id).Do(ctx)
	must(err, "ClosePointInTime")

	// 8. Reindex + DeleteByQuery + Cat + 404 Error Envelope
	riBody := fmt.Sprintf(`{"source":{"index":"%s"},"dest":{"index":"%s"}}`, idx, idxCopy)
	res, err = es.Reindex(strings.NewReader(riBody), es.Reindex.WithRefresh(true))
	must(err, "Reindex")
	assertTrue(res.StatusCode == 200, "reindex 200")
	riJSON := decodeJSON(res.Body)
	res.Body.Close()
	assertTrue(int(riJSON["created"].(float64)) == 3, "reindexed 3 docs")

	res, err = es.DeleteByQuery([]string{idxCopy}, strings.NewReader(`{"query":{"term":{"service":"raft"}}}`), es.DeleteByQuery.WithRefresh(true))
	must(err, "DeleteByQuery")
	dbqJSON := decodeJSON(res.Body)
	res.Body.Close()
	assertTrue(int(dbqJSON["deleted"].(float64)) == 1, "deleted 1 doc")

	catRes, err := es.Cat.Indices(es.Cat.Indices.WithIndex("compat-go-*"), es.Cat.Indices.WithFormat("json"))
	must(err, "Cat.Indices")
	assertTrue(catRes.StatusCode == 200, "cat indices 200")
	catRes.Body.Close()

	nfRes, err := es.Search(es.Search.WithIndex("nonexistent-go-index-xyz"))
	must(err, "Search nonexistent")
	assertTrue(nfRes.StatusCode == 404, fmt.Sprintf("expected 404, got %d", nfRes.StatusCode))
	nfJSON := decodeJSON(nfRes.Body)
	nfRes.Body.Close()
	assertTrue(nfJSON["error"].(map[string]any)["type"].(string) == "index_not_found_exception", "404 error type")

	// Cleanup
	_, err = typed.Indices.Delete(idx).Do(ctx)
	must(err, "Delete idx")
	_, err = typed.Indices.Delete(idxCopy).Do(ctx)
	must(err, "Delete idxCopy")

	fmt.Println("[PASS] Go official go-elasticsearch/v8 (standard + typed) client compatibility suite passed!")
}
