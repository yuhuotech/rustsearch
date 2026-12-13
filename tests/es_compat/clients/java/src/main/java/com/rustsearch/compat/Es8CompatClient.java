package com.rustsearch.compat;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.ElasticsearchException;
import co.elastic.clients.elasticsearch._types.Refresh;
import co.elastic.clients.elasticsearch._types.SortOrder;
import co.elastic.clients.elasticsearch._types.mapping.TypeMapping;
import co.elastic.clients.elasticsearch.core.BulkResponse;
import co.elastic.clients.elasticsearch.core.GetResponse;
import co.elastic.clients.elasticsearch.core.SearchResponse;
import co.elastic.clients.json.jackson.JacksonJsonpMapper;
import co.elastic.clients.transport.ElasticsearchTransport;
import co.elastic.clients.transport.rest_client.RestClientTransport;
import org.apache.http.Header;
import org.apache.http.HttpHost;
import org.apache.http.message.BasicHeader;
import org.apache.http.util.EntityUtils;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.client.RestClientBuilder;

import java.net.URI;
import java.util.List;
import java.util.Map;

public class Es8CompatClient {

    public static class ProductDoc {
        public String title;
        public String category;
        public double price;
        public List<Double> embedding;

        public ProductDoc() {}

        public ProductDoc(String title, String category, double price, List<Double> embedding) {
            this.title = title;
            this.category = category;
            this.price = price;
            this.embedding = embedding;
        }
    }

    private static void check(boolean cond, String msg) {
        if (!cond) {
            throw new AssertionError("[FAIL][Java] " + msg);
        }
    }

    public static void main(String[] args) throws Exception {
        String rawUrl = System.getenv("RS_TEST_URL");
        if (rawUrl == null || rawUrl.isEmpty()) {
            rawUrl = "http://127.0.0.1:19210";
        }
        URI uri = URI.create(rawUrl);
        String authHeader = System.getenv("RS_TEST_AUTH");

        RestClientBuilder builder = RestClient.builder(
            new HttpHost(uri.getHost(), uri.getPort(), uri.getScheme())
        );
        if (authHeader != null && !authHeader.isEmpty()) {
            builder.setDefaultHeaders(new Header[]{new BasicHeader("Authorization", authHeader)});
        }

        RestClient restClient = builder.build();
        ElasticsearchTransport transport = new RestClientTransport(restClient, new JacksonJsonpMapper());
        ElasticsearchClient client = new ElasticsearchClient(transport);

        String idx = "compat-java-products";
        String idxCopy = "compat-java-products-copy";
        String aliasName = "compat-java-alias";

        try {
            // 1. Strongly-typed handshake: info, ping, cluster health, cat indices
            check(client.ping().value(), "ping must return true");
            var info = client.info();
            check(info.version().number().startsWith("8."), "version must start with 8.: " + info.version().number());
            var health = client.cluster().health();
            check(health.status() != null, "cluster health status present");

            // Cleanup prior runs
            for (String name : List.of(idx, idxCopy)) {
                if (client.indices().exists(e -> e.index(name)).value()) {
                    client.indices().delete(d -> d.index(name));
                }
            }

            // 2. Create index + Mapping + Alias
            client.indices().create(c -> c
                .index(idx)
                .settings(s -> s.numberOfShards("2"))
                .mappings(m -> m
                    .properties("title", p -> p.text(t -> t.analyzer("ik_max_word")))
                    .properties("category", p -> p.keyword(k -> k))
                    .properties("price", p -> p.double_(d -> d))
                    .properties("embedding", p -> p.denseVector(v -> v.dims(4).similarity("cosine")))
                )
            );
            check(client.indices().exists(e -> e.index(idx)).value(), "index exists");
            client.indices().putAlias(a -> a.index(idx).name(aliasName));
            var mapping = client.indices().getMapping(m -> m.index(idx));
            TypeMapping tm = mapping.get(idx).mappings();
            check(tm != null && tm.properties().containsKey("title"), "mapping contains title");

            // 3. Single doc CRUD + 409 conflict + partial update
            var cr = client.create(c -> c
                .index(idx)
                .id("j1")
                .refresh(Refresh.True)
                .document(new ProductDoc("Java 官方强类型搜索客户端", "jvm", 150.0, List.of(1.0, 0.0, 0.0, 0.0)))
            );
            check("created".equalsIgnoreCase(cr.result().jsonValue()), "create result=" + cr.result());

            boolean got409 = false;
            try {
                client.create(c -> c
                    .index(idx)
                    .id("j1")
                    .document(new ProductDoc("dup", "jvm", 1.0, List.of(1.0, 0.0, 0.0, 0.0)))
                );
            } catch (ElasticsearchException ex) {
                got409 = (ex.status() == 409 && "version_conflict_engine_exception".equals(ex.error().type()));
            } catch (ResponseException ex) {
                // Official elasticsearch-java 8.15.x RestClientTransport only passes ignore=400,401,403,404,405
                // to Apache RestClient, so 409 Conflict surfaces as ResponseException carrying the ES error JSON.
                String body = EntityUtils.toString(ex.getResponse().getEntity());
                got409 = (ex.getResponse().getStatusLine().getStatusCode() == 409
                    && body.contains("version_conflict_engine_exception"));
            }
            check(got409, "duplicate create must raise 409 version_conflict_engine_exception");

            client.update(u -> u
                .index(idx)
                .id("j1")
                .refresh(Refresh.True)
                .doc(Map.of("price", 175.0)),
                ProductDoc.class
            );
            GetResponse<ProductDoc> g1 = client.get(g -> g.index(idx).id("j1"), ProductDoc.class);
            check(g1.found() && g1.source() != null && Math.abs(g1.source().price - 175.0) < 1e-6, "get updated j1");

            // 4. Bulk + Count + MGet
            BulkResponse bulk = client.bulk(b -> b
                .refresh(Refresh.True)
                .operations(op -> op.index(i -> i
                    .index(idx).id("j2")
                    .document(new ProductDoc("高性能向量检索内核", "ai", 320.0, List.of(0.95, 0.1, 0.0, 0.0)))
                ))
                .operations(op -> op.index(i -> i
                    .index(idx).id("j3")
                    .document(new ProductDoc("分布式列存聚合分析", "jvm", 240.0, List.of(0.0, 1.0, 0.0, 0.0)))
                ))
            );
            check(!bulk.errors(), "bulk errors must be false");
            check(client.count(c -> c.index(idx)).count() == 3L, "count == 3");

            var mget = client.mget(m -> m.index(idx).ids("j1", "j2", "missing"), ProductDoc.class);
            check(mget.docs().size() == 3, "mget 3 docs");

            // 5. Strongly-typed Search: bool + match + range + sort + highlight + aggregations
            SearchResponse<ProductDoc> sr = client.search(s -> s
                .index(aliasName)
                .query(q -> q.bool(b -> b
                    .filter(f -> f.term(t -> t.field("category").value("jvm")))
                    .filter(f -> f.range(r -> r.number(nr -> nr.field("price").gte(150.0))))
                ))
                .sort(so -> so.field(f -> f.field("price").order(SortOrder.Asc)))
                .highlight(h -> h.fields("title", hf -> hf))
                .aggregations("by_cat", a -> a.terms(t -> t.field("category")))
                .aggregations("price_stats", a -> a.stats(st -> st.field("price")))
                .aggregations("uniq_cat", a -> a.cardinality(c -> c.field("category"))),
                ProductDoc.class
            );
            check(sr.hits().total() != null && sr.hits().total().value() == 2L, "typed search total == 2");
            check("j1".equals(sr.hits().hits().get(0).id()), "sorted first hit is j1");
            check(sr.aggregations().get("price_stats").stats().count() == 2L, "stats agg count == 2");
            check(sr.aggregations().get("uniq_cat").cardinality().value() == 1L, "cardinality == 1");

            // 6. PIT + search_after & Scroll
            var pit = client.openPointInTime(p -> p.index(idx).keepAlive(t -> t.time("1m")));
            check(pit.id() != null && !pit.id().isEmpty(), "pit id non-empty");
            var p1 = client.search(s -> s
                .size(1)
                .pit(p -> p.id(pit.id()))
                .sort(so -> so.field(f -> f.field("price").order(SortOrder.Asc))),
                ProductDoc.class
            );
            var p2 = client.search(s -> s
                .size(1)
                .pit(p -> p.id(pit.id()))
                .sort(so -> so.field(f -> f.field("price").order(SortOrder.Asc)))
                .searchAfter(p1.hits().hits().get(0).sort()),
                ProductDoc.class
            );
            check(!p1.hits().hits().get(0).id().equals(p2.hits().hits().get(0).id()), "PIT search_after advanced");
            client.closePointInTime(c -> c.id(pit.id()));

            var sc = client.search(s -> s.index(idx).scroll(t -> t.time("1m")).size(2), ProductDoc.class);
            int scrolled = sc.hits().hits().size();
            String sid = sc.scrollId();
            while (true) {
                final String curSid = sid;
                var nxt = client.scroll(s -> s.scrollId(curSid).scroll(t -> t.time("1m")), ProductDoc.class);
                if (nxt.hits().hits().isEmpty()) break;
                scrolled += nxt.hits().hits().size();
            }
            check(scrolled == 3, "scrolled 3 docs");
            final String finalSid = sid;
            client.clearScroll(c -> c.scrollId(finalSid));

            // 7. Reindex + DeleteByQuery + Cat + 404 ElasticsearchException
            var ri = client.reindex(r -> r
                .refresh(true)
                .source(s -> s.index(idx))
                .dest(d -> d.index(idxCopy))
            );
            check(ri.created() != null && ri.created() == 3L, "reindex created == 3");

            var dbq = client.deleteByQuery(d -> d
                .index(idxCopy)
                .refresh(true)
                .query(q -> q.term(t -> t.field("category").value("ai")))
            );
            check(dbq.deleted() != null && dbq.deleted() == 1L, "delete_by_query deleted == 1");

            var catIdx = client.cat().indices(c -> c.index("compat-java-*"));
            check(catIdx.valueBody().size() >= 2, "cat indices >= 2");

            boolean got404 = false;
            try {
                client.search(s -> s.index("nonexistent-java-index-xyz"), ProductDoc.class);
            } catch (ElasticsearchException ex) {
                got404 = (ex.status() == 404 && "index_not_found_exception".equals(ex.error().type()));
            }
            check(got404, "expected 404 index_not_found_exception");

            // Cleanup
            client.indices().delete(d -> d.index(idx));
            client.indices().delete(d -> d.index(idxCopy));
            System.out.println("[PASS] Java official elasticsearch-java 8.x strongly-typed client compatibility suite passed!");
        } finally {
            transport.close();
            restClient.close();
        }
    }
}
