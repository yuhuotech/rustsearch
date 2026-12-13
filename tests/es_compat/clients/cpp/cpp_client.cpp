// Native C++17 Elasticsearch 8.x protocol compatibility client using libcurl
#include <algorithm>
#include <cctype>
#include <cstdlib>
#include <curl/curl.h>
#include <iostream>
#include <sstream>
#include <stdexcept>
#include <string>
#include <vector>

struct HttpResponse {
    long status = 0;
    std::string body;
    std::string headers;
};

static size_t append_cb(void* ptr, size_t size, size_t nmemb, void* userdata) {
    auto* out = static_cast<std::string*>(userdata);
    out->append(static_cast<const char*>(ptr), size * nmemb);
    return size * nmemb;
}

class EsCppClient {
public:
    EsCppClient(std::string base, std::string auth)
        : base_(std::move(base)), auth_(std::move(auth)) {
        while (!base_.empty() && base_.back() == '/') base_.pop_back();
    }

    HttpResponse request(const std::string& method, const std::string& path,
                         const std::string& body = "",
                         const std::string& content_type = "application/vnd.elasticsearch+json; compatible-with=8") const {
        CURL* curl = curl_easy_init();
        if (!curl) throw std::runtime_error("curl_easy_init failed");

        HttpResponse resp;
        std::string url = base_ + path;
        struct curl_slist* hdrs = nullptr;
        hdrs = curl_slist_append(hdrs, "Accept: application/vnd.elasticsearch+json; compatible-with=8");
        if (!body.empty() && !content_type.empty()) {
            hdrs = curl_slist_append(hdrs, ("Content-Type: " + content_type).c_str());
        }
        if (!auth_.empty()) {
            hdrs = curl_slist_append(hdrs, ("Authorization: " + auth_).c_str());
        }

        curl_easy_setopt(curl, CURLOPT_URL, url.c_str());
        curl_easy_setopt(curl, CURLOPT_CUSTOMREQUEST, method.c_str());
        curl_easy_setopt(curl, CURLOPT_HTTPHEADER, hdrs);
        curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, append_cb);
        curl_easy_setopt(curl, CURLOPT_WRITEDATA, &resp.body);
        curl_easy_setopt(curl, CURLOPT_HEADERFUNCTION, append_cb);
        curl_easy_setopt(curl, CURLOPT_HEADERDATA, &resp.headers);
        curl_easy_setopt(curl, CURLOPT_SSL_VERIFYPEER, 0L);
        curl_easy_setopt(curl, CURLOPT_SSL_VERIFYHOST, 0L);
        curl_easy_setopt(curl, CURLOPT_TIMEOUT, 15L);

        if (method == "HEAD") {
            curl_easy_setopt(curl, CURLOPT_NOBODY, 1L);
        }
        if (!body.empty()) {
            curl_easy_setopt(curl, CURLOPT_POSTFIELDS, body.data());
            curl_easy_setopt(curl, CURLOPT_POSTFIELDSIZE, static_cast<long>(body.size()));
        }

        CURLcode rc = curl_easy_perform(curl);
        if (rc != CURLE_OK) {
            curl_slist_free_all(hdrs);
            curl_easy_cleanup(curl);
            throw std::runtime_error(std::string("curl perform failed: ") + curl_easy_strerror(rc));
        }
        curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &resp.status);
        curl_slist_free_all(hdrs);
        curl_easy_cleanup(curl);
        return resp;
    }

private:
    std::string base_;
    std::string auth_;
};

static std::string to_lower(std::string s) {
    std::transform(s.begin(), s.end(), s.begin(), [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
    return s;
}

static void expect(bool cond, const std::string& msg, const HttpResponse* r = nullptr) {
    if (!cond) {
        std::ostringstream oss;
        oss << "[FAIL][C++] " << msg;
        if (r) {
            oss << " (status=" << r->status << ", body=" << r->body << ")";
        }
        throw std::runtime_error(oss.str());
    }
}

static void assert_es8_headers(const HttpResponse& r, const std::string& ctx) {
    std::string lh = to_lower(r.headers);
    expect(lh.find("x-elastic-product: elasticsearch") != std::string::npos, ctx + ": missing X-Elastic-Product", &r);
    if (!r.body.empty()) {
        expect(lh.find("compatible-with=8") != std::string::npos, ctx + ": missing compatible-with=8", &r);
    }
}

static std::string extract_json_string_field(const std::string& json, const std::string& key) {
    std::string pat = "\"" + key + "\":\"";
    auto pos = json.find(pat);
    if (pos == std::string::npos) return "";
    pos += pat.size();
    auto end = json.find('"', pos);
    if (end == std::string::npos) return "";
    return json.substr(pos, end - pos);
}

int main() {
    curl_global_init(CURL_GLOBAL_DEFAULT);
    try {
        const char* env_url = std::getenv("RS_TEST_URL");
        const char* env_auth = std::getenv("RS_TEST_AUTH");
        EsCppClient es(env_url && env_url[0] ? env_url : "http://127.0.0.1:19210",
                       env_auth ? env_auth : "");

        const std::string idx = "compat-cpp-docs";
        const std::string idx_copy = "compat-cpp-docs-copy";
        const std::string pipe = "compat-cpp-pipe";

        // Cleanup
        es.request("DELETE", "/" + idx);
        es.request("DELETE", "/" + idx_copy);

        // 1. Handshake & pipeline simulate
        auto r = es.request("GET", "/");
        expect(r.status == 200 && r.body.find("\"8.") != std::string::npos, "GET /", &r);
        assert_es8_headers(r, "GET /");

        r = es.request("PUT", "/_ingest/pipeline/" + pipe,
                       R"({"processors":[{"lowercase":{"field":"tag"}},{"set":{"field":"sdk","value":"cpp17"}}]})");
        expect(r.status == 200, "PUT pipeline", &r);

        r = es.request("POST", "/_ingest/pipeline/" + pipe + "/_simulate",
                       R"({"docs":[{"_source":{"tag":"ENGINE"}}]})");
        expect(r.status == 200 && r.body.find("\"engine\"") != std::string::npos, "simulate pipeline", &r);

        // 2. Create index with dense_vector + nested
        r = es.request("PUT", "/" + idx, R"({
            "settings": {"number_of_shards": 2},
            "mappings": {
                "properties": {
                    "title": {"type": "text", "analyzer": "ik_max_word"},
                    "tag": {"type": "keyword"},
                    "score": {"type": "double"},
                    "vec": {"type": "dense_vector", "dims": 4, "similarity": "cosine"},
                    "parts": {"type": "nested", "properties": {"k": {"type": "keyword"}, "n": {"type": "long"}}}
                }
            }
        })");
        expect(r.status == 200, "PUT index", &r);

        // 3. Bulk with pipeline + Painless script update + mget + msearch
        std::string ndjson =
            "{\"index\":{\"_index\":\"" + idx + "\",\"_id\":\"p1\"}}\n"
            "{\"title\":\"C++17 原生搜索引擎检索\",\"tag\":\"SEARCH\",\"score\":10.0,\"vec\":[1,0,0,0],\"parts\":[{\"k\":\"x\",\"n\":9}]}\n"
            "{\"index\":{\"_index\":\"" + idx + "\",\"_id\":\"p2\"}}\n"
            "{\"title\":\"SIMD 向量量化索引\",\"tag\":\"VECTOR\",\"score\":20.0,\"vec\":[0.95,0.1,0,0],\"parts\":[{\"k\":\"x\",\"n\":2}]}\n"
            "{\"index\":{\"_index\":\"" + idx + "\",\"_id\":\"p3\"}}\n"
            "{\"title\":\"冷热分层存储内核\",\"tag\":\"STORAGE\",\"score\":30.0,\"vec\":[0,1,0,0],\"parts\":[{\"k\":\"y\",\"n\":5}]}\n";
        r = es.request("POST", "/_bulk?refresh=true&pipeline=" + pipe, ndjson, "application/x-ndjson");
        expect(r.status == 200 && r.body.find("\"errors\":false") != std::string::npos, "bulk", &r);

        r = es.request("POST", "/" + idx + "/_update/p1?refresh=true",
                       R"({"script":{"source":"ctx._source.score += params.v","params":{"v":5.0}}})");
        expect(r.status == 200, "script update", &r);

        r = es.request("POST", "/" + idx + "/_mget", R"({"ids":["p1","p2","nope"]})");
        expect(r.status == 200 && r.body.find("\"sdk\":\"cpp17\"") != std::string::npos &&
                   r.body.find("\"found\":false") != std::string::npos,
               "mget", &r);

        std::string msearch_ndjson =
            "{\"index\":\"" + idx + "\"}\n"
            "{\"query\":{\"term\":{\"tag\":\"search\"}}}\n"
            "{\"index\":\"" + idx + "\"}\n"
            "{\"query\":{\"range\":{\"score\":{\"gte\":20}}}}\n";
        r = es.request("POST", "/_msearch", msearch_ndjson, "application/x-ndjson");
        expect(r.status == 200 && r.body.find("\"responses\"") != std::string::npos, "msearch", &r);

        // 4. Hybrid KNN + RRF + Nested + Validate + Explain + filter_path
        r = es.request("POST", "/" + idx + "/_search", R"({
            "query": {"match": {"title": "搜索引擎"}},
            "knn": {"field": "vec", "query_vector": [0.99, 0.01, 0, 0], "k": 3, "num_candidates": 10},
            "rank": {"rrf": {"window_size": 10, "rank_constant": 60}}
        })");
        expect(r.status == 200 && r.body.find("\"_id\":\"p1\"") != std::string::npos, "hybrid search", &r);
        assert_es8_headers(r, "hybrid search");

        r = es.request("POST", "/" + idx + "/_validate/query?explain=true",
                       R"({"query":{"term":{"tag":"search"}}})");
        expect(r.status == 200 && r.body.find("\"valid\":true") != std::string::npos, "validate query", &r);

        r = es.request("POST", "/" + idx + "/_explain/p1",
                       R"({"query":{"term":{"tag":"search"}}})");
        expect(r.status == 200 && r.body.find("\"matched\":true") != std::string::npos, "explain doc", &r);

        r = es.request("POST", "/" + idx + "/_search?filter_path=hits.total.value",
                       R"({"query":{"match_all":{}}})");
        expect(r.status == 200 && r.body.find("\"value\":3") != std::string::npos &&
                   r.body.find("\"took\"") == std::string::npos,
               "filter_path", &r);

        // 5. PIT + search_after & Scroll
        r = es.request("POST", "/" + idx + "/_pit?keep_alive=1m");
        expect(r.status == 200, "create pit", &r);
        std::string pit_id = extract_json_string_field(r.body, "id");
        expect(!pit_id.empty(), "pit id non-empty", &r);

        r = es.request("POST", "/_search",
                       "{\"size\":1,\"pit\":{\"id\":\"" + pit_id + "\"},\"sort\":[{\"score\":\"asc\"}]}");
        expect(r.status == 200 && r.body.find("\"_id\":\"p1\"") != std::string::npos, "pit page 1", &r);

        r = es.request("DELETE", "/_pit", "{\"id\":\"" + pit_id + "\"}");
        expect(r.status == 200, "delete pit", &r);

        r = es.request("POST", "/" + idx + "/_search?scroll=1m",
                       R"({"size":2,"query":{"match_all":{}}})");
        expect(r.status == 200, "scroll init", &r);
        std::string sid = extract_json_string_field(r.body, "_scroll_id");
        expect(!sid.empty(), "scroll id non-empty", &r);

        r = es.request("POST", "/_search/scroll",
                       "{\"scroll\":\"1m\",\"scroll_id\":\"" + sid + "\"}");
        expect(r.status == 200, "scroll next", &r);
        r = es.request("DELETE", "/_search/scroll", "{\"scroll_id\":\"" + sid + "\"}");
        expect(r.status == 200, "scroll clear", &r);

        // 6. Reindex + DeleteByQuery + Close/Open + Cleanup
        r = es.request("POST", "/_reindex?refresh=true",
                       "{\"source\":{\"index\":\"" + idx + "\"},\"dest\":{\"index\":\"" + idx_copy + "\"}}");
        expect(r.status == 200 && r.body.find("\"created\":3") != std::string::npos, "reindex", &r);

        r = es.request("POST", "/" + idx_copy + "/_delete_by_query?refresh=true",
                       R"({"query":{"term":{"tag":"storage"}}})");
        expect(r.status == 200 && r.body.find("\"deleted\":1") != std::string::npos, "delete_by_query", &r);

        r = es.request("POST", "/" + idx_copy + "/_close");
        expect(r.status == 200, "close index", &r);
        r = es.request("POST", "/" + idx_copy + "/_search", R"({"query":{"match_all":{}}})");
        expect(r.status == 400, "closed index rejects search", &r);
        r = es.request("POST", "/" + idx_copy + "/_open");
        expect(r.status == 200, "open index", &r);

        expect(es.request("DELETE", "/" + idx).status == 200, "delete idx");
        expect(es.request("DELETE", "/" + idx_copy).status == 200, "delete idx_copy");
        expect(es.request("DELETE", "/_ingest/pipeline/" + pipe).status == 200, "delete pipeline");

        std::cout << "[PASS] Native C++17 (libcurl) ES 8.x client compatibility suite passed!\n";
        curl_global_cleanup();
        return 0;
    } catch (const std::exception& ex) {
        std::cerr << ex.what() << "\n";
        curl_global_cleanup();
        return 1;
    }
}
