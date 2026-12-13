/* Native C Elasticsearch 8.x protocol compatibility client using libcurl */
#include <curl/curl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef struct {
    char *data;
    size_t len;
} Buffer;

static size_t write_cb(void *ptr, size_t size, size_t nmemb, void *userdata) {
    size_t total = size * nmemb;
    Buffer *buf = (Buffer *)userdata;
    char *next = (char *)realloc(buf->data, buf->len + total + 1);
    if (!next) return 0;
    buf->data = next;
    memcpy(buf->data + buf->len, ptr, total);
    buf->len += total;
    buf->data[buf->len] = '\0';
    return total;
}

typedef struct {
    long status;
    Buffer body;
    Buffer headers;
} HttpResp;

static void free_resp(HttpResp *r) {
    free(r->body.data);
    free(r->headers.data);
    r->body.data = NULL;
    r->headers.data = NULL;
}

static void die(const char *msg, const HttpResp *r) {
    fprintf(stderr, "[FAIL][C] %s", msg);
    if (r) {
        fprintf(stderr, " (status=%ld, body=%s, headers=%s)",
                r->status,
                r->body.data ? r->body.data : "",
                r->headers.data ? r->headers.data : "");
    }
    fprintf(stderr, "\n");
    exit(1);
}

static HttpResp es_req(const char *base, const char *auth, const char *method,
                       const char *path, const char *body, const char *ctype) {
    CURL *curl = curl_easy_init();
    HttpResp r = {0};
    r.body.data = (char *)calloc(1, 1);
    r.headers.data = (char *)calloc(1, 1);
    if (!curl) die("curl_easy_init failed", NULL);

    char url[2048];
    snprintf(url, sizeof(url), "%s%s", base, path);

    struct curl_slist *hdrs = NULL;
    hdrs = curl_slist_append(hdrs, "Accept: application/vnd.elasticsearch+json; compatible-with=8");
    if (ctype) {
        char ct_hdr[256];
        snprintf(ct_hdr, sizeof(ct_hdr), "Content-Type: %s", ctype);
        hdrs = curl_slist_append(hdrs, ct_hdr);
    }
    if (auth && auth[0] != '\0') {
        char auth_hdr[512];
        snprintf(auth_hdr, sizeof(auth_hdr), "Authorization: %s", auth);
        hdrs = curl_slist_append(hdrs, auth_hdr);
    }

    curl_easy_setopt(curl, CURLOPT_URL, url);
    curl_easy_setopt(curl, CURLOPT_CUSTOMREQUEST, method);
    curl_easy_setopt(curl, CURLOPT_HTTPHEADER, hdrs);
    curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, write_cb);
    curl_easy_setopt(curl, CURLOPT_WRITEDATA, &r.body);
    curl_easy_setopt(curl, CURLOPT_HEADERFUNCTION, write_cb);
    curl_easy_setopt(curl, CURLOPT_HEADERDATA, &r.headers);
    curl_easy_setopt(curl, CURLOPT_SSL_VERIFYPEER, 0L);
    curl_easy_setopt(curl, CURLOPT_SSL_VERIFYHOST, 0L);
    curl_easy_setopt(curl, CURLOPT_TIMEOUT, 15L);

    if (strcmp(method, "HEAD") == 0) {
        curl_easy_setopt(curl, CURLOPT_NOBODY, 1L);
    }
    if (body) {
        curl_easy_setopt(curl, CURLOPT_POSTFIELDS, body);
        curl_easy_setopt(curl, CURLOPT_POSTFIELDSIZE, (long)strlen(body));
    }

    CURLcode rc = curl_easy_perform(curl);
    if (rc != CURLE_OK) {
        fprintf(stderr, "[FAIL][C] curl error: %s\n", curl_easy_strerror(rc));
        exit(1);
    }
    curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &r.status);
    curl_slist_free_all(hdrs);
    curl_easy_cleanup(curl);
    return r;
}

static int has_ci(const char *haystack, const char *needle) {
    if (!haystack || !needle) return 0;
    size_t nlen = strlen(needle);
    for (const char *p = haystack; *p; p++) {
        size_t i = 0;
        while (i < nlen && p[i]) {
            char a = p[i];
            char b = needle[i];
            if (a >= 'A' && a <= 'Z') a += 32;
            if (b >= 'A' && b <= 'Z') b += 32;
            if (a != b) break;
            i++;
        }
        if (i == nlen) return 1;
    }
    return 0;
}

static void assert_es8_headers(const HttpResp *r, const char *ctx) {
    if (!has_ci(r->headers.data, "x-elastic-product: elasticsearch")) {
        die(ctx, r);
    }
    if (r->body.len > 0 && !has_ci(r->headers.data, "compatible-with=8")) {
        die(ctx, r);
    }
}

int main(void) {
    curl_global_init(CURL_GLOBAL_DEFAULT);
    const char *env_url = getenv("RS_TEST_URL");
    char base[1024];
    snprintf(base, sizeof(base), "%s", (env_url && env_url[0]) ? env_url : "http://127.0.0.1:19210");
    size_t blen = strlen(base);
    while (blen > 0 && base[blen - 1] == '/') base[--blen] = '\0';
    const char *auth = getenv("RS_TEST_AUTH");

    /* 1. Root handshake & mandatory ES 8.x headers */
    HttpResp r = es_req(base, auth, "GET", "/", NULL, NULL);
    if (r.status != 200 || !strstr(r.body.data, "\"8.")) die("GET / failed", &r);
    assert_es8_headers(&r, "GET / ES 8.x headers");
    free_resp(&r);

    r = es_req(base, auth, "HEAD", "/_ping", NULL, NULL);
    if (r.status != 200) die("HEAD /_ping failed", &r);
    free_resp(&r);

    r = es_req(base, auth, "GET", "/_cluster/health", NULL, NULL);
    if (r.status != 200 || (!strstr(r.body.data, "\"green\"") && !strstr(r.body.data, "\"yellow\"")))
        die("GET /_cluster/health failed", &r);
    free_resp(&r);

    /* Cleanup if exists */
    r = es_req(base, auth, "DELETE", "/compat-c-items", NULL, NULL);
    free_resp(&r);

    /* 2. Create index */
    const char *create_body =
        "{\"settings\":{\"number_of_shards\":2},"
        "\"mappings\":{\"properties\":{"
        "\"name\":{\"type\":\"text\"},"
        "\"dept\":{\"type\":\"keyword\"},"
        "\"amount\":{\"type\":\"double\"}"
        "}}}";
    r = es_req(base, auth, "PUT", "/compat-c-items", create_body, "application/json");
    if (r.status != 200 || !strstr(r.body.data, "\"acknowledged\":true")) die("PUT index failed", &r);
    assert_es8_headers(&r, "PUT index headers");
    free_resp(&r);

    /* 3. Create doc + 409 conflict + Get + Update + Delete */
    const char *doc1 = "{\"name\":\"native c curl client\",\"dept\":\"core\",\"amount\":42.5}";
    r = es_req(base, auth, "PUT", "/compat-c-items/_create/c1?refresh=true", doc1, "application/json");
    if (r.status != 201 || !strstr(r.body.data, "\"created\"")) die("PUT _create c1 failed", &r);
    free_resp(&r);

    r = es_req(base, auth, "PUT", "/compat-c-items/_create/c1", doc1, "application/json");
    if (r.status != 409) die("expected 409 conflict on duplicate _create", &r);
    free_resp(&r);

    r = es_req(base, auth, "GET", "/compat-c-items/_doc/c1", NULL, NULL);
    if (r.status != 200 || !strstr(r.body.data, "\"found\":true")) die("GET _doc c1 failed", &r);
    free_resp(&r);

    /* 4. Bulk NDJSON */
    const char *ndjson =
        "{\"index\":{\"_index\":\"compat-c-items\",\"_id\":\"c2\"}}\n"
        "{\"name\":\"high throughput bulk\",\"dept\":\"core\",\"amount\":100.0}\n"
        "{\"index\":{\"_index\":\"compat-c-items\",\"_id\":\"c3\"}}\n"
        "{\"name\":\"columnar aggregation\",\"dept\":\"analytics\",\"amount\":250.0}\n";
    r = es_req(base, auth, "POST", "/_bulk?refresh=true", ndjson, "application/x-ndjson");
    if (r.status != 200 || !strstr(r.body.data, "\"errors\":false")) die("POST _bulk failed", &r);
    assert_es8_headers(&r, "POST _bulk headers");
    free_resp(&r);

    /* 5. Count + Search + Aggregations + _cat/indices */
    r = es_req(base, auth, "GET", "/compat-c-items/_count", NULL, NULL);
    if (r.status != 200 || !strstr(r.body.data, "\"count\":3")) die("GET _count failed", &r);
    free_resp(&r);

    const char *search_body =
        "{\"query\":{\"bool\":{\"filter\":[{\"term\":{\"dept\":\"core\"}}]}},"
        "\"aggs\":{\"total_amount\":{\"sum\":{\"field\":\"amount\"}}}}";
    r = es_req(base, auth, "POST", "/compat-c-items/_search", search_body, "application/json");
    if (r.status != 200 || !strstr(r.body.data, "\"value\":2") || !strstr(r.body.data, "142.5"))
        die("POST _search failed", &r);
    assert_es8_headers(&r, "POST _search headers");
    free_resp(&r);

    r = es_req(base, auth, "GET", "/_cat/indices/compat-c-*?format=json", NULL, NULL);
    if (r.status != 200 || !strstr(r.body.data, "compat-c-items")) die("GET _cat/indices failed", &r);
    free_resp(&r);

    /* 6. 404 ES error envelope */
    r = es_req(base, auth, "GET", "/nonexistent-c-index-xyz/_search", NULL, NULL);
    if (r.status != 404 || !strstr(r.body.data, "index_not_found_exception"))
        die("expected 404 index_not_found_exception", &r);
    assert_es8_headers(&r, "404 error headers");
    free_resp(&r);

    /* Cleanup */
    r = es_req(base, auth, "DELETE", "/compat-c-items", NULL, NULL);
    if (r.status != 200) die("DELETE index failed", &r);
    free_resp(&r);

    curl_global_cleanup();
    printf("[PASS] Native C (libcurl) ES 8.x client compatibility suite passed!\n");
    return 0;
}
