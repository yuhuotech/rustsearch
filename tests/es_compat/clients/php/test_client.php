<?php
declare(strict_types=1);

require __DIR__ . '/vendor/autoload.php';

use Elastic\Elasticsearch\ClientBuilder;
use Elastic\Elasticsearch\Exception\ClientResponseException;

function assertTrue(bool $cond, string $msg): void {
    if (!$cond) {
        fwrite(STDERR, "[FAIL][PHP] {$msg}\n");
        exit(1);
    }
}

$baseUrl = rtrim(getenv('RS_TEST_URL') ?: 'http://127.0.0.1:19210', '/');
$authHeader = getenv('RS_TEST_AUTH') ?: '';

$builder = ClientBuilder::create()
    ->setHosts([$baseUrl])
    ->setSSLVerification(false);

if ($authHeader !== '') {
    if (str_starts_with($authHeader, 'Basic ')) {
        $decoded = base64_decode(substr($authHeader, 6));
        [$user, $pass] = explode(':', $decoded, 2);
        $builder->setBasicAuthentication($user, $pass);
    } elseif (str_starts_with($authHeader, 'ApiKey ')) {
        $builder->setApiKey(substr($authHeader, 7));
    }
}

$client = $builder->build();
$idx = 'compat-php-articles';
$idxCopy = 'compat-php-articles-copy';
$alias = 'compat-php-alias';

// 1. Handshake, info, ping, cluster health (official PHP 8.x SDK enforces X-Elastic-Product & compatible-with=8)
assertTrue($client->ping()->asBool() === true, 'ping() must return true');
$info = $client->info()->asArray();
assertTrue(str_starts_with($info['version']['number'] ?? '', '8.'), 'version must start with 8.');

$health = $client->cluster()->health()->asArray();
assertTrue(in_array($health['status'] ?? '', ['green', 'yellow'], true), 'cluster health');

// Cleanup prior runs
foreach ([$idx, $idxCopy] as $name) {
    if ($client->indices()->exists(['index' => $name])->asBool()) {
        $client->indices()->delete(['index' => $name]);
    }
}

// 2. Create index + Mapping + Alias
$client->indices()->create([
    'index' => $idx,
    'body' => [
        'settings' => ['number_of_shards' => 2],
        'mappings' => [
            'properties' => [
                'title' => ['type' => 'text', 'analyzer' => 'ik_max_word'],
                'category' => ['type' => 'keyword'],
                'views' => ['type' => 'long'],
                'embedding' => ['type' => 'dense_vector', 'dims' => 4, 'similarity' => 'cosine'],
            ],
        ],
    ],
]);
assertTrue($client->indices()->exists(['index' => $idx])->asBool(), 'index exists');
$client->indices()->putAlias(['index' => $idx, 'name' => $alias]);

// 3. Single doc CRUD + 409 conflict + script update
$c1 = $client->create([
    'index' => $idx,
    'id' => 'ph1',
    'refresh' => true,
    'body' => [
        'title' => 'PHP 官方 Elasticsearch 8 客户端接入实战',
        'category' => 'backend',
        'views' => 100,
        'embedding' => [1.0, 0.0, 0.0, 0.0],
    ],
])->asArray();
assertTrue(($c1['result'] ?? '') === 'created', 'create ph1');

$got409 = false;
try {
    $client->create(['index' => $idx, 'id' => 'ph1', 'body' => ['title' => 'dup']]);
} catch (ClientResponseException $e) {
    $got409 = ($e->getCode() === 409);
}
assertTrue($got409, 'duplicate create must raise 409');

$client->update([
    'index' => $idx,
    'id' => 'ph1',
    'refresh' => true,
    'body' => ['script' => ['source' => 'ctx._source.views += params.inc', 'params' => ['inc' => 50]]],
]);
$g1 = $client->get(['index' => $idx, 'id' => 'ph1'])->asArray();
assertTrue($g1['found'] === true && $g1['_source']['views'] === 150, 'script updated views == 150');

// 4. Bulk + Count + MGet + MSearch
$bulk = $client->bulk([
    'refresh' => true,
    'body' => [
        ['index' => ['_index' => $idx, '_id' => 'ph2']],
        ['title' => '分布式向量搜索架构', 'category' => 'ai', 'views' => 300, 'embedding' => [0.95, 0.1, 0.0, 0.0]],
        ['index' => ['_index' => $idx, '_id' => 'ph3']],
        ['title' => '高性能列存聚合引擎', 'category' => 'backend', 'views' => 200, 'embedding' => [0.0, 1.0, 0.0, 0.0]],
    ],
])->asArray();
assertTrue(($bulk['errors'] ?? true) === false, 'bulk errors false');
assertTrue(($client->count(['index' => $idx])->asArray()['count'] ?? 0) === 3, 'count == 3');

$mget = $client->mget(['index' => $idx, 'body' => ['ids' => ['ph1', 'ph2', 'missing']]])->asArray();
assertTrue(count($mget['docs']) === 3 && $mget['docs'][2]['found'] === false, 'mget 3 docs');

// 5. Search + Hybrid KNN/RRF + Aggs
$sr = $client->search([
    'index' => $alias,
    'body' => [
        'query' => ['term' => ['category' => 'backend']],
        'sort' => [['views' => 'desc']],
        'aggs' => [
            'by_cat' => ['terms' => ['field' => 'category']],
            'view_stats' => ['stats' => ['field' => 'views']],
            'uniq_cat' => ['cardinality' => ['field' => 'category']],
        ],
    ],
])->asArray();
assertTrue(($sr['hits']['total']['value'] ?? 0) === 2, 'search total == 2');
assertTrue(($sr['hits']['hits'][0]['_id'] ?? '') === 'ph3', 'sorted first hit ph3');
assertTrue(($sr['aggregations']['view_stats']['count'] ?? 0) === 2, 'stats count == 2');

$hybrid = $client->search([
    'index' => $idx,
    'body' => [
        'query' => ['match' => ['title' => '客户端']],
        'knn' => ['field' => 'embedding', 'query_vector' => [0.99, 0.02, 0.0, 0.0], 'k' => 3, 'num_candidates' => 10],
        'rank' => ['rrf' => ['window_size' => 10, 'rank_constant' => 60]],
    ],
])->asArray();
assertTrue(($hybrid['hits']['hits'][0]['_id'] ?? '') === 'ph1', 'hybrid hit ph1');

// 6. PIT + search_after & Scroll
$pit = $client->openPointInTime(['index' => $idx, 'keep_alive' => '1m'])->asArray();
$pitId = $pit['id'] ?? '';
assertTrue($pitId !== '', 'pit id non-empty');
$p1 = $client->search([
    'body' => ['size' => 1, 'pit' => ['id' => $pitId], 'sort' => [['views' => 'asc']]],
])->asArray();
$p2 = $client->search([
    'body' => [
        'size' => 1,
        'pit' => ['id' => $pitId],
        'sort' => [['views' => 'asc']],
        'search_after' => $p1['hits']['hits'][0]['sort'],
    ],
])->asArray();
assertTrue($p1['hits']['hits'][0]['_id'] !== $p2['hits']['hits'][0]['_id'], 'pit search_after');
$client->closePointInTime(['body' => ['id' => $pitId]]);

$sc = $client->search([
    'index' => $idx,
    'scroll' => '1m',
    'size' => 2,
    'body' => ['query' => ['match_all' => new stdClass()]],
])->asArray();
$scrolled = count($sc['hits']['hits']);
$sid = $sc['_scroll_id'];
while (true) {
    $nxt = $client->scroll(['body' => ['scroll_id' => $sid, 'scroll' => '1m']])->asArray();
    if (empty($nxt['hits']['hits'])) break;
    $scrolled += count($nxt['hits']['hits']);
}
assertTrue($scrolled === 3, "scrolled 3 docs, got {$scrolled}");
$client->clearScroll(['body' => ['scroll_id' => $sid]]);

// 7. Reindex + DeleteByQuery + Cat + 404 error contract
$ri = $client->reindex([
    'refresh' => true,
    'body' => ['source' => ['index' => $idx], 'dest' => ['index' => $idxCopy]],
])->asArray();
assertTrue(($ri['created'] ?? 0) === 3, 'reindex 3 docs');

$dbq = $client->deleteByQuery([
    'index' => $idxCopy,
    'refresh' => true,
    'body' => ['query' => ['term' => ['category' => 'ai']]],
])->asArray();
assertTrue(($dbq['deleted'] ?? 0) === 1, 'deleteByQuery 1 doc');

$catIdx = $client->cat()->indices(['index' => 'compat-php-*', 'format' => 'json'])->asArray();
assertTrue(count($catIdx) >= 2, 'cat indices >= 2');

$got404 = false;
try {
    $client->search(['index' => 'nonexistent-php-index-xyz']);
} catch (ClientResponseException $e) {
    $body = json_decode((string)$e->getResponse()->getBody(), true);
    $got404 = ($e->getCode() === 404 && ($body['error']['type'] ?? '') === 'index_not_found_exception');
}
assertTrue($got404, 'expected 404 index_not_found_exception');

// Cleanup
$client->indices()->delete(['index' => $idx]);
$client->indices()->delete(['index' => $idxCopy]);
echo "[PASS] PHP official elasticsearch/elasticsearch 8.x client compatibility suite passed!\n";
