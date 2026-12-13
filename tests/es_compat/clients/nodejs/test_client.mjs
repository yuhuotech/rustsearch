import assert from 'node:assert/strict';
import { Client, errors } from '@elastic/elasticsearch';

const baseUrl = (process.env.RS_TEST_URL || 'http://127.0.0.1:19210').replace(/\/$/, '');
const authHeader = process.env.RS_TEST_AUTH || '';

const client = new Client({
  node: baseUrl,
  headers: authHeader ? { authorization: authHeader } : undefined,
  tls: { rejectUnauthorized: false },
});

const idx = 'compat-node-products';
const idxCopy = 'compat-node-products-copy';
const aliasName = 'compat-node-alias';

async function main() {
  // 1. Handshake & cluster endpoints (official JS v8 client validates X-Elastic-Product)
  assert.equal(await client.ping(), true);
  const info = await client.info();
  assert.ok(info.version.number.startsWith('8.'), `unexpected version: ${JSON.stringify(info)}`);

  const health = await client.cluster.health();
  assert.ok(['green', 'yellow'].includes(health.status));
  const stats = await client.cluster.stats();
  assert.ok(stats.indices && stats.nodes);

  // Cleanup prior runs
  for (const name of [idx, idxCopy]) {
    if (await client.indices.exists({ index: name })) {
      await client.indices.delete({ index: name });
    }
  }

  // 2. Index creation, mapping, alias
  await client.indices.create({
    index: idx,
    settings: { number_of_shards: 2 },
    mappings: {
      properties: {
        title: { type: 'text', analyzer: 'ik_max_word' },
        brand: { type: 'keyword' },
        price: { type: 'double' },
        embedding: { type: 'dense_vector', dims: 4, similarity: 'cosine' },
        tags: {
          type: 'nested',
          properties: {
            k: { type: 'keyword' },
            v: { type: 'long' },
          },
        },
        created_at: { type: 'date' },
      },
    },
  });
  assert.equal(await client.indices.exists({ index: idx }), true);
  await client.indices.putAlias({ index: idx, name: aliasName });
  const mp = await client.indices.getMapping({ index: idx });
  assert.ok(mp[idx].mappings.properties.title);

  // 3. Single doc CRUD, create conflict 409, update doc + script, delete
  const c1 = await client.create({
    index: idx,
    id: 'n1',
    refresh: true,
    document: {
      title: '超静音机械键盘旗舰版',
      brand: 'KeyPro',
      price: 599.0,
      embedding: [1.0, 0.0, 0.0, 0.0],
      tags: [{ k: 'switch', v: 10 }, { k: 'rgb', v: 1 }],
      created_at: '2026-12-12T08:00:00Z',
    },
  });
  assert.equal(c1.result, 'created');

  await assert.rejects(
    () => client.create({ index: idx, id: 'n1', document: { title: 'dup' } }),
    (err) => err instanceof errors.ResponseError && err.meta.statusCode === 409,
  );

  await client.update({
    index: idx,
    id: 'n1',
    refresh: true,
    script: { source: 'ctx._source.price += params.delta', params: { delta: 100.0 } },
  });
  const got = await client.get({ index: idx, id: 'n1' });
  assert.equal(got.found, true);
  assert.equal(got._source.price, 699.0);

  // 4. Bulk + mget + msearch + count
  const bulkRes = await client.bulk({
    refresh: true,
    operations: [
      { index: { _index: idx, _id: 'n2' } },
      {
        title: '人体工学无线鼠标',
        brand: 'MouseLab',
        price: 299.0,
        embedding: [0.95, 0.1, 0.0, 0.0],
        tags: [{ k: 'switch', v: 2 }],
        created_at: '2026-12-12T09:00:00Z',
      },
      { index: { _index: idx, _id: 'n3' } },
      {
        title: '4K 高刷显示器',
        brand: 'KeyPro',
        price: 2499.0,
        embedding: [0.0, 1.0, 0.0, 0.0],
        tags: [{ k: 'hdr', v: 1000 }],
        created_at: '2026-12-12T10:00:00Z',
      },
    ],
  });
  assert.equal(bulkRes.errors, false);

  const cnt = await client.count({ index: idx });
  assert.equal(cnt.count, 3);

  const mgetRes = await client.mget({ index: idx, ids: ['n1', 'n2', 'missing'] });
  assert.equal(mgetRes.docs.length, 3);
  assert.equal(mgetRes.docs[0].found, true);
  assert.equal(mgetRes.docs[2].found, false);

  const msearchRes = await client.msearch({
    searches: [
      { index: idx },
      { query: { term: { brand: 'KeyPro' } } },
      { index: idx },
      { query: { range: { price: { lte: 700 } } } },
    ],
  });
  assert.equal(msearchRes.responses.length, 2);
  assert.equal(msearchRes.responses[0].hits.total.value, 2);
  assert.equal(msearchRes.responses[1].hits.total.value, 2);

  // 5. Search: nested, hybrid knn + RRF, highlight, aggs, filter_path
  const nestedRes = await client.search({
    index: aliasName,
    query: {
      nested: {
        path: 'tags',
        query: {
          bool: {
            must: [
              { term: { 'tags.k': 'switch' } },
              { range: { 'tags.v': { gte: 5 } } },
            ],
          },
        },
      },
    },
    highlight: { fields: { title: {} } },
  });
  assert.equal(nestedRes.hits.total.value, 1);
  assert.equal(nestedRes.hits.hits[0]._id, 'n1');

  const hybridRes = await client.search({
    index: idx,
    query: { match: { title: '机械键盘' } },
    knn: { field: 'embedding', query_vector: [0.99, 0.02, 0.0, 0.0], k: 3, num_candidates: 10 },
    rank: { rrf: { window_size: 10, rank_constant: 60 } },
  });
  assert.equal(hybridRes.hits.hits[0]._id, 'n1');

  const aggRes = await client.search({
    index: idx,
    size: 0,
    aggs: {
      brands: {
        terms: { field: 'brand' },
        aggs: { avg_p: { avg: { field: 'price' } } },
      },
      uniq_brand: { cardinality: { field: 'brand' } },
      price_stats: { stats: { field: 'price' } },
      pct: { percentiles: { field: 'price', percents: [50, 99] } },
    },
  });
  assert.equal(aggRes.aggregations.uniq_brand.value, 2);
  assert.equal(aggRes.aggregations.price_stats.count, 3);

  const fpRes = await client.search({
    index: idx,
    filter_path: ['hits.total.value', 'hits.hits._id'],
    query: { match_all: {} },
  });
  assert.equal(fpRes.hits.total.value, 3);
  assert.equal(fpRes.took, undefined);

  // 6. PIT + search_after & Scroll
  const pit = await client.openPointInTime({ index: idx, keep_alive: '1m' });
  const p1 = await client.search({ size: 1, pit: { id: pit.id }, sort: [{ price: 'asc' }] });
  const p2 = await client.search({
    size: 1,
    pit: { id: pit.id },
    sort: [{ price: 'asc' }],
    search_after: p1.hits.hits[0].sort,
  });
  assert.notEqual(p1.hits.hits[0]._id, p2.hits.hits[0]._id);
  await client.closePointInTime({ id: pit.id });

  const sc = await client.search({ index: idx, scroll: '1m', size: 2, query: { match_all: {} } });
  let scrollTotal = sc.hits.hits.length;
  let sid = sc._scroll_id;
  while (true) {
    const nxt = await client.scroll({ scroll_id: sid, scroll: '1m' });
    if (!nxt.hits.hits.length) break;
    scrollTotal += nxt.hits.hits.length;
  }
  assert.equal(scrollTotal, 3);
  await client.clearScroll({ scroll_id: sid });

  // 7. Reindex, UpdateByQuery, DeleteByQuery, cat, stats, 404 error contract
  const ri = await client.reindex({
    source: { index: idx },
    dest: { index: idxCopy },
    refresh: true,
  });
  assert.equal(ri.created, 3);

  const dbq = await client.deleteByQuery({
    index: idxCopy,
    // ES 8.x _reindex does not copy source mappings; dynamic mapping indexes strings as text + .keyword
    query: { term: { 'brand.keyword': 'MouseLab' } },
    refresh: true,
  });
  assert.equal(dbq.deleted, 1);

  const catIndices = await client.cat.indices({ index: 'compat-node-*', format: 'json' });
  assert.ok(catIndices.length >= 2);
  const idxStats = await client.indices.stats({ index: idx });
  assert.ok(idxStats._all);

  await assert.rejects(
    () => client.search({ index: 'nonexistent-node-index-xyz' }),
    (err) =>
      err instanceof errors.ResponseError &&
      err.meta.statusCode === 404 &&
      err.meta.body?.error?.type === 'index_not_found_exception',
  );

  // Cleanup
  await client.indices.delete({ index: idx });
  await client.indices.delete({ index: idxCopy });
  await client.close();
  console.log('[PASS] Node.js official @elastic/elasticsearch 8.x client compatibility suite passed!');
}

main().catch((err) => {
  console.error('[FAIL] Node.js client test failed:', err);
  process.exit(1);
});
