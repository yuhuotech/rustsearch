import React, { useEffect, useState } from 'react';
import { Gauge, Play } from 'lucide-react';
import { executeRawEsRequest, type RawHttpResult } from '../api';
import type { SearchProfile } from '../types';

const PRESETS: Array<{ label: string; script: string }> = [
  {
    label: '集群握手 & 版本',
    script: 'GET /',
  },
  {
    label: '多节点 & 分片状态',
    script: 'GET /_cat/nodes?v',
  },
  {
    label: '列存分位数 + 管道聚合 + Profile',
    script: `POST /sample-logs/_search
{
  "size": 5,
  "profile": true,
  "query": {
    "bool": {
      "filter": [
        { "range": { "status": { "gte": 200 } } }
      ]
    }
  },
  "aggs": {
    "by_service": {
      "terms": { "field": "service", "size": 10 },
      "aggs": {
        "lat_stats": { "stats": { "field": "latency_ms" } },
        "lat_pcts": { "percentiles": { "field": "latency_ms", "percents": [50, 95, 99] } }
      }
    },
    "overall_avg": {
      "avg_bucket": { "buckets_path": "by_service>lat_stats.avg" }
    }
  }
}`,
  },
  {
    label: 'HNSW 向量 + BM25 RRF 混合检索',
    script: `POST /vec-demo/_search
{
  "profile": true,
  "query": { "match": { "title": "搜索引擎" } },
  "knn": {
    "field": "embedding",
    "query_vector": [0.98, 0.05, 0.0, 0.0],
    "k": 5,
    "num_candidates": 20
  },
  "rank": { "rrf": { "window_size": 20, "rank_constant": 60 } }
}`,
  },
  {
    label: 'BMW Top-K 快速全文检索',
    script: `POST /sample-logs/_search
{
  "size": 10,
  "track_total_hits": false,
  "profile": true,
  "query": {
    "match": {
      "message": "分布式搜索引擎"
    }
  },
  "highlight": {
    "fields": {
      "message": {}
    }
  }
}`,
  },
  {
    label: 'Painless 脚本字段计算',
    script: `POST /sample-logs/_search
{
  "size": 5,
  "script_fields": {
    "latency_sec": {
      "script": {
        "source": "doc['latency_ms'].value / params.div",
        "params": { "div": 1000 }
      }
    }
  },
  "query": { "match_all": {} }
}`,
  },
];

interface Props {
  externalCommand?: string | null;
}

export const DevTools: React.FC<Props> = ({ externalCommand }) => {
  const [editor, setEditor] = useState<string>(PRESETS[2].script);
  const [running, setRunning] = useState(false);
  const [result, setResult] = useState<RawHttpResult | null>(null);
  const [tab, setTab] = useState<'response' | 'profile'>('response');

  useEffect(() => {
    if (externalCommand) {
      setEditor(externalCommand);
    }
  }, [externalCommand]);

  const runCommand = async () => {
    const trimmed = editor.trim();
    if (!trimmed) return;
    const firstNewline = trimmed.indexOf('\n');
    const firstLine = (firstNewline === -1 ? trimmed : trimmed.slice(0, firstNewline)).trim();
    const body = firstNewline === -1 ? '' : trimmed.slice(firstNewline + 1).trim();

    const parts = firstLine.split(/\s+/);
    if (parts.length < 2) {
      setResult({
        status: 400,
        ok: false,
        elapsedMs: 0,
        headers: {},
        bodyText: '格式错误：首行必须是 "<METHOD> <PATH>"，例如 GET /_cat/indices?v',
        bodyJson: null,
      });
      return;
    }

    const [method, path] = parts;
    setRunning(true);
    try {
      const res = await executeRawEsRequest(method, path, body);
      setResult(res);
      if (!res.bodyJson?.profile && tab === 'profile') {
        setTab('response');
      }
    } catch (e: any) {
      setResult({
        status: 0,
        ok: false,
        elapsedMs: 0,
        headers: {},
        bodyText: `请求失败: ${e.message}`,
        bodyJson: null,
      });
    } finally {
      setRunning(false);
    }
  };

  const profile: SearchProfile | null = result?.bodyJson?.profile || null;
  const totalUs = profile ? Math.max(profile.query_time_us + profile.agg_time_us + profile.fetch_time_us, 1) : 1;

  return (
    <div style={{ display: 'flex', flexDirection: 'column', height: 'calc(100vh - 96px)' }}>
      <div className="row" style={{ marginBottom: 12 }}>
        <button className="btn btn-primary" onClick={runCommand} disabled={running}>
          <Play size={14} /> {running ? '执行中...' : '执行请求 (⌘/Ctrl + Enter)'}
        </button>
        {PRESETS.map((p) => (
          <button key={p.label} className="btn btn-sm" onClick={() => setEditor(p.script)}>
            {p.label}
          </button>
        ))}
      </div>

      <div className="grid-2" style={{ flex: 1, minHeight: 0 }}>
        <div className="card" style={{ display: 'flex', flexDirection: 'column', minHeight: 0 }}>
          <div className="card-title">
            <span>ES Console 请求编辑器</span>
            <span className="mono">METHOD /path + JSON / NDJSON</span>
          </div>
          <textarea
            className="code-editor"
            style={{ flex: 1 }}
            value={editor}
            onChange={(e) => setEditor(e.target.value)}
            onKeyDown={(e) => {
              if ((e.metaKey || e.ctrlKey) && e.key === 'Enter') {
                e.preventDefault();
                runCommand();
              }
            }}
            spellCheck={false}
          />
        </div>

        <div className="card" style={{ display: 'flex', flexDirection: 'column', minHeight: 0 }}>
          <div className="space-between" style={{ marginBottom: 10 }}>
            <div className="row">
              <button
                className={`btn btn-sm ${tab === 'response' ? 'btn-primary' : ''}`}
                onClick={() => setTab('response')}
              >
                Response
              </button>
              <button
                className={`btn btn-sm ${tab === 'profile' ? 'btn-primary' : ''}`}
                onClick={() => setTab('profile')}
                disabled={!profile}
              >
                <Gauge size={13} /> Execution Profile
              </button>
            </div>
            {result && (
              <div className="row">
                <span className={`badge ${result.ok ? 'badge-green' : 'badge-red'}`}>
                  HTTP {result.status}
                </span>
                <span className="badge badge-blue">{result.elapsedMs} ms</span>
                {result.headers['x-elastic-product'] && (
                  <span className="badge badge-orange">
                    X-Elastic-Product: {result.headers['x-elastic-product']}
                  </span>
                )}
              </div>
            )}
          </div>

          {!result ? (
            <div style={{ color: 'var(--text-muted)', padding: 24, textAlign: 'center' }}>
              点击「执行请求」或按 Cmd/Ctrl + Enter 发送请求
            </div>
          ) : tab === 'profile' && profile ? (
            <div style={{ overflowY: 'auto', padding: 6 }}>
              <div className="grid-2">
                <div className="card" style={{ background: '#0b101b' }}>
                  <div className="card-title">ZoneMap &amp; Bloom 段剪枝</div>
                  <div className="kpi-val" style={{ color: '#4ade80' }}>
                    {profile.pruned_segments} / {profile.total_segments}
                  </div>
                  <div className="kpi-sub">
                    4096-Doc 块级跳过: {profile.zonemap_skipped_blocks} 块
                  </div>
                </div>
                <div className="card" style={{ background: '#0b101b' }}>
                  <div className="card-title">BMW 倒排跳块 &amp; Filter Cache</div>
                  <div className="kpi-val" style={{ color: '#38bdf8' }}>
                    {profile.bmw_skipped_blocks} / {profile.filter_cache_hits}
                  </div>
                  <div className="kpi-sub">
                    BMW 跳过 128-doc 块 / Filter 缓存命中 · 扫描文档 {profile.scanned_docs}
                  </div>
                </div>
              </div>

              <div className="card mt-16" style={{ background: '#0b101b' }}>
                <div className="card-title">阶段耗时剖析（微秒）</div>
                {[
                  { label: 'Query & Filter (BMW / SIMD / RoaringBitmap / HNSW)', us: profile.query_time_us, color: '#38bdf8' },
                  { label: 'Columnar Aggregations (SIMD 4096-Row / HLL++ / TDigest)', us: profile.agg_time_us, color: '#f97316' },
                  { label: 'Late Materialization (Zstd _source Fetch)', us: profile.fetch_time_us, color: '#22c55e' },
                ].map((stage) => (
                  <div key={stage.label} style={{ marginTop: 12 }}>
                    <div className="space-between" style={{ fontSize: 12.5, marginBottom: 4 }}>
                      <span>{stage.label}</span>
                      <span className="mono">{stage.us} µs ({((stage.us / totalUs) * 100).toFixed(1)}%)</span>
                    </div>
                    <div className="bar-track">
                      <div
                        className="bar-fill"
                        style={{
                          width: `${Math.max(2, (stage.us / totalUs) * 100)}%`,
                          background: stage.color,
                        }}
                      />
                    </div>
                  </div>
                ))}
              </div>
            </div>
          ) : (
            <pre className="pre-json" style={{ flex: 1 }}>
              {result.bodyJson ? JSON.stringify(result.bodyJson, null, 2) : result.bodyText}
            </pre>
          )}
        </div>
      </div>
    </div>
  );
};
