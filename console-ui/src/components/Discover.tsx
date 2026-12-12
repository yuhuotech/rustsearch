import React, { useEffect, useMemo, useState } from 'react';
import { ChevronDown, ChevronRight, Download, Search } from 'lucide-react';
import { executeRawEsRequest, formatNumber } from '../api';
import type { IndexSummary, SearchProfile } from '../types';

interface Props {
  indices: IndexSummary[];
  initialIndex?: string;
}

const TIME_RANGES = [
  { label: '全部时间', value: 'all', interval: '1h' },
  { label: '最近 15 分钟', value: 'now-15m', interval: '1m' },
  { label: '最近 1 小时', value: 'now-1h', interval: '5m' },
  { label: '最近 6 小时', value: 'now-6h', interval: '15m' },
  { label: '最近 24 小时', value: 'now-24h', interval: '1h' },
  { label: '最近 7 天', value: 'now-7d', interval: '6h' },
];

export const Discover: React.FC<Props> = ({ indices, initialIndex }) => {
  const [selectedIndex, setSelectedIndex] = useState<string>(initialIndex || '_all');
  const [queryText, setQueryText] = useState<string>('*');
  const [timeRange, setTimeRange] = useState<string>('all');
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [hits, setHits] = useState<any[]>([]);
  const [totalHits, setTotalHits] = useState<number>(0);
  const [tookMs, setTookMs] = useState<number>(0);
  const [profile, setProfile] = useState<SearchProfile | null>(null);
  const [histBuckets, setHistBuckets] = useState<Array<{ key: number; key_as_string: string; doc_count: number }>>([]);
  const [expandedId, setExpandedId] = useState<string | null>(null);
  const [activeFieldStats, setActiveFieldStats] = useState<{
    field: string;
    buckets: Array<{ key: string; doc_count: number }>;
  } | null>(null);

  useEffect(() => {
    if (initialIndex && indices.some((i) => i.name === initialIndex)) {
      setSelectedIndex(initialIndex);
    }
  }, [initialIndex, indices]);

  const currentFields = useMemo(() => {
    if (selectedIndex === '_all') {
      const merged: Record<string, string> = {};
      for (const idx of indices) {
        Object.assign(merged, idx.fields);
      }
      return merged;
    }
    return indices.find((i) => i.name === selectedIndex)?.fields || {};
  }, [indices, selectedIndex]);

  const dateField = useMemo(() => {
    if (currentFields['@timestamp']) return '@timestamp';
    const found = Object.entries(currentFields).find(([, t]) => t.toLowerCase() === 'date');
    return found ? found[0] : null;
  }, [currentFields]);

  const runSearch = async () => {
    setLoading(true);
    setError(null);
    try {
      const must: any[] = [];
      const trimmed = queryText.trim();
      if (trimmed && trimmed !== '*' && trimmed !== '*:*') {
        must.push({ query_string: { query: trimmed } });
      }
      const filter: any[] = [];
      const rangeOpt = TIME_RANGES.find((t) => t.value === timeRange);
      if (dateField && rangeOpt && rangeOpt.value !== 'all') {
        filter.push({ range: { [dateField]: { gte: rangeOpt.value } } });
      }

      const body: any = {
        size: 50,
        profile: true,
        query:
          must.length === 0 && filter.length === 0
            ? { match_all: {} }
            : { bool: { must, filter } },
      };

      if (dateField) {
        body.sort = [{ [dateField]: { order: 'desc' } }];
        body.aggs = {
          timeline: {
            date_histogram: {
              field: dateField,
              fixed_interval: rangeOpt?.interval || '30m',
              min_doc_count: 1,
            },
          },
        };
      }

      const target = selectedIndex === '_all' ? '/_search' : `/${encodeURIComponent(selectedIndex)}/_search`;
      const res = await executeRawEsRequest('POST', target, JSON.stringify(body));
      if (!res.ok) {
        setError(res.bodyJson?.error?.reason || `HTTP ${res.status}`);
        return;
      }
      setHits(res.bodyJson?.hits?.hits || []);
      setTotalHits(res.bodyJson?.hits?.total?.value || 0);
      setTookMs(res.bodyJson?.took ?? res.elapsedMs);
      setProfile(res.bodyJson?.profile || null);
      setHistBuckets(res.bodyJson?.aggregations?.timeline?.buckets || []);
    } catch (e: any) {
      setError(e.message);
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    runSearch();
  }, [selectedIndex, timeRange, dateField]);

  const inspectFieldTerms = async (field: string) => {
    if (activeFieldStats?.field === field) {
      setActiveFieldStats(null);
      return;
    }
    const ft = (currentFields[field] || '').toLowerCase();
    const targetField = ft === 'text' && currentFields[`${field}.keyword`] ? `${field}.keyword` : field;
    const target = selectedIndex === '_all' ? '/_search' : `/${encodeURIComponent(selectedIndex)}/_search`;
    const res = await executeRawEsRequest(
      'POST',
      target,
      JSON.stringify({
        size: 0,
        aggs: { top_vals: { terms: { field: targetField, size: 6 } } },
      }),
    );
    if (res.ok) {
      setActiveFieldStats({
        field,
        buckets: res.bodyJson?.aggregations?.top_vals?.buckets || [],
      });
    }
  };

  const exportJson = () => {
    const blob = new Blob([JSON.stringify(hits.map((h) => h._source), null, 2)], {
      type: 'application/json',
    });
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = `rustsearch-${selectedIndex}-export.json`;
    a.click();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
  };

  const maxBucket = Math.max(...histBuckets.map((b) => b.doc_count), 1);

  return (
    <div>
      <div className="card">
        <div className="row">
          <select
            className="select"
            value={selectedIndex}
            onChange={(e) => setSelectedIndex(e.target.value)}
            style={{ minWidth: 180 }}
          >
            <option value="_all">全部索引 (_all)</option>
            {indices.map((idx) => (
              <option key={idx.name} value={idx.name}>
                {idx.name} ({formatNumber(idx.live_docs)})
              </option>
            ))}
          </select>

          <input
            className="input mono"
            style={{ flex: 1, minWidth: 260 }}
            value={queryText}
            onChange={(e) => setQueryText(e.target.value)}
            onKeyDown={(e) => e.key === 'Enter' && runSearch()}
            placeholder='支持 Lucene 语法，例如: status:500 AND service:payment-core 或 "搜索引擎"'
          />

          {dateField && (
            <select
              className="select"
              value={timeRange}
              onChange={(e) => setTimeRange(e.target.value)}
            >
              {TIME_RANGES.map((t) => (
                <option key={t.value} value={t.value}>
                  {t.label}
                </option>
              ))}
            </select>
          )}

          <button className="btn btn-primary" onClick={runSearch} disabled={loading}>
            <Search size={14} /> {loading ? '查询中...' : '搜索'}
          </button>

          <button className="btn" onClick={exportJson} disabled={hits.length === 0}>
            <Download size={14} /> 导出 JSON
          </button>
        </div>

        <div className="row mt-12" style={{ fontSize: 12.5, color: 'var(--text-muted)' }}>
          <span>
            命中 <strong style={{ color: 'var(--text)' }}>{formatNumber(totalHits)}</strong> 条文档
          </span>
          <span>· 引擎耗时 <strong style={{ color: '#4ade80' }}>{tookMs} ms</strong></span>
          {profile && (
            <span className="badge badge-blue">
              ZoneMap 剪枝: {profile.pruned_segments}/{profile.total_segments} 段跳过 · 查询 {(profile.query_time_us / 1000).toFixed(2)}ms / 聚合 {(profile.agg_time_us / 1000).toFixed(2)}ms
            </span>
          )}
        </div>
        {error && <div className="mt-12" style={{ color: 'var(--red)' }}>{error}</div>}
      </div>

      {histBuckets.length > 0 && (
        <div className="card mt-16">
          <div className="card-title">
            <span>时间分布直方图 ({dateField})</span>
            <span className="mono">{histBuckets.length} buckets</span>
          </div>
          <div style={{ display: 'flex', alignItems: 'flex-end', gap: 3, height: 84, paddingTop: 6 }}>
            {histBuckets.map((b) => {
              const pct = Math.max(4, Math.round((b.doc_count / maxBucket) * 100));
              return (
                <div
                  key={b.key}
                  title={`${b.key_as_string}: ${b.doc_count} docs`}
                  style={{
                    flex: 1,
                    height: `${pct}%`,
                    background: 'linear-gradient(180deg, #f97316, #c2410c)',
                    borderRadius: '3px 3px 0 0',
                    minWidth: 4,
                  }}
                />
              );
            })}
          </div>
        </div>
      )}

      <div style={{ display: 'grid', gridTemplateColumns: '240px minmax(0, 1fr)', gap: 14 }} className="mt-16">
        <div className="card" style={{ maxHeight: 560, overflowY: 'auto' }}>
          <div className="card-title">可用字段 ({Object.keys(currentFields).length})</div>
          {Object.entries(currentFields).length === 0 ? (
            <div style={{ color: 'var(--text-muted)', fontSize: 12 }}>暂无字段</div>
          ) : (
            Object.entries(currentFields).map(([field, ftype]) => (
              <div key={field} style={{ marginBottom: 6 }}>
                <button
                  onClick={() => inspectFieldTerms(field)}
                  style={{
                    width: '100%',
                    display: 'flex',
                    justifyContent: 'space-between',
                    alignItems: 'center',
                    background: activeFieldStats?.field === field ? 'var(--bg-hover)' : 'transparent',
                    border: 'none',
                    color: 'var(--text)',
                    padding: '5px 6px',
                    borderRadius: 6,
                    cursor: 'pointer',
                    fontSize: 12.5,
                  }}
                >
                  <span className="mono" style={{ overflow: 'hidden', textOverflow: 'ellipsis' }}>
                    {field}
                  </span>
                  <span className="badge badge-gray" style={{ fontSize: 10 }}>
                    {ftype}
                  </span>
                </button>
                {activeFieldStats?.field === field && (
                  <div style={{ padding: '6px 8px', background: '#0b101b', borderRadius: 6, marginTop: 4 }}>
                    {activeFieldStats.buckets.length === 0 ? (
                      <div style={{ fontSize: 11, color: 'var(--text-muted)' }}>无列存统计</div>
                    ) : (
                      activeFieldStats.buckets.map((b) => (
                        <div
                          key={b.key}
                          className="space-between"
                          style={{ fontSize: 11.5, padding: '2px 0', cursor: 'pointer' }}
                          onClick={() => setQueryText(`${field}:${b.key}`)}
                        >
                          <span className="mono" style={{ color: '#38bdf8', overflow: 'hidden', textOverflow: 'ellipsis' }}>
                            {b.key}
                          </span>
                          <span className="mono" style={{ color: 'var(--text-muted)' }}>
                            {b.doc_count}
                          </span>
                        </div>
                      ))
                    )}
                  </div>
                )}
              </div>
            ))
          )}
        </div>

        <div className="card" style={{ overflowX: 'auto' }}>
          <table className="table">
            <thead>
              <tr>
                <th style={{ width: 32 }}></th>
                <th style={{ width: 150 }}>Index / ID</th>
                {dateField && <th style={{ width: 190 }}>{dateField}</th>}
                <th>Document _source</th>
              </tr>
            </thead>
            <tbody>
              {hits.length === 0 ? (
                <tr>
                  <td colSpan={4} style={{ textAlign: 'center', color: 'var(--text-muted)', padding: 28 }}>
                    没有匹配的文档
                  </td>
                </tr>
              ) : (
                hits.map((h) => {
                  const rowKey = `${h._index}:${h._id}`;
                  const expanded = expandedId === rowKey;
                  const src = h._source || {};
                  return (
                    <React.Fragment key={rowKey}>
                      <tr onClick={() => setExpandedId(expanded ? null : rowKey)} style={{ cursor: 'pointer' }}>
                        <td>{expanded ? <ChevronDown size={14} /> : <ChevronRight size={14} />}</td>
                        <td>
                          <div className="badge badge-orange">{h._index}</div>
                          <div className="mono" style={{ fontSize: 11.5, color: 'var(--text-muted)', marginTop: 3 }}>
                            {h._id}
                          </div>
                        </td>
                        {dateField && (
                          <td className="mono" style={{ fontSize: 12, color: '#38bdf8' }}>
                            {src[dateField] || '-'}
                          </td>
                        )}
                        <td className="mono" style={{ fontSize: 12, color: '#cbd5e1', maxWidth: 520 }}>
                          {expanded ? (
                            <pre className="pre-json">{JSON.stringify(src, null, 2)}</pre>
                          ) : (
                            <div style={{ overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap', maxWidth: 520 }}>
                              {JSON.stringify(src)}
                            </div>
                          )}
                        </td>
                      </tr>
                    </React.Fragment>
                  );
                })
              )}
            </tbody>
          </table>
        </div>
      </div>
    </div>
  );
};
