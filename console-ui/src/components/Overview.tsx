import React, { useId, useState } from 'react';
import { Activity, Cpu, Database, HardDrive, Layers, Sparkles, Zap } from 'lucide-react';
import { executeRawEsRequest, formatBytes, formatNumber, formatUptime } from '../api';
import type { MetricPoint, OverviewResponse } from '../types';

interface Props {
  overview: OverviewResponse | null;
  onRefresh: () => void;
  onJumpDiscover: (index: string) => void;
}

function MiniLineChart({
  title,
  unit,
  color,
  points,
  accessor,
}: {
  title: string;
  unit: string;
  color: string;
  points: MetricPoint[];
  accessor: (p: MetricPoint) => number;
}) {
  const rawId = useId();
  const gradId = `grad-${rawId.replace(/[^a-zA-Z0-9_-]/g, '')}`;
  const vals = points.map(accessor);
  const latest = vals.length > 0 ? vals[vals.length - 1] : 0;
  const max = Math.max(...vals, 1);
  const w = 420;
  const h = 110;
  const pad = 8;

  const coords = vals.map((v, i) => {
    const x = vals.length <= 1 ? w - pad : pad + (i / (vals.length - 1)) * (w - pad * 2);
    const y = h - pad - (v / max) * (h - pad * 2);
    return `${x.toFixed(1)},${y.toFixed(1)}`;
  });

  const areaPath =
    coords.length >= 2
      ? `M ${pad},${h - pad} L ${coords.join(' L ')} L ${w - pad},${h - pad} Z`
      : '';

  return (
    <div className="card">
      <div className="card-title">
        <span>{title}</span>
        <span className="mono" style={{ color, fontSize: 13 }}>
          {latest.toFixed(latest < 10 ? 2 : 0)} {unit}
        </span>
      </div>
      {vals.length < 2 ? (
        <div style={{ height: h, display: 'flex', alignItems: 'center', justifyContent: 'center', color: 'var(--text-muted)', fontSize: 12 }}>
          等待实时采样数据点（每 5 秒刷新）...
        </div>
      ) : (
        <svg viewBox={`0 0 ${w} ${h}`} style={{ width: '100%', height: h, display: 'block' }}>
          <defs>
            <linearGradient id={gradId} x1="0" y1="0" x2="0" y2="1">
              <stop offset="0%" stopColor={color} stopOpacity="0.32" />
              <stop offset="100%" stopColor={color} stopOpacity="0.01" />
            </linearGradient>
          </defs>
          <path d={areaPath} fill={`url(#${gradId})`} />
          <polyline fill="none" stroke={color} strokeWidth="2" points={coords.join(' ')} />
        </svg>
      )}
    </div>
  );
}

export const Overview: React.FC<Props> = ({ overview, onRefresh, onJumpDiscover }) => {
  const [seeding, setSeeding] = useState(false);
  const [seedMsg, setSeedMsg] = useState<string | null>(null);

  const seedSampleDataset = async () => {
    setSeeding(true);
    setSeedMsg(null);
    try {
      // Create sample-logs index with built-in Chinese ik_max_word analyzer + 4 shards
      await executeRawEsRequest(
        'PUT',
        '/sample-logs',
        JSON.stringify({
          settings: { number_of_shards: 4 },
          mappings: {
            properties: {
              '@timestamp': { type: 'date' },
              service: { type: 'keyword' },
              level: { type: 'keyword' },
              region: { type: 'keyword' },
              status: { type: 'long' },
              latency_ms: { type: 'double' },
              message: {
                type: 'text',
                analyzer: 'ik_max_word',
                fields: { keyword: { type: 'keyword' } },
              },
            },
          },
        }),
      );

      const services = ['api-gateway', 'order-service', 'payment-core', 'search-engine', 'user-auth'];
      const regions = ['cn-east', 'cn-north', 'us-west', 'ap-south'];
      const messages = [
        '订单支付成功，事务已提交至主库',
        '分布式搜索引擎 RustSearch 向量化聚合命中缓存',
        '网关请求上游支付服务超时 timeout 504',
        '用户登录态校验通过 JWT token verified',
        '商品全文检索命中中文分词索引，耗时极低',
        '数据库连接池达到告警阈值 connection pool high',
      ];
      const now = Date.now();
      const lines: string[] = [];
      for (let i = 0; i < 400; i++) {
        const ts = new Date(now - Math.floor((i / 400) * 6 * 3600 * 1000)).toISOString();
        const isErr = i % 11 === 0;
        const status = isErr ? (i % 2 === 0 ? 504 : 500) : i % 7 === 0 ? 404 : 200;
        const level = status >= 500 ? 'ERROR' : status >= 400 ? 'WARN' : 'INFO';
        lines.push(JSON.stringify({ index: { _index: 'sample-logs', _id: `log-${i}` } }));
        lines.push(
          JSON.stringify({
            '@timestamp': ts,
            service: services[i % services.length],
            region: regions[i % regions.length],
            level,
            status,
            latency_ms: isErr ? 450 + (i % 400) : 2.5 + (i % 35),
            message: messages[i % messages.length],
          }),
        );
      }

      const res = await executeRawEsRequest('POST', '/_bulk?refresh=true', lines.join('\n'));
      if (res.ok) {
        setSeedMsg(`已成功写入 400 条带时间戳与中文日志的演示数据到 sample-logs（耗时 ${res.elapsedMs} ms）`);
        onRefresh();
      } else {
        setSeedMsg(`导入失败: HTTP ${res.status}`);
      }
    } catch (e: any) {
      setSeedMsg(`导入异常: ${e.message}`);
    } finally {
      setSeeding(false);
    }
  };

  if (!overview) {
    return <div className="card">正在连接 RustSearch 节点...</div>;
  }

  const simdLabel = overview.simd.avx512f
    ? 'x86_64 AVX-512'
    : overview.simd.avx2
      ? 'x86_64 AVX2'
      : overview.simd.neon
        ? 'ARM64 NEON'
        : overview.simd.arch;

  return (
    <div>
      <div className="grid-4">
        <div className="card">
          <div className="card-title">
            <span>集群状态</span>
            <Activity size={14} />
          </div>
          <div className="row">
            <span
              className="kpi-val"
              style={{
                color:
                  overview.status === 'red'
                    ? 'var(--red)'
                    : overview.status === 'yellow'
                      ? '#f59e0b'
                      : 'var(--green)',
              }}
            >
              {overview.status.toUpperCase()}
            </span>
            <span className="badge badge-green">ES {overview.es_compat_version} 兼容</span>
          </div>
          <div className="kpi-sub">
            运行时间 {formatUptime(overview.telemetry.uptime_secs)} · 节点 {overview.node_name}
          </div>
        </div>

        <div className="card">
          <div className="card-title">
            <span>活跃文档总数</span>
            <Database size={14} />
          </div>
          <div className="kpi-val">{formatNumber(overview.total_docs)}</div>
          <div className="kpi-sub">
            累计写入 {formatNumber(overview.telemetry.total_indexed_docs)} · 待合并墓碑 {formatNumber(overview.deleted_docs)}
          </div>
        </div>

        <div className="card">
          <div className="card-title">
            <span>索引 / 分片 / 段</span>
            <Layers size={14} />
          </div>
          <div className="kpi-val">
            {overview.index_count} <span style={{ fontSize: 15, color: 'var(--text-muted)' }}>/ {overview.shard_count} / {overview.segment_count}</span>
          </div>
          <div className="kpi-sub">混合 `.rseg` 段（ZoneMap + 倒排 + 列存 + Zstd）</div>
        </div>

        <div className="card">
          <div className="card-title">
            <span>存储体积 &amp; 引擎加速</span>
            <HardDrive size={14} />
          </div>
          <div className="kpi-val">{formatBytes(overview.disk_size_bytes)}</div>
          <div className="kpi-sub row" style={{ marginTop: 6 }}>
            <span className="badge badge-orange"><Cpu size={11} /> {simdLabel}</span>
            <span className="badge badge-blue">Zero-GC</span>
          </div>
        </div>
      </div>

      <div className="grid-2 mt-16">
        <MiniLineChart
          title="查询吞吐 (Search QPS)"
          unit="qps"
          color="#38bdf8"
          points={overview.telemetry.history}
          accessor={(p) => p.search_qps}
        />
        <MiniLineChart
          title="写入吞吐 (Index Rate)"
          unit="docs/s"
          color="#f97316"
          points={overview.telemetry.history}
          accessor={(p) => p.index_docs_per_sec}
        />
      </div>

      <div className="grid-2 mt-16">
        <MiniLineChart
          title="查询平均延迟 (Avg Search Latency)"
          unit="ms"
          color="#22c55e"
          points={overview.telemetry.history}
          accessor={(p) => p.avg_search_ms}
        />
        <div className="card" style={{ display: 'flex', flexDirection: 'column', justifyContent: 'space-between' }}>
          <div>
            <div className="card-title">
              <span>快速体验与零配置迁移</span>
              <Sparkles size={14} />
            </div>
            <p style={{ margin: '4px 0 12px', color: 'var(--text-muted)', lineHeight: 1.6 }}>
              所有现有 Elasticsearch 8.x 客户端（Java / Python / Go / Node.js / Beats）只需把地址改为本节点即可零代码直连，响应自动携带{' '}
              <code className="mono" style={{ color: '#fb923c' }}>X-Elastic-Product: Elasticsearch</code>。
            </p>
          </div>
          <div className="row">
            <button className="btn btn-primary" onClick={seedSampleDataset} disabled={seeding}>
              <Zap size={14} />
              {seeding ? '正在写入...' : '一键导入 400 条演示日志 (sample-logs)'}
            </button>
            {overview.index_count > 0 && (
              <button className="btn" onClick={() => onJumpDiscover('sample-logs')}>
                前往 Discover 探索
              </button>
            )}
          </div>
          {seedMsg && (
            <div className="mt-12" style={{ fontSize: 12.5, color: '#4ade80' }}>
              {seedMsg}
            </div>
          )}
        </div>
      </div>
    </div>
  );
};
