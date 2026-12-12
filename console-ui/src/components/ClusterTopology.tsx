import React from 'react';
import { Crown, HardDrive, Network, ShieldAlert } from 'lucide-react';
import { formatBytes } from '../api';
import type { ClusterTopologyResponse } from '../types';

interface Props {
  cluster: ClusterTopologyResponse | null;
}

export const ClusterTopology: React.FC<Props> = ({ cluster }) => {
  if (!cluster) {
    return <div className="card">正在加载 OpenRaft 集群拓扑...</div>;
  }

  const breakerPct = Math.min(
    100,
    Math.round((cluster.breaker.used_bytes / Math.max(cluster.breaker.limit_bytes, 1)) * 100),
  );
  const cacheTotal = cluster.cold_cache.hits + cluster.cold_cache.misses;
  const cacheHitPct = cacheTotal > 0 ? Math.round((cluster.cold_cache.hits / cacheTotal) * 100) : 0;
  const routingEntries = Object.entries(cluster.shard_routing);

  return (
    <div>
      <div className="grid-2">
        <div className="card">
          <div className="card-title">
            <span>查询内存熔断器 (Circuit Breaker)</span>
            <ShieldAlert size={14} />
          </div>
          <div className="space-between">
            <span className="kpi-val">{formatBytes(cluster.breaker.used_bytes)}</span>
            <span className="mono" style={{ color: 'var(--text-muted)' }}>
              上限 {formatBytes(cluster.breaker.limit_bytes)} · 熔断次数 {cluster.breaker.tripped_count}
            </span>
          </div>
          <div className="bar-track mt-12">
            <div
              className="bar-fill"
              style={{
                width: `${Math.max(2, breakerPct)}%`,
                background: breakerPct > 80 ? '#ef4444' : '#38bdf8',
              }}
            />
          </div>
        </div>

        <div className="card">
          <div className="card-title">
            <span>冷层对象存储块缓存 (S3 / FS Cold Cache)</span>
            <HardDrive size={14} />
          </div>
          <div className="space-between">
            <span className="kpi-val">{cacheHitPct}% 命中率</span>
            <span className="mono" style={{ color: 'var(--text-muted)' }}>
              已缓存 {cluster.cold_cache.cached_segments} 段 ({formatBytes(cluster.cold_cache.used_bytes)})
            </span>
          </div>
          <div className="kpi-sub">
            Hits: {cluster.cold_cache.hits} · Misses: {cluster.cold_cache.misses} · 上限 {formatBytes(cluster.cold_cache.max_bytes)}
          </div>
        </div>
      </div>

      <div className="card mt-16">
        <div className="card-title">
          <span>OpenRaft 集群节点列表 ({cluster.nodes.length} 节点)</span>
          <Network size={14} />
        </div>
        <table className="table">
          <thead>
            <tr>
              <th>Node ID</th>
              <th>节点名称</th>
              <th>Raft 角色</th>
              <th>HTTP 入口</th>
              <th>内部 Transport (9300)</th>
              <th>节点职责</th>
            </tr>
          </thead>
          <tbody>
            {cluster.nodes.map((n) => {
              const isLeader = cluster.leader_node_id === n.node_id;
              return (
                <tr key={n.node_id}>
                  <td className="mono">#{n.node_id}</td>
                  <td>
                    <strong className="mono">{n.node_name}</strong>{' '}
                    {n.node_id === cluster.self_node_id && <span className="badge badge-blue">SELF</span>}
                  </td>
                  <td>
                    {isLeader ? (
                      <span className="badge badge-orange">
                        <Crown size={11} /> LEADER
                      </span>
                    ) : (
                      <span className="badge badge-green">FOLLOWER</span>
                    )}
                  </td>
                  <td className="mono">{n.http_addr}</td>
                  <td className="mono">{n.transport_addr}</td>
                  <td>
                    <div className="row">
                      {n.roles.map((r) => (
                        <span key={r} className="badge badge-gray">
                          {r}
                        </span>
                      ))}
                    </div>
                  </td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>

      <div className="card mt-16">
        <div className="card-title">
          <span>跨节点分片路由矩阵 (Primary / Replica)</span>
          <span className="mono">{routingEntries.length} 个托管索引</span>
        </div>
        {routingEntries.length === 0 ? (
          <div style={{ color: 'var(--text-muted)', padding: 16 }}>
            当前暂无跨节点分片分配记录（单机自动创建索引默认全部位于本节点）
          </div>
        ) : (
          <table className="table">
            <thead>
              <tr>
                <th>索引名</th>
                <th>分片分布（P=主分片 / R=副本分片）</th>
              </tr>
            </thead>
            <tbody>
              {routingEntries.map(([idx, shards]) => (
                <tr key={idx}>
                  <td className="mono">
                    <strong>{idx}</strong>
                  </td>
                  <td>
                    <div className="row">
                      {Object.entries(shards).map(([sid, assign]) => (
                        <div
                          key={sid}
                          style={{
                            border: '1px solid var(--border)',
                            borderRadius: 6,
                            padding: '4px 8px',
                            background: '#0b101b',
                            fontSize: 12,
                          }}
                          className="mono"
                        >
                          <span style={{ color: '#4ade80' }}>S{sid}: P→N{assign.primary_node}</span>
                          {assign.replica_nodes.length > 0 && (
                            <span style={{ color: '#38bdf8' }}>
                              {' '}
                              R→{assign.replica_nodes.map((r) => `N${r}`).join(',')}
                            </span>
                          )}
                        </div>
                      ))}
                    </div>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </div>
    </div>
  );
};
