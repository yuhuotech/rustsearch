import React, { useState } from 'react';
import { FileCode2, Layers, Plus, RefreshCw, Trash2 } from 'lucide-react';
import { executeRawEsRequest, formatBytes, formatNumber } from '../api';
import type { IndexSummary } from '../types';

interface Props {
  indices: IndexSummary[];
  onRefresh: () => void;
}

export const Indices: React.FC<Props> = ({ indices, onRefresh }) => {
  const [showCreate, setShowCreate] = useState(false);
  const [newName, setNewName] = useState('');
  const [newShards, setNewShards] = useState(2);
  const [newMapping, setNewMapping] = useState(
    JSON.stringify(
      {
        properties: {
          '@timestamp': { type: 'date' },
          title: { type: 'text', analyzer: 'ik_max_word' },
          category: { type: 'keyword' },
          price: { type: 'double' },
        },
      },
      null,
      2,
    ),
  );
  const [busyMsg, setBusyMsg] = useState<string | null>(null);
  const [inspectIdx, setInspectIdx] = useState<{ name: string; meta: any } | null>(null);
  const [expandedShards, setExpandedShards] = useState<string | null>(null);

  const handleCreate = async () => {
    if (!newName.trim()) return;
    setBusyMsg(null);
    try {
      const mappingObj = newMapping.trim() ? JSON.parse(newMapping) : {};
      const res = await executeRawEsRequest(
        'PUT',
        `/${encodeURIComponent(newName.trim())}`,
        JSON.stringify({
          settings: { number_of_shards: Number(newShards) || 1 },
          mappings: mappingObj,
        }),
      );
      if (!res.ok) {
        setBusyMsg(res.bodyJson?.error?.reason || `创建失败 HTTP ${res.status}`);
        return;
      }
      setShowCreate(false);
      setNewName('');
      onRefresh();
    } catch (e: any) {
      setBusyMsg(`JSON 格式错误: ${e.message}`);
    }
  };

  const triggerAction = async (method: string, path: string, label: string) => {
    setBusyMsg(`正在执行 ${label}...`);
    const res = await executeRawEsRequest(method, path);
    if (res.ok) {
      setBusyMsg(`${label} 完成 (${res.elapsedMs} ms)`);
      onRefresh();
    } else {
      setBusyMsg(`${label} 失败: ${res.bodyJson?.error?.reason || res.status}`);
    }
  };

  const inspectMapping = async (name: string) => {
    const res = await executeRawEsRequest('GET', `/${encodeURIComponent(name)}`);
    if (res.ok) {
      setInspectIdx({ name, meta: res.bodyJson });
    }
  };

  return (
    <div>
      <div className="space-between" style={{ marginBottom: 14 }}>
        <div className="row">
          <button className="btn btn-primary" onClick={() => setShowCreate(true)}>
            <Plus size={14} /> 新建索引
          </button>
          <button className="btn" onClick={() => triggerAction('POST', '/_refresh', '全局 Refresh')}>
            <RefreshCw size={14} /> 全局 Refresh
          </button>
        </div>
        {busyMsg && <span className="badge badge-blue">{busyMsg}</span>}
      </div>

      <div className="card" style={{ overflowX: 'auto' }}>
        <table className="table">
          <thead>
            <tr>
              <th>健康</th>
              <th>索引名</th>
              <th>分片</th>
              <th>段数 (.rseg)</th>
              <th>活跃文档</th>
              <th>已删墓碑</th>
              <th>磁盘体积</th>
              <th>操作</th>
            </tr>
          </thead>
          <tbody>
            {indices.length === 0 ? (
              <tr>
                <td colSpan={8} style={{ textAlign: 'center', color: 'var(--text-muted)', padding: 28 }}>
                  暂无索引，点击上方「新建索引」或在集群大盘导入演示数据
                </td>
              </tr>
            ) : (
              indices.map((idx) => (
                <React.Fragment key={idx.name}>
                  <tr>
                    <td>
                      <span className="badge badge-green">GREEN</span>
                    </td>
                    <td>
                      <strong className="mono">{idx.name}</strong>
                      {idx.aliases.length > 0 && (
                        <div className="row" style={{ marginTop: 4 }}>
                          {idx.aliases.map((a) => (
                            <span key={a} className="badge badge-blue">
                              alias: {a}
                            </span>
                          ))}
                        </div>
                      )}
                    </td>
                    <td className="mono">{idx.number_of_shards}P / {idx.number_of_replicas}R</td>
                    <td className="mono">{idx.segment_count}</td>
                    <td className="mono">{formatNumber(idx.live_docs)}</td>
                    <td className="mono" style={{ color: idx.deleted_docs > 0 ? '#fb923c' : 'var(--text-muted)' }}>
                      {formatNumber(idx.deleted_docs)}
                    </td>
                    <td className="mono">{formatBytes(idx.disk_size_bytes)}</td>
                    <td>
                      <div className="row">
                        <button
                          className="btn btn-sm"
                          onClick={() => setExpandedShards(expandedShards === idx.name ? null : idx.name)}
                        >
                          <Layers size={12} /> 分片矩阵
                        </button>
                        <button className="btn btn-sm" onClick={() => inspectMapping(idx.name)}>
                          <FileCode2 size={12} /> Mapping
                        </button>
                        <button
                          className="btn btn-sm"
                          onClick={() =>
                            triggerAction(
                              'POST',
                              `/${encodeURIComponent(idx.name)}/_refresh`,
                              `Refresh ${idx.name}`,
                            )
                          }
                        >
                          Refresh
                        </button>
                        <button
                          className="btn btn-sm"
                          onClick={() =>
                            triggerAction(
                              'POST',
                              `/${encodeURIComponent(idx.name)}/_forcemerge?max_num_segments=1`,
                              `ForceMerge ${idx.name}`,
                            )
                          }
                        >
                          Merge
                        </button>
                        <button
                          className="btn btn-sm btn-danger"
                          onClick={() => {
                            if (window.confirm(`确认删除索引 ${idx.name}？该操作不可恢复。`)) {
                              triggerAction(
                                'DELETE',
                                `/${encodeURIComponent(idx.name)}`,
                                `删除 ${idx.name}`,
                              );
                            }
                          }}
                        >
                          <Trash2 size={12} />
                        </button>
                      </div>
                    </td>
                  </tr>
                  {expandedShards === idx.name && (
                    <tr>
                      <td colSpan={8} style={{ background: '#0b101b' }}>
                        <div className="row">
                          {idx.shards.map((s) => (
                            <div
                              key={s.shard_id}
                              style={{
                                border: '1px solid var(--border)',
                                borderRadius: 8,
                                padding: '8px 12px',
                                background: 'var(--bg-card)',
                                minWidth: 165,
                              }}
                            >
                              <div className="space-between">
                                <span className="badge badge-green">Shard #{s.shard_id} (P)</span>
                                <span className="mono" style={{ fontSize: 11, color: 'var(--text-muted)' }}>
                                  seq={s.max_seq_no}
                                </span>
                              </div>
                              <div className="mono" style={{ fontSize: 12, marginTop: 6 }}>
                                docs: {formatNumber(s.live_docs)} · segs: {s.segment_count}
                              </div>
                              <div className="mono" style={{ fontSize: 11.5, color: 'var(--text-muted)' }}>
                                size: {formatBytes(s.disk_size_bytes)} · del: {s.deleted_docs}
                              </div>
                            </div>
                          ))}
                        </div>
                      </td>
                    </tr>
                  )}
                </React.Fragment>
              ))
            )}
          </tbody>
        </table>
      </div>

      {showCreate && (
        <div className="modal-backdrop" onClick={() => setShowCreate(false)}>
          <div className="modal" onClick={(e) => e.stopPropagation()}>
            <h3 style={{ margin: '0 0 14px' }}>新建索引</h3>
            <div style={{ display: 'flex', flexDirection: 'column', gap: 12 }}>
              <div>
                <div className="card-title">索引名称 (小写)</div>
                <input
                  className="input mono"
                  style={{ width: '100%' }}
                  value={newName}
                  onChange={(e) => setNewName(e.target.value)}
                  placeholder="例如: orders-2026"
                />
              </div>
              <div>
                <div className="card-title">主分片数 (number_of_shards)</div>
                <input
                  className="input mono"
                  type="number"
                  min={1}
                  max={64}
                  value={newShards}
                  onChange={(e) => setNewShards(Number(e.target.value))}
                />
              </div>
              <div>
                <div className="card-title">Mapping JSON (支持 ik_max_word / ik_smart)</div>
                <textarea
                  className="code-editor"
                  rows={10}
                  value={newMapping}
                  onChange={(e) => setNewMapping(e.target.value)}
                />
              </div>
              {busyMsg && <div style={{ color: 'var(--red)', fontSize: 12.5 }}>{busyMsg}</div>}
              <div className="row" style={{ justifyContent: 'flex-end' }}>
                <button className="btn" onClick={() => setShowCreate(false)}>
                  取消
                </button>
                <button className="btn btn-primary" onClick={handleCreate}>
                  创建索引
                </button>
              </div>
            </div>
          </div>
        </div>
      )}

      {inspectIdx && (
        <div className="modal-backdrop" onClick={() => setInspectIdx(null)}>
          <div className="modal" style={{ width: 680 }} onClick={(e) => e.stopPropagation()}>
            <div className="space-between" style={{ marginBottom: 12 }}>
              <h3 style={{ margin: 0 }}>Mapping &amp; Settings: {inspectIdx.name}</h3>
              <button className="btn btn-sm" onClick={() => setInspectIdx(null)}>
                关闭
              </button>
            </div>
            <pre className="pre-json" style={{ maxHeight: '65vh' }}>
              {JSON.stringify(inspectIdx.meta, null, 2)}
            </pre>
          </div>
        </div>
      )}
    </div>
  );
};
