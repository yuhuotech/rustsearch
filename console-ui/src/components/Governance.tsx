import React, { useState } from 'react';
import { Archive, FileJson, Layers, Play, Plus, RotateCcw, Trash2 } from 'lucide-react';
import { executeRawEsRequest } from '../api';
import type { GovernanceResponse } from '../types';

interface Props {
  data: GovernanceResponse | null;
  onRefresh: () => void;
}

export const Governance: React.FC<Props> = ({ data, onRefresh }) => {
  const [subTab, setSubTab] = useState<'pipelines' | 'templates' | 'ilm' | 'snapshots'>('pipelines');
  const [msg, setMsg] = useState<string | null>(null);

  // Quick creators
  const [pipeId, setPipeId] = useState('access-log-grok');
  const [pipeBody, setPipeBody] = useState(
    JSON.stringify(
      {
        description: '解析 Nginx/网关访问日志并标准化字段',
        processors: [
          {
            grok: {
              field: 'raw',
              patterns: ['%{IP:client_ip} %{WORD:method} %{NOTSPACE:path} %{NUMBER:status}'],
            },
          },
          { lowercase: { field: 'method' } },
          { set: { field: 'env', value: 'prod' } },
        ],
      },
      null,
      2,
    ),
  );
  const [simDoc, setSimDoc] = useState('{"raw": "10.1.2.3 GET /api/v1/search 200"}');
  const [simOut, setSimOut] = useState<string | null>(null);

  const [ilmName, setIlmName] = useState('logs-hot-warm-cold');
  const [ilmBody, setIlmBody] = useState(
    JSON.stringify(
      {
        policy: {
          phases: {
            hot: { actions: { rollover: { max_docs: 1000000, max_age: '7d' } } },
            warm: { min_age: '7d', actions: { forcemerge: { max_num_segments: 1 } } },
            cold: { min_age: '30d', actions: { archive_to_object_store: {} } },
            delete: { min_age: '90d', actions: { delete: {} } },
          },
        },
      },
      null,
      2,
    ),
  );

  const [repoName, setRepoName] = useState('local-backup');
  const [repoLoc, setRepoLoc] = useState('fs://./data/snapshots');
  const [snapName, setSnapName] = useState('snap-001');

  const exec = async (method: string, path: string, body?: string, label?: string) => {
    setMsg(null);
    const res = await executeRawEsRequest(method, path, body);
    if (res.ok) {
      setMsg(`${label || path} 成功 (${res.elapsedMs}ms)`);
      onRefresh();
    } else {
      setMsg(`${label || path} 失败: ${res.bodyJson?.error?.reason || res.status}`);
    }
    return res;
  };

  return (
    <div>
      <div className="space-between" style={{ marginBottom: 14 }}>
        <div className="row">
          <button
            className={`btn ${subTab === 'pipelines' ? 'btn-primary' : ''}`}
            onClick={() => setSubTab('pipelines')}
          >
            <FileJson size={14} /> Ingest Pipelines ({Object.keys(data?.pipelines || {}).length})
          </button>
          <button
            className={`btn ${subTab === 'templates' ? 'btn-primary' : ''}`}
            onClick={() => setSubTab('templates')}
          >
            <Layers size={14} /> Index Templates ({data?.templates.length || 0})
          </button>
          <button
            className={`btn ${subTab === 'ilm' ? 'btn-primary' : ''}`}
            onClick={() => setSubTab('ilm')}
          >
            <RotateCcw size={14} /> ILM 生命周期 ({Object.keys(data?.ilm_policies || {}).length})
          </button>
          <button
            className={`btn ${subTab === 'snapshots' ? 'btn-primary' : ''}`}
            onClick={() => setSubTab('snapshots')}
          >
            <Archive size={14} /> 快照备份 ({data?.snapshots.length || 0})
          </button>
        </div>
        {msg && <span className="badge badge-blue">{msg}</span>}
      </div>

      {subTab === 'pipelines' && (
        <div className="grid-2">
          <div className="card">
            <div className="card-title">创建 / 更新 Ingest Pipeline</div>
            <input
              className="input mono"
              style={{ width: '100%', marginBottom: 10 }}
              value={pipeId}
              onChange={(e) => setPipeId(e.target.value)}
            />
            <textarea
              className="code-editor"
              rows={11}
              value={pipeBody}
              onChange={(e) => setPipeBody(e.target.value)}
            />
            <div className="row mt-12">
              <button
                className="btn btn-primary"
                onClick={() =>
                  exec(
                    'PUT',
                    `/_ingest/pipeline/${encodeURIComponent(pipeId)}`,
                    pipeBody,
                    `保存 Pipeline ${pipeId}`,
                  )
                }
              >
                <Plus size={14} /> 保存 Pipeline
              </button>
              <button
                className="btn"
                onClick={async () => {
                  let parsedDoc: unknown;
                  try {
                    parsedDoc = JSON.parse(simDoc);
                  } catch (e: any) {
                    setMsg(`测试输入文档 JSON 格式错误: ${e.message}`);
                    return;
                  }
                  const r = await exec(
                    'POST',
                    `/_ingest/pipeline/${encodeURIComponent(pipeId)}/_simulate`,
                    JSON.stringify({ docs: [{ _source: parsedDoc }] }),
                    'Simulate',
                  );
                  setSimOut(JSON.stringify(r.bodyJson || r.bodyText, null, 2));
                }}
              >
                <Play size={14} /> 在线模拟测试
              </button>
            </div>
            <div className="mt-12">
              <div className="card-title">测试输入文档</div>
              <input
                className="input mono"
                style={{ width: '100%' }}
                value={simDoc}
                onChange={(e) => setSimDoc(e.target.value)}
              />
            </div>
            {simOut && <pre className="pre-json mt-12">{simOut}</pre>}
          </div>

          <div className="card">
            <div className="card-title">已注册 Pipelines</div>
            {Object.entries(data?.pipelines || {}).length === 0 ? (
              <div style={{ color: 'var(--text-muted)' }}>暂无 Pipeline</div>
            ) : (
              Object.entries(data?.pipelines || {}).map(([id, p]) => (
                <div key={id} className="card mt-12" style={{ background: '#0b101b' }}>
                  <div className="space-between">
                    <strong className="mono">{id}</strong>
                    <button
                      className="btn btn-sm btn-danger"
                      onClick={() =>
                        exec('DELETE', `/_ingest/pipeline/${encodeURIComponent(id)}`, undefined, `删除 ${id}`)
                      }
                    >
                      <Trash2 size={12} />
                    </button>
                  </div>
                  <div className="kpi-sub">{p.description || '无描述'} · {p.processors.length} 个处理器</div>
                  <pre className="pre-json mt-12" style={{ maxHeight: 160 }}>
                    {JSON.stringify(p.processors, null, 2)}
                  </pre>
                </div>
              ))
            )}
          </div>
        </div>
      )}

      {subTab === 'templates' && (
        <div className="card">
          <div className="space-between" style={{ marginBottom: 12 }}>
            <div className="card-title" style={{ margin: 0 }}>已注册 Index Templates</div>
            <button
              className="btn btn-primary btn-sm"
              onClick={() =>
                exec(
                  'PUT',
                  '/_index_template/logs-default',
                  JSON.stringify({
                    index_patterns: ['logs-*'],
                    priority: 100,
                    template: {
                      settings: { number_of_shards: 4 },
                      mappings: {
                        properties: {
                          '@timestamp': { type: 'date' },
                          message: { type: 'text', analyzer: 'ik_max_word' },
                        },
                      },
                    },
                  }),
                  '创建 logs-* 默认模板',
                )
              }
            >
              <Plus size={13} /> 快速创建 logs-* 示例模板
            </button>
          </div>
          <table className="table">
            <thead>
              <tr>
                <th>模板名称</th>
                <th>匹配模式 (index_patterns)</th>
                <th>优先级</th>
                <th>操作</th>
              </tr>
            </thead>
            <tbody>
              {(data?.templates || []).length === 0 ? (
                <tr>
                  <td colSpan={4} style={{ textAlign: 'center', color: 'var(--text-muted)', padding: 24 }}>
                    暂无索引模板
                  </td>
                </tr>
              ) : (
                data!.templates.map((t) => (
                  <tr key={t.name}>
                    <td className="mono"><strong>{t.name}</strong></td>
                    <td className="mono">{t.index_patterns.join(', ')}</td>
                    <td className="mono">{t.priority}</td>
                    <td>
                      <button
                        className="btn btn-sm btn-danger"
                        onClick={() =>
                          exec(
                            'DELETE',
                            `/_index_template/${encodeURIComponent(t.name)}`,
                            undefined,
                            `删除模板 ${t.name}`,
                          )
                        }
                      >
                        <Trash2 size={12} />
                      </button>
                    </td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>
      )}

      {subTab === 'ilm' && (
        <div className="grid-2">
          <div className="card">
            <div className="card-title">创建热温冷 ILM 生命周期策略</div>
            <input
              className="input mono"
              style={{ width: '100%', marginBottom: 10 }}
              value={ilmName}
              onChange={(e) => setIlmName(e.target.value)}
            />
            <textarea
              className="code-editor"
              rows={11}
              value={ilmBody}
              onChange={(e) => setIlmBody(e.target.value)}
            />
            <button
              className="btn btn-primary mt-12"
              onClick={() =>
                exec('PUT', `/_ilm/policy/${encodeURIComponent(ilmName)}`, ilmBody, `保存 ILM 策略 ${ilmName}`)
              }
            >
              <Plus size={14} /> 保存 ILM 策略
            </button>
          </div>

          <div className="card">
            <div className="card-title">生效策略 &amp; 索引生命周期状态</div>
            {Object.entries(data?.ilm_policies || {}).map(([name, pol]) => (
              <div key={name} className="card mt-12" style={{ background: '#0b101b' }}>
                <div className="space-between">
                  <strong className="mono">{name}</strong>
                  <div className="row">
                    {Object.keys(pol.phases).map((ph) => (
                      <span key={ph} className="badge badge-orange">{ph}</span>
                    ))}
                    <button
                      className="btn btn-sm btn-danger"
                      onClick={() =>
                        exec('DELETE', `/_ilm/policy/${encodeURIComponent(name)}`, undefined, `删除 ${name}`)
                      }
                    >
                      <Trash2 size={12} />
                    </button>
                  </div>
                </div>
              </div>
            ))}
            {(data?.ilm_states || []).length > 0 && (
              <table className="table mt-16">
                <thead>
                  <tr>
                    <th>索引</th>
                    <th>策略</th>
                    <th>当前阶段</th>
                    <th>冷归档段数</th>
                  </tr>
                </thead>
                <tbody>
                  {data!.ilm_states.map((s) => (
                    <tr key={s.index}>
                      <td className="mono">{s.index}</td>
                      <td className="mono">{s.policy}</td>
                      <td><span className="badge badge-blue">{s.phase}</span></td>
                      <td className="mono">{s.cold_archived_segments}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            )}
          </div>
        </div>
      )}

      {subTab === 'snapshots' && (
        <div className="grid-2">
          <div className="card">
            <div className="card-title">1. 注册快照仓库 (FS / S3)</div>
            <div className="row">
              <input
                className="input mono"
                style={{ width: 150 }}
                value={repoName}
                onChange={(e) => setRepoName(e.target.value)}
                placeholder="repo name"
              />
              <input
                className="input mono"
                style={{ flex: 1 }}
                value={repoLoc}
                onChange={(e) => setRepoLoc(e.target.value)}
                placeholder="fs://./data/snapshots 或 s3://bucket/snaps"
              />
              <button
                className="btn btn-primary"
                onClick={() =>
                  exec(
                    'PUT',
                    `/_snapshot/${encodeURIComponent(repoName)}`,
                    JSON.stringify({
                      type: repoLoc.startsWith('s3://') ? 's3' : 'fs',
                      settings: { location: repoLoc },
                    }),
                    `注册仓库 ${repoName}`,
                  )
                }
              >
                注册仓库
              </button>
            </div>

            <div className="card-title mt-16">2. 立即触发全量快照</div>
            <div className="row">
              <input
                className="input mono"
                style={{ flex: 1 }}
                value={snapName}
                onChange={(e) => setSnapName(e.target.value)}
                placeholder="snapshot name"
              />
              <button
                className="btn btn-primary"
                onClick={() =>
                  exec(
                    'PUT',
                    `/_snapshot/${encodeURIComponent(repoName)}/${encodeURIComponent(snapName)}`,
                    '{}',
                    `创建快照 ${snapName}`,
                  )
                }
              >
                <Archive size={14} /> 创建快照
              </button>
            </div>
          </div>

          <div className="card">
            <div className="card-title">快照历史 ({data?.snapshots.length || 0})</div>
            <table className="table">
              <thead>
                <tr>
                  <th>仓库 / 快照</th>
                  <th>状态</th>
                  <th>文档数</th>
                  <th>操作</th>
                </tr>
              </thead>
              <tbody>
                {(data?.snapshots || []).length === 0 ? (
                  <tr>
                    <td colSpan={4} style={{ textAlign: 'center', color: 'var(--text-muted)', padding: 24 }}>
                      暂无快照记录
                    </td>
                  </tr>
                ) : (
                  data!.snapshots.map((s) => (
                    <tr key={`${s.repo}/${s.snapshot}`}>
                      <td className="mono">{s.repo}/{s.snapshot}</td>
                      <td><span className="badge badge-green">{s.state}</span></td>
                      <td className="mono">{s.total_docs}</td>
                      <td>
                        <button
                          className="btn btn-sm"
                          onClick={() =>
                            exec(
                              'POST',
                              `/_snapshot/${encodeURIComponent(s.repo)}/${encodeURIComponent(s.snapshot)}/_restore`,
                              JSON.stringify({ rename_pattern: '(.+)', rename_replacement: 'restored-$1' }),
                              `恢复快照 ${s.snapshot}`,
                            )
                          }
                        >
                          <RotateCcw size={12} /> 恢复副本
                        </button>
                      </td>
                    </tr>
                  ))
                )}
              </tbody>
            </table>
          </div>
        </div>
      )}
    </div>
  );
};
