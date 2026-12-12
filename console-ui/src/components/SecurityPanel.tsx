import React, { useState } from 'react';
import { KeyRound, Shield, Trash2, UserPlus } from 'lucide-react';
import { executeRawEsRequest } from '../api';
import type { SecurityResponse } from '../types';

interface Props {
  security: SecurityResponse | null;
  onRefresh: () => void;
}

export const SecurityPanel: React.FC<Props> = ({ security, onRefresh }) => {
  const [username, setUsername] = useState('');
  const [password, setPassword] = useState('');
  const [role, setRole] = useState('reader');
  const [keyName, setKeyName] = useState('app-service-key');
  const [apiKeyRole, setApiKeyRole] = useState('reader');
  const [issuedKey, setIssuedKey] = useState<string | null>(null);
  const [msg, setMsg] = useState<string | null>(null);

  const createUser = async () => {
    if (!username.trim() || !password.trim()) return;
    const res = await executeRawEsRequest(
      'PUT',
      `/_security/user/${encodeURIComponent(username.trim())}`,
      JSON.stringify({ password, roles: [role] }),
    );
    if (res.ok) {
      setMsg(`用户 ${username} 已创建`);
      setUsername('');
      setPassword('');
      onRefresh();
    } else {
      setMsg(res.bodyJson?.error?.reason || `失败 HTTP ${res.status}`);
    }
  };

  const issueApiKey = async () => {
    if (!keyName.trim()) return;
    const res = await executeRawEsRequest(
      'POST',
      '/_security/api_key',
      JSON.stringify({ name: keyName.trim(), roles: [apiKeyRole] }),
    );
    if (res.ok && res.bodyJson?.encoded) {
      setIssuedKey(`ApiKey ${res.bodyJson.encoded}`);
      setMsg(`API Key [${keyName}] 已签发，请妥善保存！`);
      onRefresh();
    } else {
      setMsg(res.bodyJson?.error?.reason || `签发失败 HTTP ${res.status}`);
    }
  };

  return (
    <div>
      <div className="card">
        <div className="space-between">
          <div className="row">
            <Shield size={16} />
            <strong>RBAC 安全鉴权状态：</strong>
            <span className={`badge ${security?.enabled ? 'badge-green' : 'badge-orange'}`}>
              {security?.enabled ? '已强制开启 (Basic + ApiKey)' : '未开启（开发免密模式，使用 --security-enabled 开启）'}
            </span>
          </div>
          {msg && <span className="badge badge-blue">{msg}</span>}
        </div>
      </div>

      <div className="grid-2 mt-16">
        <div className="card">
          <div className="card-title">
            <span>用户管理 ({security?.users.length || 0})</span>
            <UserPlus size={14} />
          </div>
          <div className="row" style={{ marginBottom: 12 }}>
            <input
              className="input mono"
              placeholder="用户名"
              value={username}
              onChange={(e) => setUsername(e.target.value)}
            />
            <input
              className="input mono"
              type="password"
              placeholder="密码"
              value={password}
              onChange={(e) => setPassword(e.target.value)}
            />
            <select className="select" value={role} onChange={(e) => setRole(e.target.value)}>
              {(security?.roles || []).map((r) => (
                <option key={r.name} value={r.name}>
                  {r.name}
                </option>
              ))}
            </select>
            <button className="btn btn-primary btn-sm" onClick={createUser}>
              添加用户
            </button>
          </div>
          <table className="table">
            <thead>
              <tr>
                <th>用户名</th>
                <th>角色</th>
                <th>状态</th>
                <th>操作</th>
              </tr>
            </thead>
            <tbody>
              {(security?.users || []).map((u) => (
                <tr key={u.username}>
                  <td className="mono"><strong>{u.username}</strong></td>
                  <td>
                    {u.roles.map((r) => (
                      <span key={r} className="badge badge-blue" style={{ marginRight: 4 }}>
                        {r}
                      </span>
                    ))}
                  </td>
                  <td>
                    <span className={`badge ${u.enabled ? 'badge-green' : 'badge-red'}`}>
                      {u.enabled ? 'ACTIVE' : 'DISABLED'}
                    </span>
                  </td>
                  <td>
                    {u.username !== 'elastic' && (
                      <button
                        className="btn btn-sm btn-danger"
                        onClick={async () => {
                          await executeRawEsRequest(
                            'DELETE',
                            `/_security/user/${encodeURIComponent(u.username)}`,
                          );
                          onRefresh();
                        }}
                      >
                        <Trash2 size={12} />
                      </button>
                    )}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>

        <div className="card">
          <div className="card-title">
            <span>ES 兼容 API Keys ({security?.api_keys.length || 0})</span>
            <KeyRound size={14} />
          </div>
          <div className="row" style={{ marginBottom: 12 }}>
            <input
              className="input mono"
              style={{ flex: 1 }}
              value={keyName}
              onChange={(e) => setKeyName(e.target.value)}
              placeholder="API Key 名称"
            />
            <select
              className="select"
              value={apiKeyRole}
              onChange={(e) => setApiKeyRole(e.target.value)}
            >
              {(security?.roles || []).map((r) => (
                <option key={r.name} value={r.name}>
                  {r.name}
                </option>
              ))}
            </select>
            <button className="btn btn-primary btn-sm" onClick={issueApiKey}>
              签发 API Key
            </button>
          </div>
          {issuedKey && (
            <pre className="pre-json" style={{ marginBottom: 12, color: '#4ade80' }}>
              Authorization: {issuedKey}
            </pre>
          )}
          <table className="table">
            <thead>
              <tr>
                <th>ID / 名称</th>
                <th>角色</th>
                <th>状态</th>
                <th>吊销</th>
              </tr>
            </thead>
            <tbody>
              {(security?.api_keys || []).length === 0 ? (
                <tr>
                  <td colSpan={4} style={{ textAlign: 'center', color: 'var(--text-muted)', padding: 20 }}>
                    尚未签发 API Key
                  </td>
                </tr>
              ) : (
                security!.api_keys.map((k) => (
                  <tr key={k.id}>
                    <td>
                      <div className="mono"><strong>{k.name}</strong></div>
                      <div className="mono" style={{ fontSize: 11, color: 'var(--text-muted)' }}>{k.id}</div>
                    </td>
                    <td>{k.roles.join(', ')}</td>
                    <td>
                      <span className={`badge ${k.invalidated ? 'badge-red' : 'badge-green'}`}>
                        {k.invalidated ? 'REVOKED' : 'VALID'}
                      </span>
                    </td>
                    <td>
                      {!k.invalidated && (
                        <button
                          className="btn btn-sm btn-danger"
                          onClick={async () => {
                            await executeRawEsRequest('DELETE', '/_security/api_key', JSON.stringify({ id: k.id }));
                            onRefresh();
                          }}
                        >
                          吊销
                        </button>
                      )}
                    </td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>
      </div>
    </div>
  );
};
