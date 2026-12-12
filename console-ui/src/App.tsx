import React, { useCallback, useEffect, useRef, useState } from 'react';
import {
  Activity,
  AlertTriangle,
  Database,
  KeyRound,
  Network,
  RefreshCw,
  Search,
  Shield,
  Terminal,
  Workflow,
} from 'lucide-react';
import {
  fetchClusterTopology,
  fetchGovernance,
  fetchIndices,
  fetchOverview,
  fetchSecurity,
  fetchSlowQueries,
  getAuthHeader,
  setAuthHeader,
} from './api';
import { ClusterTopology } from './components/ClusterTopology';
import { DevTools } from './components/DevTools';
import { Discover } from './components/Discover';
import { Governance } from './components/Governance';
import { Indices } from './components/Indices';
import { Overview } from './components/Overview';
import { SecurityPanel } from './components/SecurityPanel';
import { SlowQueries } from './components/SlowQueries';
import type {
  ClusterTopologyResponse,
  GovernanceResponse,
  IndexSummary,
  OverviewResponse,
  SecurityResponse,
  SlowQueryRecord,
} from './types';

type Tab =
  | 'overview'
  | 'discover'
  | 'devtools'
  | 'indices'
  | 'cluster'
  | 'governance'
  | 'security'
  | 'slowqueries';

const NAV_ITEMS: Array<{ id: Tab; label: string; icon: React.ReactNode }> = [
  { id: 'overview', label: '集群大盘', icon: <Activity size={16} /> },
  { id: 'discover', label: '数据探索 Discover', icon: <Search size={16} /> },
  { id: 'devtools', label: '开发控制台 Dev Tools', icon: <Terminal size={16} /> },
  { id: 'indices', label: '索引与分片管理', icon: <Database size={16} /> },
  { id: 'cluster', label: '集群拓扑 & 熔断缓存', icon: <Network size={16} /> },
  { id: 'governance', label: '管道 / 模板 / ILM / 快照', icon: <Workflow size={16} /> },
  { id: 'security', label: '安全 RBAC & API Key', icon: <Shield size={16} /> },
  { id: 'slowqueries', label: '慢查询诊断', icon: <AlertTriangle size={16} /> },
];

function encodeUtf8Base64(input: string): string {
  const bytes = new TextEncoder().encode(input);
  let binary = '';
  for (let i = 0; i < bytes.length; i++) {
    binary += String.fromCharCode(bytes[i]);
  }
  return btoa(binary);
}

export const App: React.FC = () => {
  const [tab, setTab] = useState<Tab>('overview');
  const [overview, setOverview] = useState<OverviewResponse | null>(null);
  const [indices, setIndices] = useState<IndexSummary[]>([]);
  const [cluster, setCluster] = useState<ClusterTopologyResponse | null>(null);
  const [governance, setGovernance] = useState<GovernanceResponse | null>(null);
  const [security, setSecurity] = useState<SecurityResponse | null>(null);
  const [slowQueries, setSlowQueries] = useState<SlowQueryRecord[]>([]);
  const [discoverIndex, setDiscoverIndex] = useState<string | undefined>(undefined);
  const [devCommand, setDevCommand] = useState<string | null>(null);
  const [showAuthModal, setShowAuthModal] = useState(false);
  const [authDraft, setAuthDraft] = useState(getAuthHeader());
  const [loadError, setLoadError] = useState<string | null>(null);
  const authPromptedRef = useRef(false);

  const loadAll = useCallback(async () => {
    const results = await Promise.allSettled([
      fetchOverview(),
      fetchIndices(),
      fetchClusterTopology(),
      fetchGovernance(),
      fetchSecurity(),
      fetchSlowQueries(),
    ]);
    const [ov, idx, cl, gov, sec, sq] = results;
    if (ov.status === 'fulfilled') setOverview(ov.value);
    if (idx.status === 'fulfilled') setIndices(idx.value);
    if (cl.status === 'fulfilled') setCluster(cl.value);
    if (gov.status === 'fulfilled') setGovernance(gov.value);
    if (sec.status === 'fulfilled') setSecurity(sec.value);
    if (sq.status === 'fulfilled') setSlowQueries(sq.value);

    const rejected = results.filter(
      (r): r is PromiseRejectedResult => r.status === 'rejected',
    );
    const has401 = rejected.some((r) => String(r.reason?.message || r.reason).includes('HTTP 401'));
    if (has401) {
      setLoadError('当前节点已开启安全鉴权（HTTP 401），请点击右上角「配置鉴权」输入凭证。');
      if (!authPromptedRef.current) {
        authPromptedRef.current = true;
        setShowAuthModal(true);
      }
    } else if (ov.status === 'rejected') {
      setLoadError(`连接控制台接口失败：${ov.reason?.message || String(ov.reason)}`);
    } else {
      setLoadError(null);
    }
  }, []);

  useEffect(() => {
    loadAll();
    const timer = setInterval(loadAll, 4000);
    return () => clearInterval(timer);
  }, [loadAll]);

  const currentNav = NAV_ITEMS.find((n) => n.id === tab)!;

  return (
    <div className="layout">
      <aside className="sidebar">
        <div className="brand">
          <div className="brand-logo">RS</div>
          <div>
            <div className="brand-title">RustSearch</div>
            <div className="brand-sub">v0.2 All-in-One Console</div>
          </div>
        </div>

        <nav className="nav">
          {NAV_ITEMS.map((item) => (
            <button
              key={item.id}
              className={`nav-item ${tab === item.id ? 'active' : ''}`}
              onClick={() => setTab(item.id)}
            >
              {item.icon}
              <span>{item.label}</span>
            </button>
          ))}
        </nav>

        <div className="sidebar-footer">
          <div className="space-between">
            <span>Cluster</span>
            <span className="mono" style={{ color: 'var(--text)' }}>
              {overview?.cluster_name || '...'} ({overview?.node_count || 1}N)
            </span>
          </div>
          <div className="space-between">
            <span>Protocol</span>
            <span className="badge badge-green">ES {overview?.es_compat_version || '8.15'}</span>
          </div>
        </div>
      </aside>

      <div className="main">
        <header className="topbar">
          <div className="topbar-title">
            {currentNav.icon}
            <span>{currentNav.label}</span>
          </div>
          <div className="row">
            <button className="btn btn-sm" onClick={() => setShowAuthModal(true)}>
              <KeyRound size={13} /> {getAuthHeader() ? '鉴权已配置' : '配置鉴权'}
            </button>
            <a
              href="/_metrics"
              target="_blank"
              rel="noreferrer"
              className="btn btn-sm"
              style={{ textDecoration: 'none' }}
            >
              Prometheus /_metrics
            </a>
            <button className="btn btn-sm" onClick={loadAll}>
              <RefreshCw size={13} /> 刷新
            </button>
          </div>
        </header>

        <main className="content">
          {loadError && (
            <div
              className="card"
              style={{
                marginBottom: 14,
                borderColor: 'var(--red)',
                color: 'var(--red)',
                display: 'flex',
                justifyContent: 'space-between',
                alignItems: 'center',
              }}
            >
              <span>{loadError}</span>
              <button className="btn btn-sm" onClick={() => setShowAuthModal(true)}>
                配置鉴权
              </button>
            </div>
          )}
          {tab === 'overview' && (
            <Overview
              overview={overview}
              onRefresh={loadAll}
              onJumpDiscover={(idx) => {
                setDiscoverIndex(idx);
                setTab('discover');
              }}
            />
          )}
          {tab === 'discover' && <Discover indices={indices} initialIndex={discoverIndex} />}
          {tab === 'devtools' && <DevTools externalCommand={devCommand} />}
          {tab === 'indices' && <Indices indices={indices} onRefresh={loadAll} />}
          {tab === 'cluster' && <ClusterTopology cluster={cluster} />}
          {tab === 'governance' && <Governance data={governance} onRefresh={loadAll} />}
          {tab === 'security' && <SecurityPanel security={security} onRefresh={loadAll} />}
          {tab === 'slowqueries' && (
            <SlowQueries
              records={slowQueries}
              onOpenInDevTools={(cmd) => {
                setDevCommand(cmd);
                setTab('devtools');
              }}
            />
          )}
        </main>
      </div>

      {showAuthModal && (
        <div className="modal-backdrop" onClick={() => setShowAuthModal(false)}>
          <div className="modal" onClick={(e) => e.stopPropagation()}>
            <h3 style={{ margin: '0 0 10px' }}>配置控制台请求鉴权头</h3>
            <p style={{ color: 'var(--text-muted)', fontSize: 12.5, marginTop: 0 }}>
              当节点启用 <code>--security-enabled</code> 时，填入 <code>Basic &lt;base64&gt;</code> 或{' '}
              <code>ApiKey &lt;encoded&gt;</code>，也可直接输入 <code>user:password</code> 自动编码。
            </p>
            <input
              className="input mono"
              type="password"
              autoComplete="off"
              style={{ width: '100%' }}
              value={authDraft}
              onChange={(e) => setAuthDraft(e.target.value)}
              placeholder="例如: elastic:rustsearch 或 ApiKey ..."
            />
            <div className="row mt-16" style={{ justifyContent: 'flex-end' }}>
              <button
                className="btn"
                onClick={() => {
                  setAuthDraft('');
                  setAuthHeader('');
                  setShowAuthModal(false);
                }}
              >
                清除
              </button>
              <button
                className="btn btn-primary"
                onClick={() => {
                  const trimmed = authDraft.trim();
                  if (trimmed && !trimmed.startsWith('Basic ') && !trimmed.startsWith('ApiKey ') && trimmed.includes(':')) {
                    const enc = `Basic ${encodeUtf8Base64(trimmed)}`;
                    setAuthHeader(enc);
                    setAuthDraft(enc);
                  } else {
                    setAuthHeader(trimmed);
                  }
                  setShowAuthModal(false);
                  loadAll();
                }}
              >
                保存并生效
              </button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
};
