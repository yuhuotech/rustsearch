import type {
  ClusterTopologyResponse,
  GovernanceResponse,
  IndexSummary,
  OverviewResponse,
  SecurityResponse,
  SlowQueryRecord,
} from './types';

let authHeaderValue: string = '';

export function setAuthHeader(val: string) {
  authHeaderValue = val.trim();
}

export function getAuthHeader(): string {
  return authHeaderValue;
}

function authHeaders(extra?: Record<string, string>): Record<string, string> {
  const h: Record<string, string> = { ...(extra || {}) };
  if (authHeaderValue) {
    h.Authorization = authHeaderValue;
  }
  return h;
}

export async function fetchOverview(): Promise<OverviewResponse> {
  const res = await fetch('/_ui/api/overview', { headers: authHeaders() });
  if (!res.ok) throw new Error(`HTTP ${res.status}`);
  return res.json();
}

export async function fetchIndices(): Promise<IndexSummary[]> {
  const res = await fetch('/_ui/api/indices', { headers: authHeaders() });
  if (!res.ok) throw new Error(`HTTP ${res.status}`);
  return res.json();
}

export async function fetchClusterTopology(): Promise<ClusterTopologyResponse> {
  const res = await fetch('/_ui/api/cluster', { headers: authHeaders() });
  if (!res.ok) throw new Error(`HTTP ${res.status}`);
  return res.json();
}

export async function fetchGovernance(): Promise<GovernanceResponse> {
  const res = await fetch('/_ui/api/governance', { headers: authHeaders() });
  if (!res.ok) throw new Error(`HTTP ${res.status}`);
  return res.json();
}

export async function fetchSecurity(): Promise<SecurityResponse> {
  const res = await fetch('/_ui/api/security', { headers: authHeaders() });
  if (!res.ok) throw new Error(`HTTP ${res.status}`);
  return res.json();
}

export async function fetchSlowQueries(): Promise<SlowQueryRecord[]> {
  const res = await fetch('/_ui/api/slow_queries', { headers: authHeaders() });
  if (!res.ok) throw new Error(`HTTP ${res.status}`);
  return res.json();
}

export interface RawHttpResult {
  status: number;
  ok: boolean;
  elapsedMs: number;
  headers: Record<string, string>;
  bodyText: string;
  bodyJson: any;
}

export async function executeRawEsRequest(
  method: string,
  path: string,
  body?: string,
): Promise<RawHttpResult> {
  const normalizedPath = path.startsWith('/') ? path : `/${path}`;
  const isNdjson = normalizedPath.includes('_bulk') || normalizedPath.includes('_msearch');
  const headers = authHeaders({
    Accept: 'application/vnd.elasticsearch+json; compatible-with=8, application/json',
  });
  let payload: string | undefined;
  if (body && body.trim().length > 0 && !['GET', 'HEAD'].includes(method.toUpperCase())) {
    headers['Content-Type'] = isNdjson ? 'application/x-ndjson' : 'application/json';
    payload = isNdjson && !body.endsWith('\n') ? `${body}\n` : body;
  } else if (body && body.trim().length > 0 && method.toUpperCase() === 'GET') {
    method = 'POST';
    headers['Content-Type'] = isNdjson ? 'application/x-ndjson' : 'application/json';
    payload = body;
  }

  const start = performance.now();
  const resp = await fetch(normalizedPath, {
    method: method.toUpperCase(),
    headers,
    body: payload,
  });
  const elapsedMs = Math.round((performance.now() - start) * 100) / 100;
  const bodyText = await resp.text();
  let bodyJson: any = null;
  try {
    bodyJson = JSON.parse(bodyText);
  } catch {
    bodyJson = null;
  }
  const respHeaders: Record<string, string> = {};
  resp.headers.forEach((v, k) => {
    respHeaders[k] = v;
  });

  return {
    status: resp.status,
    ok: resp.ok,
    elapsedMs,
    headers: respHeaders,
    bodyText,
    bodyJson,
  };
}

export function formatBytes(bytes: number): string {
  if (bytes >= 1024 ** 3) return `${(bytes / 1024 ** 3).toFixed(2)} GB`;
  if (bytes >= 1024 ** 2) return `${(bytes / 1024 ** 2).toFixed(2)} MB`;
  if (bytes >= 1024) return `${(bytes / 1024).toFixed(1)} KB`;
  return `${bytes} B`;
}

export function formatNumber(n: number): string {
  return new Intl.NumberFormat('en-US').format(n);
}

export function formatUptime(secs: number): string {
  const d = Math.floor(secs / 86400);
  const h = Math.floor((secs % 86400) / 3600);
  const m = Math.floor((secs % 3600) / 60);
  const s = secs % 60;
  if (d > 0) return `${d}d ${h}h ${m}m`;
  if (h > 0) return `${h}h ${m}m ${s}s`;
  if (m > 0) return `${m}m ${s}s`;
  return `${s}s`;
}
