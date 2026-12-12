import React from 'react';
import { ExternalLink } from 'lucide-react';
import type { SlowQueryRecord } from '../types';

interface Props {
  records: SlowQueryRecord[];
  onOpenInDevTools: (cmd: string) => void;
}

export const SlowQueries: React.FC<Props> = ({ records, onOpenInDevTools }) => {
  return (
    <div className="card">
      <div className="card-title">
        <span>慢查询诊断日志（自动捕获超过阈值的查询）</span>
        <span className="mono">{records.length} 条记录</span>
      </div>

      <table className="table">
        <thead>
          <tr>
            <th>时间</th>
            <th>目标索引</th>
            <th>耗时</th>
            <th>命中数</th>
            <th>段剪枝</th>
            <th>Query DSL</th>
            <th>诊断</th>
          </tr>
        </thead>
        <tbody>
          {records.length === 0 ? (
            <tr>
              <td colSpan={7} style={{ textAlign: 'center', color: 'var(--text-muted)', padding: 28 }}>
                当前无慢查询，系统查询延迟健康
              </td>
            </tr>
          ) : (
            records.map((r, i) => (
              <tr key={`${r.timestamp_ms}-${i}`}>
                <td className="mono" style={{ fontSize: 12 }}>
                  {new Date(r.timestamp_ms).toLocaleTimeString()}
                </td>
                <td className="mono">{r.index}</td>
                <td>
                  <span className="badge badge-red">{r.took_ms} ms</span>
                </td>
                <td className="mono">{r.total_hits}</td>
                <td className="mono">
                  {r.pruned_segments}/{r.total_segments}
                </td>
                <td className="mono" style={{ fontSize: 11.5, maxWidth: 360, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
                  {JSON.stringify(r.query_json)}
                </td>
                <td>
                  <button
                    className="btn btn-sm"
                    onClick={() => {
                      const body =
                        typeof r.query_json === 'object' && r.query_json !== null
                          ? { ...(r.query_json as Record<string, unknown>), profile: true }
                          : { profile: true };
                      const path =
                        r.index === '_all' ? '/_search' : `/${encodeURIComponent(r.index)}/_search`;
                      onOpenInDevTools(`POST ${path}\n${JSON.stringify(body, null, 2)}`);
                    }}
                  >
                    <ExternalLink size={12} /> Profile 复现
                  </button>
                </td>
              </tr>
            ))
          )}
        </tbody>
      </table>
    </div>
  );
};
