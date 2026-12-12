export interface SimdCaps {
  arch: string;
  avx2: boolean;
  avx512f: boolean;
  neon: boolean;
}

export interface BreakerStats {
  used_bytes: number;
  limit_bytes: number;
  tripped_count: number;
}

export interface ColdCacheStats {
  used_bytes: number;
  max_bytes: number;
  cached_segments: number;
  hits: number;
  misses: number;
}

export interface MetricPoint {
  timestamp_ms: number;
  search_qps: number;
  index_docs_per_sec: number;
  avg_search_ms: number;
  max_search_ms: number;
  total_docs: number;
  disk_bytes: number;
}

export interface TelemetrySnapshot {
  uptime_secs: number;
  total_searches: number;
  total_indexed_docs: number;
  total_bulk_requests: number;
  total_errors: number;
  history: MetricPoint[];
}

export interface ShardStats {
  shard_id: number;
  live_docs: number;
  deleted_docs: number;
  memtable_docs: number;
  segment_count: number;
  disk_size_bytes: number;
  primary_term: number;
  max_seq_no: number;
}

export interface IndexSummary {
  name: string;
  uuid: string;
  created_at_ms: number;
  number_of_shards: number;
  number_of_replicas: number;
  live_docs: number;
  deleted_docs: number;
  segment_count: number;
  disk_size_bytes: number;
  aliases: string[];
  shards: ShardStats[];
  fields: Record<string, string>;
}

export interface OverviewResponse {
  cluster_name: string;
  cluster_uuid: string;
  node_name: string;
  node_id: number;
  node_count: number;
  leader_node_id: number | null;
  es_compat_version: string;
  engine_version: string;
  status: string;
  simd: SimdCaps;
  security_enabled: boolean;
  cold_store_configured: boolean;
  breaker: BreakerStats;
  cold_cache: ColdCacheStats;
  index_count: number;
  shard_count: number;
  segment_count: number;
  total_docs: number;
  deleted_docs: number;
  disk_size_bytes: number;
  telemetry: TelemetrySnapshot;
}

export interface NodeDescriptor {
  node_id: number;
  node_name: string;
  http_addr: string;
  transport_addr: string;
  roles: string[];
}

export interface ShardAssignment {
  primary_node: number;
  replica_nodes: number[];
}

export interface ClusterTopologyResponse {
  cluster_name: string;
  cluster_uuid: string;
  leader_node_id: number | null;
  self_node_id: number;
  nodes: NodeDescriptor[];
  shard_routing: Record<string, Record<string, ShardAssignment>>;
  breaker: BreakerStats;
  cold_cache: ColdCacheStats;
}

export interface GovernanceResponse {
  templates: Array<{
    name: string;
    index_patterns: string[];
    priority: number;
    settings?: unknown;
    mappings?: unknown;
  }>;
  pipelines: Record<string, { description?: string; processors: unknown[] }>;
  ilm_policies: Record<string, { name: string; phases: Record<string, unknown> }>;
  ilm_states: Array<{
    index: string;
    policy: string;
    phase: string;
    cold_archived_segments: number;
    updated_at_ms: number;
  }>;
  snapshot_repos: Record<string, { name: string; repo_type: string; location: string }>;
  snapshots: Array<{
    repo: string;
    snapshot: string;
    state: string;
    indices: string[];
    total_docs: number;
    start_time_ms: number;
    end_time_ms: number;
  }>;
}

export interface SecurityResponse {
  enabled: boolean;
  users: Array<{ username: string; roles: string[]; enabled: boolean; full_name?: string }>;
  roles: Array<{
    name: string;
    cluster: string[];
    indices: Array<{ names: string[]; privileges: string[] }>;
  }>;
  api_keys: Array<{
    id: string;
    name: string;
    username: string;
    roles: string[];
    created_at_ms: number;
    expiration_ms?: number | null;
    invalidated: boolean;
  }>;
}

export interface SlowQueryRecord {
  timestamp_ms: number;
  index: string;
  took_ms: number;
  total_hits: number;
  pruned_segments: number;
  total_segments: number;
  query_json: unknown;
}

export interface SearchProfile {
  total_segments: number;
  pruned_segments: number;
  zonemap_skipped_blocks: number;
  bmw_skipped_blocks: number;
  filter_cache_hits: number;
  scanned_docs: number;
  query_time_us: number;
  agg_time_us: number;
  fetch_time_us: number;
}
