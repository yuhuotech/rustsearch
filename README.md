<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/banner-dark.svg" />
  <source media="(prefers-color-scheme: light)" srcset="assets/banner-light.svg" />
  <img alt="RustSearch" src="assets/banner-light.svg" width="680" />
</picture>

<p>
  <strong>用 Rust 自研混合存储内核重写的高性能、Elasticsearch 8.x 协议兼容分布式搜索与分析引擎</strong><br />
  零 JVM 停顿 · 单二进制内置 Web 管理台（告别 Kibana）· 开箱即用中文分词与向量混合检索
</p>

<p>
  <a href="https://github.com/yuhuotech/rustsearch"><img src="https://img.shields.io/badge/Rust-2024%20Edition-f97316?logo=rust&logoColor=white" alt="Rust 2024" /></a>
  <img src="https://img.shields.io/badge/ES%20Protocol-8.15%20Compatible-0ea5e9" alt="ES 8.15 Compatible" />
  <img src="https://img.shields.io/badge/SIMD-ARM64%20NEON%20%7C%20x86__64%20AVX2-10b981" alt="SIMD Accelerated" />
  <img src="https://img.shields.io/badge/Deploy-Single%20Binary%20(22%20MB)-6366f1" alt="Single Binary" />
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-Apache--2.0-blue.svg" alt="License Apache-2.0" /></a>
</p>

<p>
  <a href="#为什么选择-rustsearch">为什么选择</a> ·
  <a href="#核心特性">核心特性</a> ·
  <a href="#系统架构">系统架构</a> ·
  <a href="#快速开始">快速开始</a> ·
  <a href="#内置管理控制台">内置控制台</a> ·
  <a href="#实测性能数据">性能实测</a> ·
  <a href="#es-协议兼容矩阵">兼容矩阵</a> ·
  <a href="docs/TECHNICAL_DESIGN.md">技术设计文档</a>
</p>

</div>

---

## 为什么选择 RustSearch

传统 Elasticsearch + Kibana 技术栈在生产环境中常面临 **JVM GC 尾延迟抖动、内存占用高、Kibana 独立部署维护繁琐、中文分词需额外装插件、冷热数据成本高** 等痛点。

**RustSearch** 从存储内核到分布式共识全部基于 Rust 原生自研，面向“**现有 ES 业务换个地址就能接、运维打开浏览器就能管、大数据量依然低延迟低成本**”的目标设计：

| 维度 | 传统 Elasticsearch + Kibana | RustSearch |
| :--- | :--- | :--- |
| **部署形态** | JVM 节点 + 独立 Kibana + 外部插件 | **单一可执行文件（~22 MB）**，启动即带 `/_ui` 管理台 |
| **运行时与尾延迟** | JVM 堆内存开销大，易受 GC 停顿影响 | **零 JVM、无 GC**，确定性内存熔断器（`CircuitBreaker`） |
| **存储内核** | 基于 Lucene 通用倒排引擎 | 自研 `.rseg` v2 **倒排 + 列存 + 向量**混合段引擎，支持 4096 行块级 ZoneMap/Bloom 剪枝 |
| **执行与聚合** | JVM 标量逐行执行 | **ARM64 NEON / x86_64 AVX2 显式 SIMD**、Block-Max WAND、4096 行批处理列存聚合 |
| **中文分词** | 需额外下载匹配版本的 `analysis-ik` 插件 | **开箱内置**，原生映射 `ik_smart` / `ik_max_word` / `smartcn` |
| **向量与混合搜索** | 需高内存承载 HNSW | 内置 **HNSW + SQ8 8-bit 标量量化** 与 **BM25 + 向量 RRF 融合排序** |
| **冷热分层与集群** | 依赖商业特性与重型节点角色 | 原生 **OpenRaft 共识 + HTTP/2 复制 + S3/FS 对象存储冷层与本地块缓存** |

---

## 核心特性

- **ES 8.x 协议零改代码接入**：完整实现 `X-Elastic-Product: Elasticsearch` 与 `application/vnd.elasticsearch+json; compatible-with=8` 握手协商、标准错误信封、UTF-16LE Murmur3 分片路由，现有 ES 客户端与脚本修改端点 URL 即可复用。
- **自研混合存储内核（`rs-storage` + `rs-vector`）**：
  - 崩溃安全分代 WAL（CRC32 校验、Group Commit 与半写尾部自动截断恢复）。
  - `.rseg` v2 复合段格式：同时封装段级 + 4096 文档块级 Mini-ZoneMap/Bloom Filter、FST 词典 + 128 文档 Block-Max 位压缩倒排与位置索引、字典编码列存 Fast Fields、64 文档 Zstd 压缩 `_source` 行存、HNSW+SQ8 向量段与 `RoaringBitmap` 删除位图。
  - MVCC 乐观并发控制与后台自动段合并（Force Merge / Tiered Merge）。
- **SIMD 向量化与剪枝执行引擎（`rs-query`）**：
  - ARM64 NEON / x86_64 AVX2 显式 SIMD 加速（前缀和解码、列存统计、向量内积/L2/余弦距离）。
  - Block-Max WAND（BMW）Top-K 提前跳过、4096 行块级 ZoneMap 跳过、不可变段级 Filter Cache。
  - 完整 Tier 1+2 Query DSL（`bool` / `nested` / `fuzzy` / `dis_max` / `boosting` / `function_score` / `knn` / RRF 混合检索）、零 JVM 沙箱 Painless 表达式子集、PIT / Scroll / `search_after` 深度分页。
  - 向量化列存聚合与两阶段分布式归并：支持 `terms`、`multi_terms`、`date_histogram`、`auto_date_histogram`、`date_range`、`cardinality`（4KB 固定内存 HyperLogLog++）、`percentiles`/`percentile_ranks`（可合并 T-Digest）、`weighted_avg`、`top_hits`、`composite` 及 `bucket_sort`/`bucket_selector`/`cumulative_sum`/`derivative` 等 Pipeline 聚合。
- **原生分布式集群与冷热分层（`rs-cluster`）**：
  - 基于 `openraft` 的强一致元数据共识与持久化状态机，支持多节点自动选主与 Leader 转发。
  - HTTP/2 内部 RPC（默认 `9300`）承载主副分片均衡路由、写复制与自适应副本 Scatter-Gather 检索。
  - 支持本地文件系统（`fs://`）与 AWS S3 / MinIO / OSS（Signature V4，`s3://`）冷层对象存储、Range Read 按需拉取与有界本地块缓存。
  - 内置 ILM 热温冷生命周期策略与 `_rollover`，内置 `_snapshot` 备份恢复与重命名正则。
- **企业级安全与可观测性（`rs-security` + `rs-telemetry`）**：
  - 原生 `rustls` HTTPS/TLS、Basic Auth、ES 兼容 API Key（`ApiKey <base64>`）、索引通配符粒度 RBAC 权限控制。
  - 内置 Prometheus `/_metrics` 指标暴露、慢查询自动采集与查询阶段执行剖析（`profile: true`）。
- **单二进制内置 Web 控制台（`rs-console` + `console-ui`）**：
  - 无需额外部署 Kibana，访问 `/_ui` 即可使用集群大盘、Discover、Dev Tools、分片拓扑、数据治理、RBAC 安全与慢查询诊断等 8 大模块。

---

## 系统架构

```mermaid
flowchart TB
    Client["ES 8.x Clients / SDKs / curl / Browser"] --> Edge["HTTP / HTTPS (rustls) :9200"]

    subgraph Server["rustsearch Single Binary"]
        Edge --> Proto["rs-protocol (ES 8.x REST & Headers)"]
        Edge --> Sec["rs-security (RBAC / Basic / API Key)"]
        Edge --> UI["rs-console (Embedded React Console /_ui)"]
        Edge --> Tel["rs-telemetry (Metrics /_metrics & Profiler)"]

        Proto --> Coord["rs-cluster (OpenRaft Consensus / HTTP2 RPC :9300 / Scatter-Gather)"]
        Coord --> Query["rs-query (BMW Top-K / ZoneMap / FilterCache / SIMD Aggs / RRF)"]
        Coord --> Gov["Lifecycle (ILM / Rollover / Snapshot / Cold Store)"]
        Query --> Schema["rs-schema (Dynamic Mapping / Chinese Analyzers / Pipeline / Painless)"]
        Query --> Store["rs-storage (WAL + .rseg v2 Hybrid Segments + MVCC)"]
        Store --> Vec["rs-vector (HNSW + SQ8)"]
        Store --> SIMD["rs-common (NEON / AVX2 SIMD + Murmur3 + CircuitBreaker)"]
    end

    Coord <--> Peers["Peer Nodes (:9300 Raft & Replication)"]
    Gov <--> Cold["Cold Tier Object Store (S3 SigV4 / FS + Local NVMe Cache)"]
```

更详尽的存储字节布局、分片状态机、执行引擎与容错设计请参阅 [docs/TECHNICAL_DESIGN.md](docs/TECHNICAL_DESIGN.md)。

---

## 快速开始

### 环境要求

- **Rust 工具链**：支持 Rust 2024 Edition（`rustc >= 1.85`）
- **Node.js**：`>= 18`（仅首次源码编译内置前端控制台 `console-ui/dist/` 时需要）

### 1. 从源码构建

> [!IMPORTANT]
> `rs-console` 在编译期通过 `rust-embed` 将 `console-ui/dist/` 打入单二进制中，仓库默认忽略构建产物，**Clone 后首次执行 `cargo build` 前需先构建前端资源**。

```bash
git clone https://github.com/yuhuotech/rustsearch.git
cd rustsearch

# 1) 构建内置 Web 控制台静态资源（约 300 KB）
cd console-ui && npm install && npm run build && cd ..

# 2) 构建生产级单二进制（rustsearch 服务端 + rsctl 命令行工具）
cargo build --release --bins
```

构建产物位于：
- `./target/release/rustsearch` — 服务端主程序（含内置管理台）
- `./target/release/rsctl` — 健康检查、并发压测与在线迁移 CLI

### 2. 单机模式启动

```bash
./target/release/rustsearch --data-dir ./data
```

启动后即可直接访问：
- **ES 8.x REST API**：`http://127.0.0.1:9200/`
- **内置 Web 管理台**：`http://127.0.0.1:9200/_ui`
- **Prometheus 指标**：`http://127.0.0.1:9200/_metrics`

快速体验中文检索与协议握手：

```bash
# 验证 ES 8.x 响应头与节点信息
curl -i http://127.0.0.1:9200/

# 写入测试文档（自动动态推断 Mapping）
curl -X POST http://127.0.0.1:9200/articles/_doc/1?refresh=true \
  -H 'Content-Type: application/json' \
  -d '{"title": "RustSearch 分布式高性能搜索引擎", "category": "database", "latency_ms": 1.2}'

# 中文全文检索 + 统计聚合
curl -X POST http://127.0.0.1:9200/articles/_search \
  -H 'Content-Type: application/json' \
  -d '{
    "query": { "match": { "title": "分布式搜索" } },
    "aggs": { "avg_latency": { "avg": { "field": "latency_ms" } } }
  }'
```

### 3. 启动 3 节点 OpenRaft 分布式集群

```bash
# 节点 1（初始引导节点，开启本地冷层对象仓）
./target/release/rustsearch \
  --node-id 1 --node-name node-1 --port 9200 --transport-port 9300 \
  --data-dir ./data/n1 --cold-store fs://./data/cold

# 节点 2（通过 seed 加入集群）
./target/release/rustsearch \
  --node-id 2 --node-name node-2 --port 9201 --transport-port 9301 \
  --seed-nodes 127.0.0.1:9300 --data-dir ./data/n2

# 节点 3（通过 seed 加入集群）
./target/release/rustsearch \
  --node-id 3 --node-name node-3 --port 9202 --transport-port 9302 \
  --seed-nodes 127.0.0.1:9300 --data-dir ./data/n3

# 查看集群节点与 Leader 状态
curl "http://127.0.0.1:9200/_cat/nodes?v"
```

### 4. 开启 HTTPS (TLS) 与 RBAC 安全模式

```bash
./target/release/rustsearch \
  --data-dir ./data \
  --security-enabled \
  --bootstrap-password "YourStrongPassword!" \
  --tls-cert ./cert.pem \
  --tls-key ./key.pem

# 使用默认超级管理员 elastic 访问
curl -k -u "elastic:YourStrongPassword!" https://127.0.0.1:9200/_cluster/health
```

### 5. 现有 ES 8.x 客户端零改代码复用示例

任何标准 ES 8.x 客户端（Python / Go / Java / Node.js）只需把地址指向 RustSearch 即可直接使用：

```python
from elasticsearch import Elasticsearch

es = Elasticsearch("http://127.0.0.1:9200")

# 1. 创建含中文分词与稠密向量字段的索引
es.indices.create(
    index="products",
    mappings={
        "properties": {
            "title": {"type": "text", "analyzer": "ik_max_word", "search_analyzer": "ik_smart"},
            "price": {"type": "double"},
            "embedding": {"type": "dense_vector", "dims": 4, "similarity": "cosine"},
        }
    },
)

# 2. 写入文档并立即刷新
es.index(
    index="products",
    id="p1",
    document={"title": "机械键盘静音红轴", "price": 399.0, "embedding": [0.9, 0.1, 0.2, 0.0]},
    refresh="true",
)

# 3. BM25 全文 + HNSW 向量 RRF 混合检索
resp = es.search(
    index="products",
    query={"match": {"title": "静音键盘"}},
    knn={"field": "embedding", "query_vector": [0.88, 0.12, 0.18, 0.0], "k": 10},
    rank={"rrf": {"window_size": 50, "rank_constant": 60}},
)
print(resp["hits"]["hits"])
```

---

## 内置管理控制台

无需部署和维护 Kibana，浏览器直接打开 `http://<host>:9200/_ui`（或通过 `--console-port` 指定独立控制台端口）即可访问内嵌的 8 大运维与开发模块：

1. **集群大盘（Overview）**：实时吞吐、QPS、P50/P99 延迟、文档与磁盘规模、SIMD 加速状态与熔断水位。
2. **数据探索（Discover）**：按索引和时间范围快速检索、字段分布统计、JSON 文档展开。
3. **开发控制台（Dev Tools）**：交互式 ES REST 请求编辑器，内置 **BMW / ZoneMap / FilterCache 执行剖析（Execution Profile）** 可视化。
4. **索引与分片管理（Indices & Shards）**：Mapping 字段检查、分片/段/墓碑统计、一键 Refresh / Force Merge / 删除。
5. **集群拓扑与熔断缓存（Cluster Topology）**：OpenRaft 节点角色、Primary/Replica 路由视图、内存熔断器与冷存本地块缓存命中率。
6. **数据治理（Governance）**：Ingest Pipeline 管理与 `_simulate` 调试、Index Templates、ILM 策略与阶段状态、Snapshot 仓库与备份恢复。
7. **安全中心（Security）**：RBAC 用户、角色权限、ES 兼容 API Key 签发与吊销，支持页面内配置认证头。
8. **慢查询诊断（Slow Queries）**：自动捕获超过 `--slow-query-ms` 阈值的查询 DSL、耗时与分片执行明细。

---

## 实测性能数据

以下基准数据由内置压测工具 `rsctl bench` 在本地 **Apple Silicon 15 核（macOS ARM64）** 真实运行测得（200,000 文档，含全文索引、列存 Fast Fields 与 Zstd `_source`）：

| 测试场景 | 集群配置 | 吞吐 / 磁盘占用 | 延迟（P50 / P99） |
| :--- | :--- | :--- | :--- |
| **并发 Bulk 写入** | 3 节点 OpenRaft / 6 分片 / 4 并发（经 Follower 写入） | **169,952 docs/s**（36.4 MB/s） | 总耗时 **1.18 s**（20 万文档） |
| **跨节点 BMW Top-10 全文检索** | 3 节点 / 6 分片 Scatter-Gather | **1,776.0 QPS** | **0.55 ms** / **1.28 ms** |
| **跨节点块级 ZoneMap + FilterCache 过滤** | 3 节点 / 6 分片 Scatter-Gather | **2,278.8 QPS** | **0.42 ms** / **0.76 ms** |
| **跨节点 20 万行 SIMD 列存聚合**（`terms`+`stats`+`percentiles`） | 3 节点两阶段归并 | **436.1 QPS** | **2.30 ms** / **2.43 ms** |
| **单节点并发 Bulk 写入与落盘体积** | 单节点 / 8 分片 / 4 并发 | **107,260 docs/s**；落盘 **29.4 MB**（原始 NDJSON 42.2 MB） | BMW Top-10：**0.36 ms** / **0.76 ms** |
| **`kill -9` 强杀崩溃恢复** | 单节点 WAL + 段 | 100% 恢复未 Flush WAL 文档与已落盘段文档 | 无数据丢失 |

> [!NOTE]
> 以上数据为单台开发机多进程实测结果；你可以直接使用 `rsctl bench` 指向 RustSearch 与同硬件的 Elasticsearch 8.x 节点进行同口径对比压测。TB 级多物理机集群与真实 ES 8.x 对比报告将在独立多机环境中补充。

---

## ES 协议兼容矩阵

| 兼容层级 | 涵盖能力 | 当前状态 |
| :--- | :--- | :---: |
| **Tier 0（握手与元数据）** | `/` 节点信息、`X-Elastic-Product`、ES 8.x Media Type 协商、`_cluster/health`、`_cat/indices` / `_cat/nodes` / `_cat/shards` / `_cat/aliases` / `_cat/allocation` | ✅ 已实现 |
| **Tier 1（核心读写与检索）** | 单文档 CRUD、`_bulk`、`_mget`、`_msearch`、`_count`、`_search`、`_delete_by_query`、`_update_by_query`、`_update`、`_reindex`、动态 Mapping、别名、中文分词（`ik_smart`/`ik_max_word`）、核心 Query DSL 与 Metric/Bucket 聚合 | ✅ 已实现 |
| **Tier 2（进阶分析与生产治理）** | HNSW+SQ8 向量检索与 RRF 混合排序、Nested、Fuzzy、PIT / Scroll / `search_after`、Painless 安全脚本子集、Ingest Pipeline、Index Templates、HLL++/T-Digest/Pipeline 聚合、ILM & `_rollover`、`_snapshot`、RBAC & API Key、TLS/HTTPS | ✅ 已实现 |
| **Tier 3（显式非目标）** | JVM Java 插件生态、X-Pack Machine Learning、Watcher、跨集群复制（CCR）、ES\|QL | ⛔ 不在范围 |

---

## 运维工具 `rsctl`

`rsctl` 提供健康检查、标准化并发压测与跨集群在线迁移校验能力：

```bash
# 1. 检查节点握手头与集群健康状态
./target/release/rsctl --url http://127.0.0.1:9200 health

# 2. 运行 20 万文档并发写入 + 全文 + 过滤 + 列存聚合压测
./target/release/rsctl --url http://127.0.0.1:9200 bench \
  --index bench-logs --docs 200000 --batch 5000 --shards 8 --concurrency 4 --queries 200

# 3. 从现有 Elasticsearch 7.x/8.x 或 RustSearch 高速迁移数据并抽样校验一致性
./target/release/rsctl migrate \
  --source http://old-es:9200 \
  --target http://127.0.0.1:9200 \
  --index my-logs --batch 2000 --verify
```

开启安全鉴权时，可通过 `--auth "Basic ..."` 或 `--auth "ApiKey ..."`（迁移命令支持 `--source-auth` / `--target-auth`）传入凭证。

---

## 常用启动参数与环境变量

所有核心参数均支持命令行标志、环境变量或 `--config <path.toml>` 配置文件：

| CLI 参数 | 环境变量 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- |
| `--port`, `-p` | `RS_HTTP_PORT` | `9200` | ES REST API 与内置控制台（`/_ui`）监听端口 |
| `--host` | `RS_HTTP_HOST` | `0.0.0.0` | HTTP 服务绑定地址 |
| `--console-port` | `RS_CONSOLE_PORT` | 未启用 | 可选，为 Web 控制台单独开启独立端口 |
| `--transport-port` | `RS_TRANSPORT_PORT` | `9300` | 集群内部 OpenRaft 与节点间 HTTP/2 RPC 端口 |
| `--node-id` / `--node-name` | `RS_NODE_ID` / `RS_NODE_NAME` | `1` / `rustsearch-node-1` | 节点唯一 Raft ID 与可读名称 |
| `--seed-nodes` | `RS_SEED_NODES` | 无 | 逗号分隔的种子节点 RPC 地址（如 `10.0.0.1:9300`） |
| `--data-dir`, `-d` | `RS_DATA_DIR` | `./data` | 本地 WAL、`.rseg` 段文件与元数据存储目录 |
| `--shards` | `RS_DEFAULT_SHARDS` | `1` | 新建索引的默认主分片数 |
| `--wal-sync` | `RS_WAL_SYNC` | `group_commit` | WAL 刷盘模式：`group_commit` \| `always` \| `none` |
| `--cold-store` | `RS_COLD_STORE` | 无 | 冷层对象存储 URI（`fs:///path` 或 `s3://bucket/prefix`） |
| `--s3-endpoint` / `--s3-region` | `RS_S3_ENDPOINT` / `RS_S3_REGION` | 无 / `us-east-1` | S3 / MinIO / OSS 自定义端点与区域 |
| `--security-enabled` | `RS_SECURITY_ENABLED` | `false` | 启用 RBAC、Basic Auth 与 API Key 鉴权 |
| `--bootstrap-password` | `RS_BOOTSTRAP_PASSWORD` | 无 | 首次启用安全模式时 `elastic` 超级管理员初始密码 |
| `--tls-cert` / `--tls-key` | `RS_TLS_CERT` / `RS_TLS_KEY` | 无 | PEM 证书与私钥路径，配置后启用原生 `rustls` HTTPS |
| `--slow-query-ms` | `RS_SLOW_QUERY_MS` | `100` | 慢查询自动采集阈值（毫秒） |

---

## 测试与验证

```bash
# 运行全部 12 个 Crate 的单元测试与集成测试（23 项测试：含 3 节点真 OpenRaft、SIMD、WAL 撕裂恢复、HNSW、RBAC 与冷存缓存）
cargo test --workspace

# 运行 ES 8.x 全链路黑盒兼容测试套件（8 大端到端场景）
RS_TEST_URL=http://127.0.0.1:9200 python3 tests/es_compat/test_es8_compat.py
```

---

## 项目目录结构

```text
rustsearch/
├── assets/                  # 项目矢量 Logo（logo.svg、明暗主题 Banner）
├── console-ui/              # React 19 + TypeScript + Vite 内嵌管理控制台源码
├── docs/
│   └── TECHNICAL_DESIGN.md  # 整体技术架构与存储内核设计文档
├── tests/
│   └── es_compat/           # ES 8.x 协议黑盒兼容性测试套件
└── crates/
    ├── rs-common/           # ES 错误模型、Murmur3 分片路由、NEON/AVX2 SIMD、Bloom、CircuitBreaker
    ├── rs-schema/           # Dynamic Mapping、Date Math、内置中文分词、Ingest Pipeline、Painless 子集
    ├── rs-vector/           # HNSW 向量索引与 SQ8 标量量化
    ├── rs-storage/          # 分代 WAL、.rseg v2 混合段引擎、MVCC 分片与索引管理
    ├── rs-query/            # Query DSL、BMW Top-K、FilterCache、HLL++/T-Digest、SIMD 列存与管道聚合
    ├── rs-telemetry/        # 环形时序指标、Prometheus /_metrics 与慢查询 Profiler
    ├── rs-security/         # RBAC 权限存储、Basic Auth 与 ES 兼容 API Key
    ├── rs-cluster/          # OpenRaft 共识、HTTP/2 复制与 Scatter-Gather、S3/FS 冷层、ILM、Snapshot
    ├── rs-protocol/         # ES 8.x REST API 路由、强制协议头协商与鉴权中间件
    ├── rs-console/          # 管理台后端 API 与 rust-embed 静态资源挂载
    ├── rs-server/           # rustsearch 主程序入口（含 rustls TLS 与后台任务调度）
    └── rs-cli/              # rsctl 运维、压测与跨集群在线迁移工具
```

---

## 品牌标识

项目矢量 Logo 位于 [`assets/logo.svg`](assets/logo.svg)，同时提供适配浅色与深色主题的横版 Banner（[`assets/banner-light.svg`](assets/banner-light.svg) / [`assets/banner-dark.svg`](assets/banner-dark.svg)），可直接用于文档、演示文稿或集成页面。

<p align="center">
  <img src="assets/logo.svg" alt="RustSearch Logo" width="128" />
</p>

---

## 参与贡献

欢迎通过 Issue 反馈协议兼容差异、性能场景或新特性建议，也欢迎直接提交 Pull Request：

1. Fork 本仓库并创建特性分支（如 `feat/your-feature`）。
2. 提交前请确保 `cargo test --workspace` 全量通过；若修改了前端源码，请同时验证 `cd console-ui && npm run build`。
3. 涉及 ES 协议行为变更时，建议在 `tests/es_compat/test_es8_compat.py` 中补充对应回归用例。

## 开源协议

本项目基于 [Apache License 2.0](LICENSE) 开源。
