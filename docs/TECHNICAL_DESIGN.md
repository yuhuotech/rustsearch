# RustSearch 整体技术设计文档

> **项目定位**：基于 Rust 从零构建的新一代高性能、100% 协议兼容 Elasticsearch（主基线 8.x）的分布式搜索与分析引擎，原生内嵌现代化 Web 管理控制台，单二进制开箱即用。  
> **文档状态**：Draft v1.0（待评审确认后启动 Phase 1 开发）  
> **目标平台**：Linux (`x86_64` / `aarch64`) 为主生产平台，完整支持 macOS (`aarch64` / `x86_64`) 开发与运行。

---

## 1. 目标评估、核心判断与务实边界

在启动编码前，必须先对两个核心硬目标——**“100% 兼容 ES 协议和语法”**与**“TB 级数据下性能超过 ES 10 倍以上”**——做诚实的工程边界界定，明确主战场与取舍，避免架构失焦或项目失控。

### 1.1 关于“100% 兼容 ES 协议与客户端”的边界与策略

Elasticsearch 历经 15 年演进，拥有数千个 REST 端点，且 7.x 与 8.x 在 `_doc`/`type`、媒体类型协商及响应头上存在差异；同时包含强绑定 JVM 字节码的 Painless 脚本以及闭源商业能力（ML/Watcher/CCR 等）。若试图首期全量覆写所有边缘特性，会导致项目无限期延宕。

**唯一主推策略：协议主基线锁定 + 分层兼容矩阵 + 官方 SDK 黑盒门禁**

- **主协议基线**：以 **Elasticsearch 8.x REST 协议**为首要基线，同时向后兼容 **ES 7.x 无 type 路径**。
- **零改代码直连保障**：所有官方客户端（`elasticsearch-java`、`elasticsearch-py`、`go-elasticsearch`、`@elastic/elasticsearch`、`elasticsearch-rs`）及生态采集器（Filebeat / Logstash / Fluent Bit / Vector）在仅更换 Endpoint 地址后即可直接握手、建索引、Bulk 写入和查询。
- **分层推进（Tier 0 → Tier 3）**：优先将生产环境中占 **95%+ 流量的核心读写、Query DSL、Aggregations、Cluster/Cat API** 做到 100% 协议级精确对齐，再按需迭代高阶特性；明确剔除 JVM 插件与闭源商业模块。

### 1.2 关于“TB 级 10 倍于 ES 性能”的物理边界与攻坚主战场

坦诚而言，**没有任何引擎能在受限于硬件物理极限的维度上无条件超越 ES 10 倍**（例如：单盘 NVMe 全量顺序读受限于磁盘带宽；极简 1ms 单 Term 点查受限于 TCP RTT 与 HTTP/JSON 序列化开销）。

但在 **ES 真正的性能软肋与 TB 级生产主战场**，Rust + 现代列存/向量化/剪枝架构完全可以实现 **5x ~ 20x** 的量级超越：

| 性能维度 | ES (JVM + Lucene) 的根因瓶颈 | RustSearch 突破手段 | 目标倍率（同硬件对比 ES 8.x） |
| :--- | :--- | :--- | :--- |
| **Bulk 写入吞吐** | JVM 对象分配风暴、GC 停顿、单文档 JSON 解析开销大、合并写放大 | `simd-json` 流式解析 + Arena 内存池 + 无锁分片批写 + WAL 组提交 + 异步分层合并 | **5x ~ 10x** |
| **TB 级时间/过滤检索** | 跨海量分片盲目打开倒排链、缺乏块级元数据剪枝 | 段级 **Zone Map (Min/Max)** + **Bloom Filter** + 时间分区剪枝（直接跳过 90%+ 无关段） | **10x ~ 50x**（取决于选择率） |
| **全文 BM25 Top-K** | Lucene 逐文档评分 + JVM 虚调用开销 | **Block-Max WAND (BMW)** 块级上界跳过 + **SIMD Bitpacking** (`AVX2`/`NEON`) 解码 | **3x ~ 8x** |
| **TB 级聚合分析** | DocValues 火山模型（逐行虚函数回调、CPU Cache Miss 严重） | **列式存储（Columnar Fast Fields）+ 4096 行向量化批执行 + 字典 ID 直接分组** | **10x ~ 25x** |
| **P99 长尾延迟** | JVM Young/Full GC STW 抖动、Segment Merge 争抢 CPU/IO | 无 GC 架构 + 读写/合并线程池物理隔离 + IO 限流 | **延迟降低 5x ~ 10x** |
| **内存占用与磁盘体积** | JVM 对象头膨胀 + 堆内 FST/Fielddata 缓存开销 | `mmap` 堆外紧凑结构 + Zstd 分块字典压缩 + SIMD 列压缩 | **内存降 3x ~ 5x，体积降 2x ~ 4x** |

### 1.3 底层引擎选型决策：为何不直接套壳 Tantivy？

| 方案 | 优点 | 致命缺陷 | 结论 |
| :--- | :--- | :--- | :--- |
| **方案 A：直接套壳 Tantivy** | 启动快，自带基础倒排检索 | 强制静态 Schema（与 ES 动态 Mapping 冲突）；缺乏面向分析的向量化列存聚合；段格式与元数据难以深度定制 Zone Map/时间剪枝/Nested 语义 | **否决** |
| **方案 B：100% 从零手写所有基础算法** | 完全自主 | FST、Roaring、Bitpacking、Zstd、Raft 等成熟底层原语手写耗时极长且易出隐蔽 Bug | **否决** |
| **方案 C（唯一主推）：自研 ES 原生混合引擎内核 (`rs-storage`) + 复用工业级无状态原语库** | 完全掌控动态 Mapping、双模段格式（倒排+列存）、BMW 与向量化聚合、Zone Map 剪枝及分布式复制；同时借助 `fst`、`roaring`、`simd-json`、`openraft`、`zstd` 避免重复造底层轮子 | 前期内核设计复杂度较高，需要严密的分阶段验证 | **采用** |

---

## 2. 整体系统架构

### 2.1 分层架构总览

RustSearch 采用**统一单二进制架构**：单机启动即构成 1 节点完整集群（内置控制台），增加配置即可横向扩展为多节点分布式集群，无 ZooKeeper、无 Kibana、无 JVM 等任何外部依赖。

```mermaid
flowchart TD
    Client["ES 官方客户端 / curl / Beats / 浏览器"] --> Gateway

    subgraph Node["RustSearch 单二进制节点"]
        Gateway["协议网关层 (rs-http / Axum + Hyper)"]
        Gateway -->|"/索引与ES REST API"| Compat["ES 协议兼容层 (rs-protocol)"]
        Gateway -->|"/_ui 与 /_ui/api/*"| Console["内置 Web 控制台 (rs-console / rust-embed)"]

        Compat --> Planner["分布式查询规划与路由层 (rs-query)"]
        Console --> Metrics["内置监控与慢查询采集 (rs-telemetry)"]
        Console --> Planner

        Planner -->|"本地分片执行"| Executor["向量化执行引擎 (BMW + SIMD + Columnar Agg)"]
        Planner -->|"跨节点 gRPC/Tonic Scatter-Gather"| Cluster["集群协调与分片复制层 (rs-cluster / OpenRaft)"]

        Executor --> Storage["核心混合存储引擎 (rs-storage)"]
        Cluster --> Storage

        subgraph StorageDetail["分片存储结构 (Per-Shard)"]
            WAL["顺序 WAL 日志 (Group Commit)"]
            Mem["无锁 Arena 写缓冲 (MemTable)"]
            Seg["不可变段 (.rseg: ZoneMap + 倒排 + 列存 + 行存 + 向量)"]
        end

        Storage --> WAL
        Storage --> Mem
        Storage --> Seg
        Seg --> LocalNVMe["本地 NVMe 热存 / 页缓存"]
        Seg --> ColdS3["对象存储冷层 (S3 / MinIO / OSS，按需拉取)"]
    end
```

### 2.2 核心设计原则

1. **Zero-GC & 确定性延迟**：全栈 Rust 实现，配合 `tikv-jemallocator` 与查询级 Arena (`bumpalo`) 消除长尾停顿与内存碎片。
2. **Pruning-First（剪枝优先）**：在 TB 级场景，最快的 IO 是“不做 IO”。从集群分区级 → 段级（Zone Map/Bloom）→ 块级（Block-Max WAND/SkipList）建立三级剪枝防线。
3. **Columnar-First 聚合**：搜索走倒排，聚合/排序走对齐的列式块，执行层以 4096 文档为批处理单元（Vectorized Batch），充分榨干 CPU L1/L2 Cache 与 SIMD 流水线。
4. **物理资源隔离**：Ingest（写入）、Search（查询）、Merge（后台段合并）、Cluster RPC 使用独立运行时/线程池与内存配额，防止重型后台 Merge 或大聚合拖垮线上查询。
5. **契约先行，测试驱动兼容**：ES 协议层的每个端点均对照 ES 8.x 官方 OpenAPI / REST Spec 建模，并通过主流官方客户端实跑回归。

### 2.3 Cargo Workspace 模块规划

项目采用清晰的多 crate Workspace 结构，边界单向依赖，便于独立单测与基准测试：

```text
rustsearch/
├── Cargo.toml                  # Workspace 根配置
├── docs/
│   └── TECHNICAL_DESIGN.md     # 本文档
├── crates/
│   ├── rs-common/              # 基础类型、统一错误码(ES Error语义)、配置、SIMD 抽象与 CPU 特性检测
│   ├── rs-schema/              # ES Mapping 模型、动态字段推导引擎、Analyzer 分词管道(含内置中文分词)
│   ├── rs-storage/             # 核心存储引擎：WAL、MemTable、.rseg 段格式(ZoneMap/倒排/列存/行存/墓碑)、Merge
│   ├── rs-vector/              # 向量检索模块：HNSW 图索引、SQ8/BQ 量化、SIMD 距离计算 (Phase 4)
│   ├── rs-query/               # Query DSL AST、查询优化器、Block-Max WAND、向量化聚合引擎、Highlight/Sort
│   ├── rs-protocol/            # ES 7.x/8.x 请求/响应数据结构、Header 协商、NDJSON Bulk 解析、错误序列化
│   ├── rs-cluster/             # OpenRaft 元数据共识、分片路由(Murmur3)、主从复制、Scatter-Gather RPC、S3 冷存
│   ├── rs-telemetry/           # 内置环形时序指标、Prometheus 导出、慢查询 Profiler 与执行计划采集
│   ├── rs-console/             # 控制台后端内部 API (/_ui/api/*) + 编译期嵌入前端 dist (rust-embed)
│   ├── rs-server/              # 主服务入口(二进制: rustsearch)、Axum 路由组装、优雅停机、内存熔断器
│   └── rs-cli/                 # 运维/压测/迁移命令行工具(二进制: rsctl)
├── console-ui/                 # 内置 Web 控制台前端工程 (React + TypeScript + Vite + Tailwind)
├── benches/                    # Criterion 微基准 + 端到端对标 ES 8.x 压测套件
└── tests/
    └── es_compat/              # 官方 Python/Go/JS/Java ES 客户端黑盒兼容性测试套件
```

---

## 3. 100% ES 协议与语法兼容设计

### 3.1 官方客户端零改动接入的关键细节

ES 官方 8.x 客户端在每次连接时会进行严格的产品校验和版本协商，必须精确实现以下协议契约：

1. **强制产品标识头**：所有 ES 协议响应必须返回：
   - `X-Elastic-Product: Elasticsearch`
   - `Content-Type: application/vnd.elasticsearch+json; compatible-with=8`（或按客户端 `Accept` 头回退 `application/json`）
   - `X-Elastic-Compat-Engine: RustSearch`（自定义诊断头，不影响客户端）
2. **根路径握手响应 (`GET /`)**：严格返回 ES 8.x 兼容 JSON 结构（包含 `name`、`cluster_name`、`cluster_uuid`、`version.number: "8.15.0"`、`version.build_flavor: "default"`、`version.lucene_version`、`tagline: "You Know, for Search"`），确保 Java/Python/Go/JS/Rust 客户端及 Beats 无报错通过握手。
3. **标准错误信封**：任何 4xx/5xx 均输出 ES 标准错误格式（含 `error.root_cause`、`error.type` 如 `index_not_found_exception` / `mapper_parsing_exception` / `version_conflict_engine_exception`、`error.reason`、`status`），保证客户端异常捕获逻辑 100% 复用。
4. **URL 与控制台隔离**：所有控制台静态资源和内部接口统一挂载于保留前缀 `/_ui` 和 `/_ui/api/*`（ES 规范禁止用户索引以 `_` 开头），确保与任何用户索引名零冲突。
5. **内容编码与流式传输**：原生支持请求/响应 `gzip` / `zstd` 压缩及 `application/x-ndjson` 流式解析（`_bulk`、`_msearch`）。

### 3.2 分层兼容性矩阵

| 层级 | 覆盖范围 | 详细 API 与语法清单 | 目标阶段 |
| :--- | :--- | :--- | :--- |
| **Tier 0：握手与集群探活** | 客户端接入与运维观测 | `GET /`, `GET /_cluster/health`, `GET /_cluster/state`, `GET /_cluster/stats`, `GET /_nodes`, `GET /_cat/indices`, `GET /_cat/shards`, `GET /_cat/nodes`, `GET /_cat/health`, `GET /_cat/count`, `GET /_cat/aliases` | Phase 1 |
| **Tier 1A：索引与文档生命周期** | 全量核心读写操作 | `PUT/GET/HEAD/DELETE /{index}`, `PUT/GET /{index}/_mapping`, `PUT/GET /{index}/_settings`, `POST /_aliases`, `GET /{index}/_alias`, `PUT/GET /_index_template/{name}`, `PUT/POST/GET/HEAD/DELETE /{index}/_doc/{id}`, `POST /{index}/_create/{id}`, `POST /{index}/_update/{id}`, `POST /_bulk`, `POST /{index}/_bulk`, `GET/POST /_mget`, `POST /{index}/_refresh`, `POST /{index}/_flush`, `POST /{index}/_forcemerge`, `POST /{index}/_delete_by_query`, `POST /{index}/_update_by_query`, `POST /_reindex` | Phase 1~2 |
| **Tier 1B：Query DSL** | 高频全文、精确、范围与复合查询 | `match_all`, `match_none`, `term`, `terms`, `ids`, `exists`, `range`, `prefix`, `wildcard`, `regexp`, `fuzzy`, `match`, `match_phrase`, `match_phrase_prefix`, `multi_match` (`best_fields`/`most_fields`/`cross_fields`/`phrase`), `query_string`, `simple_query_string`, `bool` (`must`/`filter`/`should`/`must_not`/`minimum_should_match`), `constant_score`, `boosting`, `dis_max`, `nested`, `function_score`（核心打分因子） | Phase 1~2 |
| **Tier 1C：检索控制与分页** | 排序、高亮、深度分页、剖析 | `from`/`size`, `track_total_hits`, `sort` (字段/`_score`/`_doc`/`missing`), `_source` (bool/includes/excludes), `fields`/`docvalue_fields`, `highlight` (统一高亮器 Unified), `search_after`, `POST /{index}/_pit` (Point in Time), `scroll`, `_msearch`, `_count`, `explain`, `profile` | Phase 1~2 |
| **Tier 1D：Aggregations** | 桶聚合、指标聚合、嵌套与管道 | **Metrics**: `avg`, `sum`, `min`, `max`, `value_count`, `stats`, `extended_stats`, `cardinality` (HyperLogLog++), `percentiles` (TDigest), `percentile_ranks`, `top_hits`, `weighted_avg`；**Buckets**: `terms`, `multi_terms`, `date_histogram`, `auto_date_histogram`, `histogram`, `range`, `date_range`, `filters`, `filter`, `missing`, `nested`, `composite`；**Pipeline**: `bucket_sort`, `bucket_selector`, `sum_bucket`, `avg_bucket`, `cumulative_sum`, `derivative` | Phase 1~2 |
| **Tier 2：高阶生态能力** | 中文搜索、向量、生命周期、安全 | 内置高性能中文分词器（`ik_max_word`/`ik_smart` 兼容别名，开箱即用免装插件）、Ingest Pipeline（`set`/`remove`/`grok`/`date`/`json`/`gsub`/`lowercase`/`split`/`script`）、ILM 生命周期策略（Hot/Warm/Cold/Delete 自动 Rollover）、`_knn` / `knn` 向量混合检索（RRF）、`_snapshot` 快照管理、轻量脚本引擎（兼容常见 Painless 表达式子集）、TLS/Basic Auth/API Key/RBAC | Phase 2~4 |
| **Tier 3：明确暂不纳入** | JVM/闭源商业模块 | 原生 Java 插件加载、X-Pack ML、Watcher、Graph、CCR 跨集群复制、ES\|QL（可后续独立规划） | 不承诺 |

### 3.3 动态 Mapping 与分词架构 (`rs-schema`)

- **动态 Mapping 推导**：与 ES 规则一致——首次写入未知字段时自动推断类型（`text` 自动附加 `.keyword` 多字段、`long`/`double`/`boolean`/`date` 自动识别 ISO-8601 与自定义 `dynamic_date_formats`、`object` 递归扁平化展开），支持 `dynamic: true | false | strict | runtime`。
- **Schema 变更并发安全**：写入线程遇到新字段时生成 `MappingPatch` 提交至 Master（单机直接原子提交），通过 Epoch 版本号广播至同索引分片，保证旧段兼容缺省字段、新段立即生效，零停机。
- **开箱即用分词管道**：模块化 `CharFilter -> Tokenizer -> TokenFilter` 流水线。除内置 ES 标准分词器（`standard`、`whitespace`、`keyword`、`simple`、`ngram`、`edge_ngram`、`pattern`）外，原生集成高性能 Rust 中文分词引擎，直接映射 `ik_smart`、`ik_max_word` 及 `smartcn` 名称，用户迁移中文 ES 业务无需再折腾插件安装与词库同步。

---

## 4. 核心混合存储引擎设计 (`rs-storage`)

存储引擎是决定写入吞吐、查询延迟、内存占用与磁盘成本的基石。每个分片（Shard）都是一个独立的 LSM 风格（Append-Only Immutable Segments）存储引擎实例，由**顺序 WAL + 无锁内存缓冲 + 不可变双模段（`.rseg`）+ 墓碑位图**组成。

### 4.1 写入路径（Write Path）与 NRT 机制

```mermaid
sequenceDiagram
    participant Client as 客户端 Bulk 请求
    participant HTTP as rs-http (simd-json)
    participant Router as 分片路由 (Murmur3)
    participant WAL as 分片 WAL (Group Commit)
    participant Mem as MemTable (Arena)
    participant Flusher as 异步段构建器

    Client->>HTTP: POST /_bulk (NDJSON)
    HTTP->>Router: 零拷贝流式拆包 + 动态 Mapping 校验
    Router->>WAL: 批量追加操作记录 (分配递增 _seq_no)
    WAL-->>WAL: 组提交刷盘 (每批一次 fdatasync / io_uring)
    WAL->>Mem: 写入无锁 Arena 倒排/列存临时缓冲
    Mem-->>Client: 返回 Bulk Ack (亚毫秒级)
    Note over Mem,Flusher: 每 1s (refresh_interval) 或达到 64MB 阈值
    Mem->>Flusher: 冻结 MemTable 切换新缓冲 (无阻塞)
    Flusher->>Flusher: 排序词典 + SIMD 编码 + 生成 ZoneMap + Zstd 落盘 .rseg
    Flusher-->>Router: 原子替换 Reader Snapshot (新数据立即搜到)
```

**关键写入加速设计**：
1. **SIMD 流式 JSON 解析**：Bulk 请求不整体读入 `serde_json::Value` 树（避免海量小 `String`/`HashMap` 堆分配），而是用 `simd-json` 逐行零拷贝按字段 Schema 直接投影提取到 `Arena` 中。
2. **WAL Group Commit**：同一分片的并发写入请求自动合批落盘（微秒级窗口聚合），将数千次随机小刷盘合并为单次顺序追加，兼顾 **Crash-Safe 零丢数** 与超高吞吐。
3. **无锁快照读（MVCC Snapshot）**：每次 Refresh 仅做一次轻量级不可变段列表的 `ArcSwap` 指针切换，读线程全程无锁，不受写入与后台 Merge 阻塞。
4. **原地更新与删除**：维护每段的 **Roaring Bitmap 墓碑文件（`deletes.bin`）** 与分片级主键哈希表（`id -> (segment_id, doc_id, _seq_no, _primary_term)`），支持高效幂等更新、删除和 ES 乐观并发控制。

### 4.2 不可变段物理格式（`.rseg` 复合文件）

为了同时拿下**全文检索 5x~8x**与**TB 级聚合 10x~25x**，一个 `.rseg` 段在同一段内对齐保存 5 类子区，全部通过 64-byte 对齐支持 `mmap` 零拷贝读取与对象存储 Range Read：

```text
Segment (.rseg)
├── header.meta         # Magic、版本号、Segment ID、文档数、各子区文件偏移与校验和 (xxHash3)
├── zonemap.bin         # [剪枝层] 段级与每 4096 文档块级 Min/Max、Null 计数、时间范围、字段 Bloom Filter
├── inverted.bin        # [倒排层] FST Term 词典 + 128-doc SIMD Bitpacked 倒排链 + Block-Max BM25 上界 + SkipList + 词位(Positions)
├── columnar.bin        # [列存层] Fast Fields，按列独立存储、4096 行对齐向量块 (Dict / FOR / Bitpack / RLE)
├── store.bin           # [行存层] _source 原始文档，每 32KB 分块 Zstd (支持段级共享字典) 压缩
├── vector.bin          # [向量层] 可选，HNSW 图 + SQ8/BQ 量化向量块
└── deletes.bin         # [墓碑层] 独立可变小文件，Roaring Bitmap 记录已删除/被覆盖的局部 doc_id
```

**核心存储黑科技细节**：
- **128-doc SIMD Bitpacked Postings**：倒排链每 128 个文档 ID 为一个块，存储差分值（Delta）的最小位宽（Bitpacking），解包单块 128 个 `u32` 仅需几条 AVX2/NEON 指令（单核可达 40 亿+ 整数/秒）；同时块头附带 `max_doc_id`、`max_tf`、`max_bm25_score` 用于 Block-Max WAND 直接整块跳过。
- **双级 Zone Map（段级 + 块级）**：不仅记录整个 Segment 的 `[min_ts, max_ts]` 和数值极值，还每 4096 行记录一个 Mini-ZoneMap。TB 级日志查某 15 分钟内的错误，99% 的历史段在打开倒排前就被直接淘汰。
- **列存字典编码直算**：对 `keyword` 等低/中基数字段，列存只存紧凑的字典整数 ID（`u8`/`u16`/`u32`），排序与 `terms` 聚合全程在紧凑整数数组上运行，最终仅对 Top-N 结果反查字符串，内存带宽消耗降低 5~10 倍。
- **Zstd 共享字典压缩 `_source`**：日志/电商 JSON 存在大量重复键名与结构，为每段训练 32KB Zstd 字典，可将 `_source` 存储体积压至 ES 默认 LZ4 的 **1/3 ~ 1/2**。

### 4.3 后台段合并策略（Tiered Merge Policy）

- 采用改进型 **Tiered + Time-Aware Merge Policy**：优先合并时间范围相邻、大小相近的小段；单段默认上限 5GB（可配）；已过期只读历史段合并完成后自动触发冻结（Frozen）与冷层归档。
- 合并任务在独立低优先级 IO 线程池执行，内置令牌桶 IO 限速（默认限制合并带宽占比不超过 30%），彻底杜绝 ES 中常见的“后台 Merge 导致线上查询超时”顽疾。

---

## 5. 高性能查询与向量化执行引擎 (`rs-query`)

### 5.1 查询执行流水线

```mermaid
flowchart LR
    DSL["ES Query DSL JSON"] --> AST["类型安全 AST"]
    AST --> Rewrite["逻辑优化与改写 (常量折叠/Bool扁平化/Filter下推)"]
    Rewrite --> Prune["三级剪枝引擎 (分片路由剪枝 -> 段ZoneMap/Bloom剪枝)"]
    Prune --> SplitExec{"执行路径选择"}
    SplitExec -->|"全文检索 Top-K"| BMW["Block-Max WAND + SIMD 倒排解码"]
    SplitExec -->|"结构化过滤"| Bitmap["Roaring Bitmap SIMD 交并差"]
    SplitExec -->|"聚合分析 Aggs"| VecAgg["列存 4096-Row 向量化批处理引擎"]
    BMW --> Fetch["延迟物化 (Late Materialization: 仅对最终 Top-K 解压 _source)"]
    Bitmap --> VecAgg
    Bitmap --> Fetch
    VecAgg --> Merge["分布式两阶段归并 (Coordinator Merge)"]
    Fetch --> Merge
```

### 5.2 三大核心执行引擎优化

#### 1. Block-Max WAND (BMW) 与 SIMD 倒排求交
- **打分检索（`must` / `should` + BM25）**：采用动态阈值堆维护当前 Top-K 最低分 $\theta$。遍历倒排块时，若相关词项当前块的 BM25 上界之和 $\sum \text{max\_score}_i \le \theta$，直接利用 SkipList 跳过整个 128 文档块，**完全不解压该块倒排数据**。在长尾多词查询下可跳过 80%~95% 文档。
- **过滤检索（`filter` / `term` / `range`）**：不计算 BM25 分数，直接基于 Roaring Bitmap 容器（Array / Bitmap / Run）执行 SIMD `AND`/`OR`/`ANDNOT` 位运算，并配合缓存高频 Filter 命中的段级 Bitset（基于不可变段 ID 缓存，天然无失效一致性问题）。
- **跨平台 SIMD Dispatch**：统一封装 `rs-common::simd`，在启动时通过 `is_x86_feature_detected!` / `is_aarch64_feature_detected!` 自动派发至 `AVX-512` → `AVX2` → `ARM NEON` → 标量回退实现，同一份二进制在 Intel/AMD 服务器与 Apple Silicon/ARM64 云主机上均跑满硬件矢量单元。

#### 2. 向量化列存聚合引擎（对标 ClickHouse/DataFusion 思路）
传统 ES 聚合是“文档驱动”：每命中 1 条文档，递归调用多层 `Collector.collect(docId)` 虚函数，导致严重分支预测失败和 Cache Miss。

RustSearch 改为 **“批驱动（Vectorized Batch）”**：
1. 过滤阶段产出紧凑的命中文档选择向量 `SelectionVector`（每批最多 4096 个有序 `doc_id`）。
2. 聚合算子按列批量从 `columnar.bin` 读取这 4096 个文档的连续值数组。
3. 指标计算（`sum`/`min`/`max`/`avg`）展开为无分支 SIMD 规约循环。
4. 分组聚合（`terms` / `date_histogram`）：
   - 对低基数字典列或小跨度时间桶，直接使用**扁平数组直接寻址（Direct Array Lookup）**替代哈希表，消除哈希计算与冲突探测。
   - 对高基数列使用瑞士表（`hashbrown` + `ahash`）结合 SIMD 探针。
   - 对嵌套子聚合，以 `group_id[4096]` 向量向下传递，整批更新子聚合状态。
5. **纯聚合零行存 IO**：当请求 `size: 0` 时完全不触碰 `store.bin`（`_source`）。

#### 3. 确定性内存熔断（Circuit Breaker）
- 引入分级内存追踪器（Global Breaker / Request Breaker / Fielddata Breaker），所有大查询缓冲区、排序堆、聚合哈希表均向请求级配额申请内存。
- 一旦单个恶意大聚合（如 10 层嵌套高基数 `terms`）触达配额阈值，立即优雅中断该请求并返回标准 ES `circuit_breaking_exception`（HTTP 429），确保节点永不 OOM 崩溃。

---

## 6. TB 级分布式架构与冷热存算分离 (`rs-cluster`)

要让 TB 乃至数十 TB 数据依然保持毫秒~亚秒级响应且易于运维，必须同时解决**水平扩展**与**冷热存储成本**两大问题。

### 6.1 集群协调与防脑裂设计（OpenRaft）
- **角色模型**：节点支持 `master`（元共识）、`data_hot`（本地 NVMe 热分片）、`data_cold`（冷分片/对象存储计算节点）、`coordinator`（无状态查询汇总）。默认单机部署时四合一。
- **元数据强一致**：采用成熟 Rust Raft 实现 **`openraft`** 管理集群状态（索引定义、Mapping、分片路由表、别名、ILM 策略）。相比 ES 历史复杂的 Zen Discovery，Raft 彻底根除脑裂，且状态变更按日志增量复制，支持上万索引/十万分片无卡顿。
- **兼容 ES 分片路由**：默认使用与 ES 完全一致的 **Murmur3 `_routing` 哈希算法**，保证相同 `_id` 的数据路由行为与 ES 生态工具预期一致。

### 6.2 数据复制与高可用（Primary-Replica）
- 沿用工业验证的 **Primary-Backup Sequence Number 复制模型**（与 ES 7/8 原理对齐）：
  - 写请求到达 Primary 分片，分配严格单调递增的 `_seq_no` 和 `_primary_term`。
  - Primary 写本地 WAL 的同时，通过基于 HTTP/2 的 **gRPC (`tonic`) + 零拷贝二进制编码**并行同步给所有 In-Sync Replica 分片。
  - 支持 ES 标准 `wait_for_active_shards` 与 `refresh=true | wait_for | false` 语义。
  - 节点宕机或网络闪断恢复后，基于 `local_checkpoint` 与 `global_checkpoint` 仅增量回放缺失的 WAL 操作，避免全量分片重传。

### 6.3 分布式查询与两阶段聚合
- **Scatter-Gather 路由**：Coordinator 节点根据请求索引和查询条件，先结合集群级**时间分区元数据**剪枝无关索引，再向剩余活跃分片并行发起 gRPC 子查询（优先本地副本或负载最低副本，Adaptive Replica Selection）。
- **Query-Then-Fetch**：第一阶段各分片仅返回 Top-K 的 `(shard_id, doc_id, sort_values)` 与局部聚合中间态（如 `HyperLogLog` 寄存器、`TDigest` 质心、局部 Top 桶）；Coordinator 合并后，第二阶段仅对最终命中的极少数文档拉取 `_source` 与 Highlight。

### 6.4 TB 级杀手锏：热温冷分层 + 对象存储（S3/OSS/MinIO）
在 TB 级日志/监控/业务归档场景，全量堆昂贵 NVMe SSD 并保持 2 副本的成本极高，且冷数据查询极少但必须可查：

1. **热层（Hot Tier）**：实时写入与近 N 天热数据驻留本地 NVMe，享受最高写入与亚毫秒读取速度。
2. **冷层自动归档（Cold Tier / S3-Backed Segments）**：根据 ILM 策略（如写入满 7 天或索引 Rollover 只读后），将不可变 `.rseg` 段整段上传至 S3/MinIO/OSS，本地仅保留极小的 `zonemap.bin` 元数据摘要（几 KB）。
3. **无状态冷查 + 本地 NVMe 块缓存**：查询触及冷段时，先读本地 Zone Map 剪枝；仅当确实命中时，通过 **HTTP Range Read** 按需并发拉取所需的倒排/列存块，并缓存到本地 NVMe 的 **S3-FIFO / LRU 块缓存池**中。
4. **实际收益**：冷数据无需双副本本地磁盘，**TB 级存储成本直降 70%+**，且冷节点重启秒级恢复（无需漫长的分片磁盘搬迁）。

---

## 7. 内置 Web 管理控制台设计 (`rs-console`)

彻底摆脱 ES 必须单独部署、配置、对齐版本的 Kibana 痛点。RustSearch 将控制台直接内嵌于二进制中，启动服务后浏览器访问 `http://<host>:9200/_ui` 即可使用。

### 7.1 架构与轻量打包方案
- **技术栈**：React 19 + TypeScript + Vite + Tailwind CSS + **CodeMirror 6**（比 Monaco 轻 80%，完美支持自定义 ES Console 语法高亮与补全）+ **uPlot / ECharts**（百万点级流畅时序直方图）。
- **单二进制嵌入**：CI/构建阶段执行 `npm run build` 生成静态产物，通过 `rust-embed` 在编译 Rust 时内嵌并预做 Brotli/Gzip 压缩，整体二进制增量严格控制在 **< 3MB**；无节点运行额外 Node.js 进程，零内存常驻开销。
- **专属后端 API (`/_ui/api/*`)**：直接调用引擎内部状态与 `rs-telemetry` 内存环形时序库，响应延迟 < 5ms，不额外占用业务索引存储。

### 7.2 六大核心功能模块

1. **集群监控大盘（Cluster Overview）**
   - 一屏总览：集群健康状态（Green/Yellow/Red）、节点拓扑、总文档数、总索引/存储体积、热冷层占比。
   - 内置实时性能曲线（过去 15 分钟 ~ 7 天，无需外挂 Prometheus）：写入速率 (docs/s)、查询 QPS、P50/P95/P99 延迟、CPU/内存/熔断器水位、Segment 数量与 Merge 活跃度。
2. **数据探索（Discover — 替代 Kibana Discover）**
   - 顶部时间范围快捷选择器 + 可交互点击缩放的时间分布直方图。
   - 支持 Lucene Query String、字段点击一键加减过滤标签（`+` Include / `-` Exclude）以及直接切换原始 DSL 查看。
   - 左侧字段列表实时展示当前窗口字段分布 Top 5 占比；右侧支持表格列自定义、JSON 高亮展开、一键导出 CSV/NDJSON。
3. **交互式开发控制台（Dev Tools — 增强版 Kibana Console）**
   - 左侧多命令编辑区（支持 `GET /logs/_search\n{ ... }`），自动拉取集群真实索引名、Mapping 字段路径与 ES Query DSL 关键词智能补全。
   - 右侧提供 **JSON 结果视图** + **Execution Profiler 可视化视图**：直观展示本次查询的耗时火焰图/树形分解、Zone Map 跳过段数、BMW 跳过块比例，让性能调优一目了然。
4. **索引、Mapping 与分片管理（Index & Shard Management）**
   - 可视化新建索引、图形化/JSON 对比编辑 Mapping & Settings、别名原子切换、索引模板管理。
   - **分片分布矩阵热力图**：按节点 × 分片矩阵展示 Primary/Replica 分布、单分片文档数与体积倾斜情况，支持一键触发 Refresh / Flush / Force Merge / Close / Delete。
5. **慢查询与热点诊断（Slow Query & Diagnostics）**
   - 自动记录超过阈值的慢查询/慢写入，按指纹聚合统计频率与 P99 耗时，一键导入 Dev Tools 复现与 Profile 分析。
6. **运维管理（Lifecycle, Snapshots & Security）**
   - 可视化配置 ILM 热温冷自动流转与清理策略；S3/本地快照仓库配置与一键恢复；用户、角色与 API Key 管理（Phase 3~4 随后端能力上线）。

---

## 8. 安全、可观测性与平滑迁移

- **安全机制（Phase 4 完整落地，前期提供轻量开关）**：原生支持 TLS/HTTPS（基于 `rustls`，零 OpenSSL 依赖）、HTTP Basic Auth、ES 兼容 API Key (`Authorization: ApiKey <base64>`)、基于索引与动作粒度的 RBAC 权限控制。
- **可观测性**：
  - 原生暴露标准 Prometheus 指标接口 `GET /_metrics`。
  - 全链路采用 `tracing` 结构化日志，支持通过 `X-Opaque-Id` / OpenTelemetry TraceID 贯穿网关 → 协调节点 → 存储分片。
- **从现有 ES 平滑迁移 (`rsctl migrate`)**：
  - 提供内置 CLI 迁移工具，支持通过 `PIT` / `search_after` 并行高并发从现有 ES 7.x/8.x 集群拉取 Mapping 与全量数据直写 RustSearch，并自动做文档数与抽样内容一致性校验。

---

## 9. 性能基准测试与兼容验收体系

拒绝“嘴上 10 倍”，建立可复现、自动化的双门禁体系：

### 9.1 兼容性黑盒门禁 (`tests/es_compat`)
- 引入 **Python (`elasticsearch-py` 8.x)**、**Go (`go-elasticsearch` 8.x)**、**Node.js (`@elastic/elasticsearch` 8.x)** 与 **Rust (`elasticsearch-rs`)** 官方客户端。
- 每次 PR / 发布前自动启动 RustSearch 实跑端到端契约用例：握手认证 → 索引/Mapping/Alias → Bulk 写入/更新/乐观锁 → 全量 Tier 1 Query DSL → 嵌套 Aggregations → Highlight/Sort/PIT/Scroll → 错误码一致性校验。

### 9.2 同硬件对标 ES 8.x 基准测试 (`benches/`)
- **标准公开数据集**：
  1. `http_logs`（约 2.5 亿条 Web 日志，测高吞吐写入、时间过滤、date_histogram/terms 聚合）。
  2. `nyc_taxis`（约 1.65 亿条数值/地理宽表，测范围查询与多维数值统计聚合）。
  3. `wiki / pmc`（长文本语料，测 BM25 全文检索、Phrase 查询、Highlight 与中文检索）。
  4. **TB 级压测集**：合成 1TB 原始 JSON（约 15~20 亿文档，跨 30 天时间分布，含文本、高/低基数 keyword、多数值指标）分别导入同等资源（如 3 节点 16C 64G NVMe，ES 分配 31G JVM Heap）的 ES 8.x 与 RustSearch 集群。
- **验收关键指标**：
  - Bulk 写入持续吞吐（docs/s & MB/s）≥ ES 8.x 的 **5x ~ 10x**。
  - TB 级时间过滤 + 多维聚合 P95/P99 延迟 ≤ ES 8.x 的 **1/10**（速度 ≥ 10x）。
  - 全文 BM25 Top-10 查询 QPS ≥ ES 8.x 的 **3x ~ 8x**，P99 延迟 ≤ **1/5**。
  - 同等数据量下常驻内存占用 ≤ ES 8.x 的 **1/3**，磁盘占用 ≤ **1/2**。
- **稳定性与数据安全校验**：自动化异常 `kill -9` 崩溃测试，验证 WAL 回放后已 Ack 数据 **0 丢失**、索引文件无损坏。

---

## 10. 分阶段实施路线图（Roadmap）

为确保每个里程碑都能跑通、可演示、可量化验证，分为 4 个清晰阶段推进：

### Phase 1：单机 MVP 与端到端协议闭环
- **目标**：搭好 Workspace 骨架，跑通“官方 ES 客户端零修改直连读写 + 基础内置控制台”。
- **交付清单**：
  1. `rs-common` / `rs-schema`：基础配置、动态 Mapping 引擎、Standard + 内置中文分词器。
  2. `rs-storage`：分片 WAL（Group Commit）+ Arena MemTable + 初版 `.rseg`（倒排 + 列存 + Zstd 行存 + 墓碑位图 + ZoneMap）+ Crash 恢复 + 基础后台 Merge。
  3. `rs-query`：基础 Query DSL（`match_all`、`term`/`terms`、`match`/`match_phrase`、`range`、`bool`、`prefix`、`exists`、`ids`）、基础排序与分页、基础聚合（`terms`、`date_histogram`、`avg`/`sum`/`min`/`max`/`stats`）。
  4. `rs-protocol` + `rs-server`：ES 8.x 握手头、Index/Mapping CRUD、单文档 CRUD、`_bulk`、`_search`、`_count`、`_cat/indices`、`_cluster/health`。
  5. `rs-console` + `console-ui`：单二进制内嵌 v0.1 控制台（集群概览、Dev Tools 命令执行器、基础 Discover 表格检索与索引列表）。
  6. **验收标准**：`elasticsearch-py` 与 `curl` 零改造跑通全部 MVP 用例；`kill -9` 压测不丢数；浏览器打开 `/_ui` 可直接读写与搜索。

### Phase 2：10x 性能核心引擎与完整 Tier 1 兼容
- **目标**：攻克核心性能引擎，在单机百 GB 数据集上实测显著超越 ES 8.x，并补齐 95% 生产查询与聚合语法。
- **交付清单**：
  1. `rs-storage` + `rs-query` 性能核武落地：
     - 128-doc SIMD Bitpacking（AVX2 / ARM NEON）倒排编解码 + **Block-Max WAND** Top-K 加速。
     - **Roaring Bitmap** Filter 引擎与段级 Filter 缓存。
     - **4096-Row 向量化列存聚合引擎** + 字典直接寻址优化 + 延迟物化。
     - 块级 Zone Map + 字段 Bloom Filter 剪枝。
  2. 补齐完整 Tier 1 ES 语法：`multi_match`、`query_string`、`wildcard`/`regexp`、`nested`、`highlight`、`search_after`、`_pit`、`scroll`、`_msearch`、`_mget`、`_delete_by_query`、`_update_by_query`、Alias、Index Template、完整指标/桶/管道聚合（含 `cardinality` HLL++、`percentiles` TDigest）。
  3. 控制台升级 v1.0：完整 Discover（交互式直方图、字段统计、导出）、Dev Tools 智能补全 + Execution Profiler 耗时可视化、分片矩阵视图、慢查询面板。
  4. **验收标准**：官方 Python/Go/JS 客户端契约测试通过率 100%；输出首份同机对标 ES 8.x 基准测试报告（百 GB 级）。

### Phase 3：TB 级分布式集群与冷热存算分离
- **目标**：实现生产级多节点水平扩展与 TB 级冷热分层查询 10x ES 验收。
- **交付清单**：
  1. `rs-cluster`：`openraft` 元数据共识集群管理、Murmur3 分片路由、Primary-Replica gRPC 复制与增量恢复、自动分片均衡与故障迁移。
  2. 分布式 Scatter-Gather 查询与两阶段聚合归并。
  3. **S3/MinIO 对象存储冷层** + 本地 NVMe 块级缓存 + ILM 自动 Rollover 与热温冷策略。
  4. 控制台增加多节点拓扑监控、热冷层分布可视化、ILM 与快照管理界面。
  5. **验收标准**：完成多节点 **1TB 数据量**对标 ES 8.x 基准压测报告；完成节点随机宕机故障演练零丢数。

### Phase 4：企业级安全、混合搜索与生态迁移
- **目标**：补齐企业上线所需的最后一公里能力。
- **交付清单**：
  1. TLS (`rustls`)、Basic Auth / API Key / RBAC 细粒度权限与控制台登录管理。
  2. `rs-vector`：HNSW + SQ8/BQ 量化向量索引，兼容 ES `knn` 检索与 BM25 + 向量 RRF 混合搜索。
  3. Ingest Pipeline（高频处理器）与轻量安全脚本引擎（覆盖常见 Painless 表达式子集）。
  4. `rsctl migrate`：支持从存量 ES 7.x/8.x 集群在线高速迁移数据与自动校验。

---

## 11. 启动开发前待确认事项

在您确认本设计文档并启动 Phase 1 编码前，请核对以下 5 项关键决策（若无异议，我将直接按推荐默认值启动）：

1. **项目与二进制命名**：暂定项目名 `RustSearch`，服务端二进制 `rustsearch`，CLI 工具 `rsctl`，是否采纳或您有指定名称？
2. **协议兼容主基线**：推荐锁定 **ES 8.x 协议为主（向后兼容 7.x 无 type 常用端点）**，内置中文分词直接映射 `ik_smart`/`ik_max_word`。是否符合您现有客户端/业务生态（或有强依赖 ES 6.x/7.x 带 `_type` 的老客户端）？
3. **默认端口与控制台挂载**：推荐默认监听 `9200`（HTTP ES 协议 + `/_ui` 内置控制台同端口零配置访问，也支持配置独立控制台端口），集群内部 gRPC/Raft 通信默认 `9300`。是否符合您的部署习惯？
4. **底层存储路线**：确认采用**主推方案（自研面向 ES 语义的混合倒排+列存引擎 `rs-storage`，复用 `fst`/`roaring`/`simd-json`/`zstd`/`openraft` 等底层基础库，而非直接套壳 Tantivy）**？
5. **首要验收场景偏好**：您的业务最核心的 TB 级压测场景偏向哪一类？（例如：**A. 日志/监控时序与聚合分析**、**B. 电商/内容全文检索与多维筛选**、**C. 两者并重**）——这将直接决定 Phase 1~2 性能调优的优先发力顺序。
