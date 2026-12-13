# RustSearch 测试治理与验证规范

## 1. 单元测试规范（覆盖率 >= 85%）

### 1.1 硬性要求
- **覆盖率下限**：全仓生产代码单元测试行覆盖率必须 **>= 85%**，且核心业务 crate（`rs-common`、`rs-schema`、`rs-vector`、`rs-storage`、`rs-query`、`rs-telemetry`、`rs-security`、`rs-cluster`、`rs-protocol`、`rs-console`、`rs-server`、`rs-cli`）均须持续维护在高质量测试覆盖水平。
- **测试文件组织**：
  - 白盒单元测试放在同级独立文件 `<module>_tests.rs`（通过父模块内 `#[cfg(test)] mod <module>_tests;` 引入），既可直接验证内部私有逻辑，又可被覆盖率过滤规则排除，避免测试代码本身拉高覆盖率分母。
  - 跨模块集成测试放在各 crate 的 `tests/*.rs`。
- **增量要求**：任何新增功能、协议端点、查询算子或 Bug 修复，必须同步补充正常路径、边界条件与错误路径单元测试。

### 1.2 覆盖率门禁命令
```bash
# 生产代码真实行覆盖率硬门禁（排除独立测试文件，低于 85% 直接失败）
cargo llvm-cov --workspace --ignore-filename-regex '(^|/)(tests/|.*_tests\.rs$)' --fail-under-lines 85 --summary-only

# 查看单个 crate 的未覆盖行详情
cargo llvm-cov -p rs-query --ignore-filename-regex '(^|/)(tests/|.*_tests\.rs$)' --text
```

### 1.3 质量底线
- 严禁为满足覆盖率而编写无断言的“空跑测试”。每个用例必须断言明确的返回值、状态变更或错误码。
- 严禁为让测试通过而妥协核心逻辑、降低 ES 8.x 协议严格性、吞掉错误或放宽断言。

---

## 2. 接口协议全兼容测试规范（多语言真实客户端）

### 2.1 目标与原则
验证 RustSearch 在替换真实 Elasticsearch 8.x 节点时，对所有主流语言官方 SDK 与原生客户端做到 **零改代码直连、协议 100% 兼容**。

### 2.2 覆盖范围
1. **全路由协议契约矩阵（`tests/es_compat/test_es8_compat.py`）**：覆盖 `rs-protocol` 注册的全部 Tier 0 / Tier 1 / Tier 2 端点，包括握手与媒体类型协商、全局 `?filter_path=`、集群管理与 `_cat/*`、索引/映射/别名/模板/Data Stream、单文档 CRUD 与 ES 7.x 类型兼容、Bulk/MGet/MSearch/Count、全量 Query DSL 与高级检索、全量 Metric/Bucket/Pipeline 聚合、Painless 脚本与 Stored Scripts、Ingest Pipeline、PIT/Scroll/Async Search/Tasks、Reindex/DeleteByQuery/UpdateByQuery、ILM/Rollover/Snapshot/Restore、RBAC/API Key/DLS/FLS/Audit 以及透明冷层检索。
2. **7 种主流语言真实客户端套件（`tests/es_compat/clients/`）**：
   - `python/`：官方 `elasticsearch` 8.x SDK
   - `nodejs/`：官方 `@elastic/elasticsearch` 8.x SDK
   - `golang/`：官方 `github.com/elastic/go-elasticsearch/v8` SDK
   - `java/`：官方 `co.elastic.clients:elasticsearch-java` 8.x SDK
   - `rust/`：官方 `elasticsearch` 8.x crate
   - `cpp/`：原生 C（`c_client.c`）与 C++（`cpp_client.cpp`）基于 `libcurl` 的协议客户端
   - `php/`：官方 `elasticsearch/elasticsearch` 8.x SDK

### 2.3 一键执行命令
```bash
# 运行完整多语言真实客户端 + 全协议兼容测试套件（自动拉起隔离的 rustsearch 实例）
bash tests/es_compat/run_all.sh
```
