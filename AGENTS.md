# RustSearch 项目开发与测试规范

## 1. 核心目标

RustSearch 的最终目标是 **100% 协议兼容并替代 Elasticsearch 8.x**（同时兼容 ES 7.x 遗留类型路径）。所有开发、重构与测试工作必须以该最终目标为唯一准绳。

## 2. 单元测试覆盖率硬门禁（>= 85%）

- **硬性红线**：全仓及所有新增/修改功能模块的生产代码单元测试行覆盖率不得低于 **85%**。
- **防刷分原则**：新增单元测试统一写在独立测试文件（`*_tests.rs` 或 crate 下的 `tests/*.rs`），门禁统计时通过 `--ignore-filename-regex` 排除测试文件，确保 **85%** 为纯生产代码的真实覆盖率。
- **标准门禁命令**：
  ```bash
  cargo llvm-cov --workspace --ignore-filename-regex '(^|/)(tests/|.*_tests\.rs$)' --fail-under-lines 85 --summary-only
  ```
- **提交前必检**：每次新增功能、修复缺陷或修改代码前，必须运行 `cargo test --workspace` 与上述覆盖率命令确认达标。

## 3. 严禁为过测试迁就核心逻辑

- 当测试失败时，必须对照 **Elasticsearch 8.x 官方协议规范** 判定根因：
  - 若测试用例不符合 ES 8.x 协议或存在断言错误，修正测试用例；
  - 若 RustSearch 服务端/内核实现偏离 ES 8.x 协议或存在真实缺陷，修正核心实现；
  - 严禁通过弱化断言、引入假数据/Mock 兜底、静默吞错或妥协核心逻辑来“凑通过”。

## 4. 接口协议全兼容验证规范

- 所有公开 ES REST 协议端点、请求/响应头（`X-Elastic-Product: Elasticsearch`、`compatible-with=8`）、查询 DSL、聚合、写入、运维、安全与冷热分层能力，均须在 `tests/es_compat/` 中维护端到端黑盒协议回归用例。
- 必须使用主流语言的真实客户端定期执行端到端兼容性测试：
  - **Python**（`elasticsearch` 8.x 官方客户端）
  - **Node.js**（`@elastic/elasticsearch` 8.x 官方客户端）
  - **Go**（`github.com/elastic/go-elasticsearch/v8` 官方客户端）
  - **Java**（`co.elastic.clients:elasticsearch-java` 8.x 官方客户端）
  - **Rust**（`elasticsearch` 8.x 官方客户端）
  - **C / C++**（`libcurl` 原生 HTTP/JSON 客户端）
  - **PHP**（`elasticsearch/elasticsearch` 8.x 官方客户端）
- 详见 [docs/TESTING_SPEC.md](docs/TESTING_SPEC.md)。
