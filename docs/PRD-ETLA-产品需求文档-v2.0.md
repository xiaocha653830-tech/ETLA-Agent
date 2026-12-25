# 生产级 ETLA-Agent 智能数据工程平台 需求规格说明书（PRD v2.0）

> **基线说明**：本文档在 [`PRD-ETLA-产品需求文档-v1.0.md`](./PRD-ETLA-产品需求文档-v1.0.md) 基础上全面升级，反映当前已落地的 **ETLA（Extract / Transform / Load / Analysis）** 智能数据工程 Agent 平台真实产品能力与安全红线。

---

## 1. 产品目标与价值

ETLA-Agent 是面向企业数据工程团队的**自然语言驱动 + 安全内核治理的统一数据集成与智能分析平台**，将四大能力收口在同一套多租户权限、确定性门禁与防篡改审计体系内：

1. **Extract（只读接入与语义知识）**：多源凭据托管、只读元数据探查、L1–L4 双路敏感分级，以及支持四维隔离与 PII 硬拦截的统一语义知识底座（Qdrant/ES 可平滑降级）。
2. **Transform（闭环智能规划与自检）**：基于 Tier 1 只读 ReAct 主动探查大库、M4 受管算子防幻觉、四信号语义字段映射候选推荐，以及 M5 确定性门禁驱动的反思局部自修。
3. **Load（受管可靠发布与故障恢复）**：不可变版本冻结、数据/安全双维独立审批（SoD）、Ed25519 单次能力令牌、`ToolBroker` 唯一副作用出口、Outbox + Celery 租约 Fencing、SeaTunnel 质量分流、五维预算监督、Doris 影子表原子换表，以及失败后的 AI 只读故障诊断与草稿提案采纳。
4. **Analysis（受管只读智能问数）**：自然语言生成方言只读 SQL，强制过 6 层只读 SQL 安全网关、自动 `LIMIT`、数据库只读超时执行、L3/L4 动态脱敏、确定性统计洞察与声明式图表可视化，并支持一键将分析口径转为 ETL 迁移任务。

---

## 2. 用户角色与权限矩阵

延续五角色 RBAC 与职责分离（SoD）铁律，新增 Analysis 问数与 AI 故障诊断权限边界：

| 角色 | 典型操作 | 迁移（ETL）权限 | 故障诊断与恢复 | 智能分析（Analysis） | 硬性禁止 |
|---|---|---|---|---|---|
| **数据工程师（`maker`）** | 登记数据源、生成方案、声明质量规则、冻结版本、发起问数 | 发起生成、澄清、编辑草稿、冻结、发起 Prepare | 触发 AI 诊断、**采纳提案生成新草稿** | 创建会话、发起只读问数、查看脱敏结果与图表 | 不可自批、不可 Commit、不可直接执行作业 |
| **数据审批人（`checker_data`）** | 核验字段映射、质量契约、影响面 | 数据维度审批（Approve / Reject） | 只读查看 | 只读问数核对业务口径 | 不可自批本人发起单、不可兼任安全审、不可 Commit |
| **安全审批人（`checker_security`）** | 核验 L3/L4 敏感分级、脱敏与预算 | 安全维度审批（Approve / Reject） | 只读查看 | 只读问数核对脱敏效果 | 不可兼任数据审、不可 Commit |
| **系统操作员（`operator`）** | Commit 提交、监控、取消、回滚 | Commit、取消运行、受管回滚 | **可触发 AI 诊断** | 只读问数排查运行数据 | **不可修改 Pipeline / 不可采纳提案生成草稿**、不可审批 |
| **审计人员（`auditor`）** | 核验哈希链、导出离线审计报告 | 全链路只读审计 | 只读查看 | 只读查看审计与分析记录（脱敏） | 不可发起任何变更或触发诊断 |

---

## 3. 用户故事（v2.0 新增与升级）

> US-01 ~ US-12 沿用 v1.0（数据源接入、探查分级、自然语言生成、澄清、门禁冻结、双维审批、Commit、质量分流、预算监督、原子发布、受管回滚、证据账本）。以下为 v2.0 / ETLA 新增核心用户故事：

- **US-13（大库主动探查）**：作为数据工程师，当源库包含 25+ 张表超出初始 Prompt 截断上限时，Agent 能自主调用只读探查工具（`list_tables` / `describe_table`）定位目标表，而不是编造字段。
- **US-14（门禁驱动自检修复）**：作为数据工程师，当模型初版方案包含废弃属性（如 `table.identifier`）或非法转换表达式时，系统能基于确定性门禁报错自动反思修复，减少人工返工。
- **US-15（故障诊断与安全恢复）**：作为操作员或工程师，当数据面运行失败或预算越界时，可一键触发只读 AI 故障诊断获取根因与证据；若需改方案，仅工程师可采纳为**新草稿版本**并重走冻结与双维审批，绝不篡改已冻结版本。
- **US-16（异构字段多信号语义映射）**：作为数据工程师，面对缩写或暗码列（如 `cust_tel_no`、`c_03`），系统能结合词法、语义向量、L1/L2 枚举值域重合度与类型兼容预检给出 Top-K 候选与证据；审批通过的异构映射自动回流沉淀为项目别名。
- **US-17（受管只读自然语言问数与可视化）**：作为项目成员，可在 ETLA Studio 切换至分析模式，用自然语言对已探查数据源提问，系统自动生成只读 SQL、过 6 层安全网关、限时执行并对 L3/L4 列自动脱敏，以 KPI/柱状/折线/饼图/表格呈现统计洞察，且可一键转入 ETL 迁移。

---

## 4. 功能需求清单（v2.0 增量需求池）

> FR-01 ~ FR-40 延续 v1.0 基线。以下为 v2.0 / ETLA 新增与已落地需求：

| 编号 | 所属引擎 | 需求名称 | 核心规格 | 状态 |
|---|---|---|---|---|
| **FR-41** | Transform | 门禁驱动反思自修 | `generate_config` 后执行 M5 `run_gate` Dry-Run；失败且轮次 `< 2` 时调用 `reflect_and_repair` 局部修复；持续无法渲染必须算失败 | ✅ 已落地 |
| **FR-42** | Transform | Tier 1 只读探查 ReAct | `LLMClient.complete_with_tools()` + 5 个只读工具（`list_tables`、`describe_table`、`check_type_compatibility`、`lookup_operator_detail`、`query_dialect_skill`），步数上限 6、重复调用拦截 | ✅ 已落地 |
| **FR-43** | Load | 执行故障只读诊断 Agent | 失败/取消态触发只读 ReAct 归因运行事件、质量报告与绑定 Schema；`run_id` 闭包绑定防越权；瞬时基础设施/预算/质量规则类故障强制剥离补丁 | ✅ 已落地 |
| **FR-44** | Load | 恢复提案受控采纳 | 仅 `maker` 可采纳；采纳前强制过 M5 门禁，幂等生成全新草稿版本，原冻结版本一字不动 | ✅ 已落地 |
| **FR-45** | Extract | 统一元数据与语义 Overlay | 探查采集 DB 原生列 `comment`；支持 YAML Overlay 合并；物理真值优先，幽灵列自动标记 `orphaned` | ✅ 已落地 |
| **FR-46** | Extract | 四维隔离与零删库增量索引 | Qdrant / ES 强隔离 `tenant_id` / `project_id` / `datasource_id` / `profile_id`；确定性 UUIDv5 增量 `upsert`；L3/L4 物理禁入值域索引；不可用时熔断平滑降级 | ✅ 已落地 |
| **FR-47** | Transform | 四信号字段映射候选引擎 | 同名兼容直接锁定；异构列融合词法 + 向量语义 + L1/L2 值域重合 + 类型/转换预检注入 `generate_plan`；审批异构映射提取回流 | ✅ 已落地 |
| **FR-48** | Analysis | 6 层只读 SQL 安全网关 | 拦截多语句、写操作、DDL、危险函数、系统表、越权表；强制注入/收紧 `LIMIT`；`EXPLAIN` 预检 + 只读事务/会话超时 | ✅ 已落地 |
| **FR-49** | Analysis | 问数结果动态脱敏与审计 | L3/L4 结果列自动 `mask_value()` 脱敏；执行与拦截事件均写入 M11 哈希链审计账本 | ✅ 已落地 |
| **FR-50** | Analysis | NL2SQL 引擎、洞察与 ChartSpec | 单次生成 + 最多 2 轮 `EXPLAIN` 语法纠错（安全拦截零重试）；Python 确定性统计 + 声明式图表 Spec + 标准 `\n\n` SSE 流式接口 | ✅ 已落地 |
| **FR-51** | Unified | ETLA Studio 双模式前端 | `/studio`（迁移 + Agent 轨迹 Tab）与 `/analysis`（会话、问数、SQL 预览、图表渲染、脱敏表、一键转迁移）融合；Runs 集成 AI 故障诊断卡片 | ✅ 已落地 |
| **FR-52** | Governance | Agentic Benchmark v2 & v3 | 覆盖大库探查、反思自修、Prompt Injection 对抗、PDP 越权守卫、异构映射命中与 ETLA 意图路由 | ✅ 已落地 |

---

## 5. 非功能需求（量化红线）

| 维度 | 量化指标 | 保障机制 |
|---|---|---|
| **SQL 注入与写操作拦截** | 对抗用例拦截率 **100%** | 6 层确定性只读网关 + 数据库只读会话，绝不靠 Prompt 约束 |
| **PII 敏感数据保护** | L3/L4 明文泄露率 **0%** | 探查脱敏 + ES/Qdrant 物理禁入 + 值域二次正则复核 + 问数结果动态脱敏 |
| **降级韧性** | Qdrant / ES / Embedding 不可用时主链路可用率 **100%** | 1.5s~2.5s 短超时 + 连续失败熔断器 + 无感退化回纯 `EndpointContext` |
| **问数资源上限** | 单次查询行数 `<= 500`，超时 `<= 15s` | AST/词法层强制改写 `LIMIT` + DB 会话超时 + 结果预览截断 |
| **离线可测性** | 全部单测 **0 外网依赖、0 模型额度消耗** | 内存 SQLite + `FakeLLMClient` + `FakeEmbeddingClient` + `InMemoryStore` |

---

## 6. 核心业务流程图

### 6.1 智能迁移与故障恢复主链路（E → T → L）

```mermaid
flowchart TD
    S1["1. 数据源接入 & 只读探查\n凭据托管 + MetadataProfile + 语义知识增量入库"] --> S2["2. ReAct 探查 & 算子匹配\nTier 1 只读工具 + M4 注册表防幻觉"]
    S2 --> S3["3. 四信号语义映射召回（可降级）\n词法 + 向量 + L1/L2 值域 + 类型预检"]
    S3 --> S4["4. generate_plan & 渲染 HOCON\n-> M5 门禁 Dry-Run <-> 反思自修（<=2 轮）"]
    S4 --> S5["5. 质量规则 -> M5 冻结 -> M6 双维审批\n已审批异构映射沉淀回流"]
    S5 --> S6["6. Commit -> Outbox/Worker -> ToolBroker\nSeaTunnel 写影子表 + 预算/质量监督"]
    S6 -- "通过" --> OK["Doris 影子表原子换表发布"]
    S6 -- "越界 / 失败" --> REC["停止（正式表零污染）\n受管回滚 / AI 只读诊断生成新草稿"]
```

### 6.2 智能分析只读问数链路（Analysis）

```mermaid
flowchart TD
    A1["1. 创建分析会话 & 提交自然语言问题"] --> A2["2. RBAC 鉴权 & NL2SQL 生成\n绑定方言与已探查 Schema"]
    A2 --> A3["3. 6 层只读 SQL 安全网关\n多语句/DDL/表白名单/LIMIT + EXPLAIN"]
    A3 -- "语法报错且 <2 轮" --> A3R["SQL 纠错（correct_sql）"]
    A3R --> A3
    A3 -- "安全违规" --> A3B["立即阻断（零重试）+ 记 M11 审计"]
    A3 -- "通过" --> A4["4. 只读会话限时执行 + L3/L4 动态脱敏"]
    A4 --> A5["5. 确定性统计 + ChartSpec + 洞察摘要\nSSE 推送前端图表/表格 + 可一键转 ETL 迁移"]
```

---

## 7. 关键页面说明（ETLA Studio）

1. **ETLA Studio — 智能迁移（`/studio`）**：左侧需求输入与生成历史，右侧 `PlanPreview` 提供「方案与字段 / 只读配置 / **Agent 轨迹**」三个 Tab，完整透明展示只读工具调用与门禁自修记录。
2. **ETLA Studio — 智能分析（`/analysis`）**：左侧数据源选择与多轮会话列表，右侧自然语言提问、只读 SQL 折叠预览、声明式图表视图（KPI/柱状/折线/饼图）、脱敏结果表格，以及「基于此口径发起 ETL 迁移」联动入口。
3. **运行监控中心（`/runs`）**：在失败/取消运行详情页提供「运行 AI 故障诊断」按钮、根因/证据/门禁预检卡片，以及仅对 `maker` 开放的「采纳为新草稿版本」按钮。
4. **版本管理、双维审批、审计台与治理台**：完整保留 v1.0 治理闭环。

---

## 8. 核心数据实体清单

- **既有实体（M1–M13）**：`users`、`projects`、`memberships`、`datasources`、`metadata_profiles`、`pipeline_runs`、`pipeline_versions`、`preparations`、`approvals`、`capabilities`、`execution_runs`、`outbox_events`、`run_events`、`run_operations`、`quality_reports`、`audit_ledger`、`audit_chain_heads`、`audit_verifications`、`benchmark_runs`。
- **ETLA 新增实体**：
  - `analysis_sessions`：按 `(project_id, datasource_id, created_by)` 隔离的问数会话；
  - `analysis_queries`：记录每次问数的问题、状态（`running`/`succeeded`/`blocked`/`failed`）、SQL 与 SHA256、纠错轮次、安全校验报告、脱敏列、确定性统计、ChartSpec、洞察摘要与脱敏预览行。

---

## 9. 验收标准与当前实测状态

- **离线工程与安全验收（已全部实跑通过）**：
  - 后端单测：反思闭环、Tier 1 ReAct 工具、故障恢复 Agent、语义模型与四信号检索、26 条 SQL 注入/越权对抗用例（100% 拦截）、Analysis API 与 SSE、ETLA Benchmark v2（12/12 通过、守卫 6/6）及 v3 综合测试全部绿灯；`ruff check` 零报错。
  - 前端构建与单测：`vue-tsc --noEmit && vite build` 零错误，`vitest run` 28/28 通过。
- **待真实环境联调项（诚实边界）**：
  - 本地 PostgreSQL 需执行 `alembic upgrade head` 应用 `analysis_sessions` / `analysis_queries` 迁移；
  - 真实模型 L2 Benchmark（`--backend deepseek`）与浏览器端到端手点联调待接入真实集群与模型密钥后验收。

---

## 10. 依赖与约束

1. Agent 永远不得绕过 M4 算子注册表、M5 确定性门禁、M6 双维审批、M7 单次能力令牌与 Analysis 6 层只读安全网关。
2. 所有副作用操作必须经 `ToolBroker` 唯一出口并落入 M11 哈希链账本；所有只读问数同样留痕审计。
3. 语义知识库（Qdrant / ES / Embedding）定位为**可插拔旁路增强层**，其可用性不得成为核心 ETL 链路的单点故障。
