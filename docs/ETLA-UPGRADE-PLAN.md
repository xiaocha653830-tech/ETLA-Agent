# ETLA（Extract / Transform / Load / Analysis）总体升级方案设计

> **文档定位**：以当前 **ETL-Agent v2.0** 真实源码为底座，整合 **Data-Agent** 的语义知识库与自然语言问数能力，制定向 **ETLA 智能数据工程 Agent 平台**演进的架构设计与 P0–P5 分阶段实施路线。
>
> **执行边界声明**：本次交付**仅包含源码审计与架构方案设计**，未修改任何源码、未执行数据库迁移、未改变现有运行环境。文档中所有“已实现 / 缺陷 / 未实现”结论均以实际代码核查为唯一依据，绝不将设计文档或依赖声明当作已实现功能。

---

## 一、双项目源码审计（实证结论）

> **路径核实说明**：`C:\Users\zzx\Desktop\11\data-agent_260713` 仅含初始化骨架（`main.py`、`pyproject.toml`、`sql/`、笔记与测试题），无核心业务代码；Data-Agent 的完整源码位于同级目录 `C:\Users\zzx\Desktop\11\data-agent`。以下审计基于 `ETL-Agent` 与 `data-agent` 的真实代码。

### 1.1 ETL-Agent v2.0 源码现状审计

| 模块 / 能力 | 真实源码位置 | 现状判定 | 审计说明（严格区分已实现与边界） |
|---|---|---|---|
| **认证、多租户与五角色 RBAC** | `api/app/api/deps.py`、`models/identity.py` | **已实现（直接复用）** | 支持 `maker` / `checker_data` / `checker_security` / `operator` / `auditor` 与 `project_id` 强隔离 |
| **M13 凭据托管** | `api/app/services/credentials.py` | **已实现（直接复用）** | Vault KV v2 + 本地 Fernet 降级，明文口令不落库、不进 Prompt |
| **M2 只读探查与敏感分级** | `api/app/services/datasource.py`、`sensitivity.py` | **已实现（可复用，微调）** | 数据库类（MySQL/PG/Doris/CK/Oracle）已实现；**注意**：CSV/Excel/JSON/Parquet/S3/REST_API 虽在 `DatasourceType` 枚举中声明，但 `build_engine()` 明确拒绝；`SqlInspector.list_columns()` 目前未透出 DB 原生列 `comment` |
| **M3/M4 需求生成 + v2.0 ReAct 与反思自修** | `api/app/services/orchestrator.py`、`agent_tools/`、`llm.py` | **已实现（直接复用）** | 已具备 `complete_with_tools()`、5 个 Tier 1 只读工具、M4 算子白名单防幻觉、`verify_plan_and_config` ↔ `reflect_and_repair`（上限 2 轮）、`PostgresSaver` 断点续跑 |
| **M5/M6 确定性门禁、冻结与双维审批** | `api/app/services/gate.py`、`versioning.py`、`approval.py` | **已实现（直接复用）** | 五项确定性静态检查、SHA256 不可变版本、数据/安全双维审批与 SoD 硬拦截 |
| **M7/M8/M9/M10 安全内核与数据面执行** | `tool_broker.py`、`capability.py`、`pdp.py`、`outbox.py`、`execution.py`、`seatunnel.py`、`quality.py`、`budget.py`、`rollback.py` | **已实现（直接复用）** | Ed25519 单次能力令牌、四维绑定、原子消费、Outbox + Celery 租约 Fencing、SeaTunnel 质量分流、五维预算监督与 Doris 影子表原子换表；默认 `DATA_PLANE_BACKEND=unavailable` 需显式启用 |
| **v2.0 P2 执行故障诊断与恢复 Agent** | `api/app/services/recovery_agent.py`、`api/app/api/routes/runs.py` | **已实现（直接复用）** | 只读 ReAct 诊断 + 采纳生成新草稿；提案目前复存在 `run_events`（未新建独立表） |
| **M11 证据账本与 Benchmark v1/v2** | `api/app/services/audit.py`、`audit_verifier.py`、`benchmark.py` | **已实现（直接复用）** | 哈希链 + Ed25519 签名检查点 + Beat 巡检；L0 离线评测 12/12 通过 |
| **Vue 3 前端（ETL Studio）** | `web/src/components/studio/`、`runs/`、`router/index.ts` | **已实现（需扩展）** | 已支持方案生成、Agent 轨迹 Tab、审批、运行监控与 AI 故障诊断；**无问数分析、SQL 预览、结果表格与图表可视化页面** |

### 1.2 Data-Agent 源码现状审计（`C:\Users\zzx\Desktop\11\data-agent`）

| 模块 / 能力 | 真实源码位置 | 现状判定 | 审计发现（含已验证的真实代码缺陷） |
|---|---|---|---|
| **多 Facet 字段语义向量展开** | `app/services/meta_knowledge_service.py` | **可复用思路，需重写** | 对 `name`、`description`、`alias` 分别向量化思路优秀；但强耦合静态 YAML、直连 MySQL、随机 `uuid4` 导致无法增量更新 |
| **Qdrant / ES 仓储** | `app/repositories/qdrant/column_qdrant_repository.py`、`es/value_es_repository.py` | **存在严重缺陷，必须重构** | ① 每次写入均先 `delete_collection()` / `indices.delete()` **全量删库**；② 无租户/项目/数据源/版本过滤；③ ES `table_id`/`column_id` 设了 `index: False`；④ `get_column_values(..., 10000)` 把未脱敏原始值直接塞进 ES 与 Qdrant `examples` |
| **NL2SQL 编排图** | `app/agent/graph.py`、`nodes/*.py` | **可复用流程思想，需改造** | 实现了「关键词 → 三路召回 → 过滤表/指标 → 生成 SQL → 校验/纠错 → 执行」主干；但单次正常问数触发 **6+ 次 LLM 调用** 延迟过高，且无认证、无多租户、无审计 |
| **SQL 校验与执行** | `app/repositories/mysql/dw_mysql_repository.py`、`nodes/validate_sql.py`、`execute_sql.py` | **存在 Bug 与高危安全漏洞，必须重写** | ① `dw_mysql_repository.py:31` 存在真实语法 Bug：`text(f"explain{sql}")` 缺少空格；② **零只读安全校验**（无 AST 解析、无禁止 DDL/DML、无防多语句注入、无强制 `LIMIT`、无超时限制、无结果集 PII 脱敏） |
| **SSE 流式接口** | `app/services/query_service.py` | **存在 Bug，需重写** | `query_service.py:52` 写成了 `/n/n` 而非标准 SSE 分隔符 `\n\n` |
| **结果分析与可视化** | — | **当前空白，需全新开发** | `execute_sql.py` 仅原样抛出 `list[dict]`，**无统计洞察摘要，无图表类型推荐与 ChartSpec 生成，无前端渲染** |

---

## 二、ETLA 总体架构设计

### 2.1 四大核心引擎 + 统一 Orchestrator 架构图

```mermaid
flowchart TD
    UI["ETLA Studio 前端（Vue 3）\n统一工作台：智能迁移（ETL） / 智能分析（Analysis） / 治理审计"]

    UI --> ORCH["Unified ETLA Orchestrator\n多租户 RBAC 校验 + 意图路由（migration / analysis / hybrid）+ 统一上下文"]

    ORCH --> E["E - Extract 引擎（共享底座）\nM13 凭据托管 + M2 只读探查 + 统一语义知识库（Qdrant/ES 四维隔离）"]
    ORCH --> T["T - Transform 引擎（迁移规划）\nReAct 探查 + 四信号语义字段映射 + M4 注册表 + M5 门禁反思自修"]
    ORCH --> L["L - Load 引擎（受管执行，零破坏）\nM5 冻结 + M6 双维审批 + M7 ToolBroker/Ed25519 + M8 Outbox/Worker + SeaTunnel 原子换表"]
    ORCH --> A["A - Analysis 引擎（只读问数）\n语义召回 + NL2SQL 纠错 + 6 层只读 SQL 安全网关 + 脱敏执行 + 洞察与图表 Spec"]

    E -. "物理 Schema + 语义候选" .-> T
    E -. "语义表/指标/枚举召回" .-> A
    T --> L
    L -. "已审批异构映射沉淀回流" .-> E
    A -. "分析口径一键转 ETL 迁移需求" .-> T
    L --> AUDIT["M11 统一哈希链证据账本 + 审计校验\n覆盖审批 / Commit / 执行 / 回滚 / 只读分析查询"]
    A --> AUDIT
```

### 2.2 四大引擎与现有安全内核的边界约定

| 引擎 | 权限与副作用边界 | 强制安全护栏 |
|---|---|---|
| **Extract（E）** | 严格只读（连接测试、元数据探查、语义索引构建） | 凭据仅在内存构造连接；L3/L4 敏感字段严禁入 ES 值索引与 Qdrant 样本；探查受 `tables_limit` / `sample_size` 限制 |
| **Transform（T）** | 纯提案（零外部副作用） | M4 算子注册表硬校验 + 白名单字段转换 + M5 确定性静态门禁 Dry-Run + 反思轮次硬上限 |
| **Load（L）** | 唯一允许外部写入副作用的引擎 | 完整保留 M5 不可变冻结 → M6 双维审批（SoD）→ M7 PDP + Ed25519 单次令牌 + `ToolBroker` → M8 Outbox/租约 Fencing → Doris 影子表原子换表 |
| **Analysis（A）** | **绝对只读**（严禁任何写操作） | 6 层只读 SQL 安全网关 + 强制 `LIMIT` + 数据库只读会话/事务 + 语句超时 + 结果集 L3/L4 动态脱敏 + 全程审计留痕 |

---

## 三、核心模块详细设计

### 3.1 Unified ETLA Orchestrator（`api/app/services/etla_orchestrator.py`）
- **职责**：作为 ETLA Studio 统一入口的轻量调度层，不强行引入复杂多 Agent 聊天群，而是做三件确定性工作：
  1. **租户与角色门禁**：统一校验 `project_id` 成员身份与 RBAC（`MAKER`/`OPERATOR`/`AUDITOR` 等按模式放行：`analysis` 只读查询可向项目内非禁用成员开放，`migration` 生成仅限 `MAKER`）。
  2. **意图分流（支持显式模式 + 自动建议）**：前端支持显式切换「迁移模式 / 分析模式」；在统一输入框中，先用轻量规则 + 单次分类判断 `analysis`（查数/汇总/趋势/明细）、`migration`（同步/迁移/清洗/入仓）或 `hybrid`（先探索分析数据分布，再一键转为迁移需求）。
  3. **跨引擎上下文桥接**：共享 `EndpointContext`（含 `profile_id`）与 `SemanticKnowledge` 检索能力；支持从 Analysis 产出的已校验 SQL/口径直接预填为 ETL 迁移需求。

### 3.2 Extract 引擎：统一元数据与语义知识底座（`api/app/services/semantic/`）
- **物理真值 + 语义 Overlay 双层模型**：
  - 物理层：扩展 [`datasource.py`](../api/app/services/datasource.py) `SqlInspector.list_columns()` 采集 DB 原生 `comment`，动态 `MetadataProfile` 永远是表/列结构的唯一权威真值。
  - 语义层：兼容 Data-Agent 的 YAML 词典（`description`、`alias`、`role`、`metrics`、`sync_enum`），按 `(project_id, datasource_id, table_name, column_name)` 叠加；物理库已不存在的列自动标记 `orphaned` 忽略。
- **四维强隔离与零删库增量索引**：
  - Qdrant（`etl_column_semantics_{model}_{dim}`）对 `tenant_id`、`project_id`、`datasource_id`、`profile_id`、`table_name` 建 Payload Keyword Index；
  - Elasticsearch（`etl_value_catalog_v1`）修复 Data-Agent `index: False` 缺陷，四维键全部 `keyword + index: true`；
  - 采用确定性 UUIDv5 点位 ID + `content_hash` 跳过未变列 + Celery 异步增量 `upsert` + `maintenance.sweep` 按 `profile_id` 定向 GC；
  - **PII 硬隔离**：L3/L4 字段禁止入 ES 值索引与 Qdrant 样本；仅 L1/L2 低基数（`<=200`）枚举列经二次 `assess_column()` 复核后入 ES；
  - **平滑降级**：Embedding（2.5s）/ Qdrant（1.5s）/ ES（1.5s）短超时 + 熔断器，不可用时自动退化回纯 `EndpointContext` 流程。

### 3.3 Transform & Load 引擎：智能迁移增强
- **四信号字段映射候选引擎（`MappingCandidateRetriever`）**：
  - 在 `orchestrator.py:generate_plan` 调用 LLM 之前运行（不增加 LangGraph 节点与冗余 Agent）：
    1. 确定性预匹配（同名 + 类型兼容 + 敏感度一致）直接锁定强先验；
    2. 对剩余异构/缩写/暗码列批量执行四路信号融合：**词法归一化 + Qdrant 多 Facet 语义向量 + ES L1/L2 枚举值域重合 + `field_mapping.py` 确定性类型/转换与敏感度预检**；
    3. 向 `build_plan_messages()` 注入精炼的 Top-3 目标候选与命中证据，让 LLM 做证据化裁决；低置信列引导进入澄清或 `unmapped_source_fields`。
- **审批反馈飞轮**：M5/M6 冻结审批通过后的异构字段映射（`source_field != target_field`）异步回流沉淀为项目语义 Overlay。
- **既有执行与恢复链路零破坏**：保留 `generate_config` → `verify_plan_and_config` ↔ `reflect_and_repair` → M5 冻结 → M6 双维审批 → M7 `ToolBroker` + Ed25519 → M8 Outbox/Worker → M9/M10 SeaTunnel 原子换表 → v2.0 故障诊断恢复 Agent。

### 3.4 Analysis 引擎：受管智能问数与可视化（`api/app/services/analysis/`）

#### 3.4.1 精简高效的 NL2SQL 管道（解决 Data-Agent 6+ 次 LLM 调用的性能问题）
1. **统一召回（0 次额外 LLM 扩写）**：直接用用户问题向量化 + 分词，并行查询四维隔离的 Qdrant（表/字段/指标）与 ES（L1/L2 枚举值），结合 `EndpointContext` 拼装紧凑的 Schema + 指标 + 枚举上下文。
2. **NL2SQL 生成（1 次 LLM）**：输出结构化 JSON `{sql, reasoning, used_tables, used_columns, chart_hint}`，强制绑定目标数据源方言（MySQL / PostgreSQL / Doris / ClickHouse）。
3. **6 层只读 SQL 安全网关（`sql_guard.py`，纯确定性，零 LLM）**：
   - **L1 多语句拦截**：用 `sqlglot` AST 解析，严格要求仅包含 **1 条语句**，拒绝 `;` 拼接的多语句注入。
   - **L2 语句类型白名单**：AST 根节点必须为 `Select` / `Union`（允许 `WITH` CTE），严禁 `INSERT`、`UPDATE`、`DELETE`、`DROP`、`ALTER`、`TRUNCATE`、`CREATE`、`GRANT`、`REVOKE`、`CALL`、`COPY`、`INTO OUTFILE`、`LOAD_FILE`、`SLEEP`、`BENCHMARK`。
   - **L3 表与数据源白名单**：校验 AST 引用的所有表均属于当前已授权 `Datasource` 的已探查表清单（防跨库 `information_schema` / `mysql.user` / 越权库访问）。
   - **L4 强制资源与行数上限**：若 AST 顶层无 `LIMIT` 或超过 `MAX_ANALYSIS_ROWS`（默认 `500`），由 AST 自动改写注入 `LIMIT 500`；同步检查 `SELECT *` 在超宽表上的风险提示。
   - **L5 执行计划预检（修复 Data-Agent `explain{sql}` Bug）**：在只读连接上执行 `EXPLAIN <sql>` 验证语法与列名真实存在；失败时将数据库精确报错喂给 `correct_sql`（上限 `MAX_SQL_REPAIR = 2` 轮，而非 Data-Agent 的 5 轮）。
   - **L6 数据库级只读与超时双保险**：连接层强制开启只读事务（`SET SESSION TRANSACTION READ ONLY` / PG `default_transaction_read_only=on`）与语句超时（`MAX_EXECUTION_TIME=15000` / `statement_timeout='15s'`），并受项目级并发槽位限流保护。
4. **结果集动态脱敏（PII 防线）**：
   - 根据 `MetadataProfile` 中的列敏感分级，对查询返回结果中的 **L3 / L4 字段值**按 `sensitivity.mask_value()` 自动脱敏（`AUDITOR` / `MAKER` 等默认看脱敏值，严禁通过问数绕过数据分级导出明文 PII）。
5. **结果洞察分析与声明式可视化（`analyzer.py` + `chart_spec.py`）**：
   - **确定性统计层**：先用 Python 计算行数、空值率、数值列 min/max/avg/sum、Top-N 占比、趋势变化率（绝不让大模型算术编数）。
   - **ChartSpec 推导**：基于列类型与基数（1 维 1 指标 → 柱状/饼图；时间维 + 指标 → 折线图；单行单值 → KPI 指标卡；多列明细 → 表格）生成标准化声明式 `ChartSpec`（前端 ECharts 直接渲染）。
   - **自然语言洞察总结（1 次 LLM，可选降级）**：基于确定性统计摘要生成 2–4 条业务结论与下一步追问建议。
6. **审计留痕**：每次只读查询的执行指纹（`sql_sha256`、`datasource_id`、`actor`、`row_count`、`duration_ms`、`masked_columns`）写入 M11 证据账本（`analysis.executed` / `analysis.blocked`）。

---

## 四、核心业务流程

### 4.1 流程 A：Analysis 智能问数与可视化链路

```mermaid
flowchart TD
    Q1["1. 用户选择已探查数据源 + 提交自然语言问题"] --> Q2["2. RBAC 鉴权 + 并发限流 + 语义召回\nQdrant 字段/指标 + ES 枚举（可降级）"]
    Q2 --> Q3["3. NL2SQL 生成（单次 LLM）\n产出方言 SQL + 推荐图表类型"]
    Q3 --> Q4["4. 六层只读 SQL 安全网关\nsqlglot AST 白名单 + 自动 LIMIT + EXPLAIN 预检"]
    Q4 -- "语法/列名错误且 <2 轮" --> Q4R["SQL 反思纠错（correct_sql）"]
    Q4R --> Q4
    Q4 -- "命中高危/写操作/越权表" --> Q4B["立即阻断 + 记审计账本（analysis.blocked）"]
    Q4 -- "校验通过" --> Q5["5. 只读会话限时执行（<=15s, <=500 行）\nL3/L4 列自动 mask_value 脱敏"]
    Q5 --> Q6["6. 确定性统计 + ChartSpec 推导 + 洞察摘要\nSSE 流式推送前端渲染图表/表格 + 写审计账本"]
```

### 4.2 流程 B：ETL 智能迁移与故障恢复链路

```mermaid
flowchart TD
    M1["1. 提交迁移需求（或从 Analysis 一键转化）"] --> M2["2. Tier 1 只读 ReAct 探查 + M4 算子防幻觉"]
    M2 --> M3["3. MappingCandidateRetriever 四信号映射召回\n词法 + Qdrant 语义 + ES 值域 + 类型预检（可降级）"]
    M3 --> M4["4. generate_plan + 渲染 HOCON\n-> M5 门禁 Dry-Run <-> 反思自修（<=2 轮）"]
    M4 --> M5["5. 落草稿 -> 质量规则 -> M5 冻结 -> M6 双维审批\n已审批异构映射回流语义知识库"]
    M5 --> M6["6. Commit -> Outbox/Worker -> ToolBroker -> SeaTunnel\n成功则 Doris 原子换表；失败则 AI 故障诊断生成新草稿"]
```

---

## 五、统一数据模型与数据库设计（草案）

> **DBA 评审提示**：以下新增表仅为架构草案，**本次不执行任何 Alembic 迁移**；进入对应实施阶段前，须按表结构、索引与生命周期策略完成 DBA 评审。

### 5.1 复用既有控制面表（零破坏）
- 身份与权限：`users`、`projects`、`memberships`
- 数据源与元数据：`datasources`、`metadata_profiles`（`schema_json` 向后兼容新增可选 `comment` 字段）
- 迁移与治理：`pipeline_runs`、`pipeline_versions`、`preparations`、`approvals`、`capabilities`
- 执行与审计：`execution_runs`、`outbox_events`、`run_events`、`run_operations`、`quality_reports`、`audit_ledger`、`audit_chain_heads`、`audit_verifications`、`benchmark_runs`

### 5.2 建议新增控制面表（3 张）

| 表名 | 核心字段 | 索引与约束 | 用途与生命周期 |
|---|---|---|---|
| `semantic_overlays` | `id`, `project_id`, `datasource_id`, `source_type` (`yaml` / `manual` / `approval_feedback`), `overlay_json` (表/列描述、别名、角色、指标), `content_hash`, `created_by`, `updated_at` | `UNIQUE(project_id, datasource_id, source_type)`；外键 `CASCADE` | 持久化项目级业务词典与审批回流别名，驱动增量索引 |
| `analysis_sessions` | `id`, `project_id`, `datasource_id`, `created_by`, `title`, `created_at`, `updated_at` | `INDEX(project_id, created_by, updated_at DESC)` | 管理 ETLA Studio 分析模式的多轮问数会话 |
| `analysis_queries` | `id`, `session_id`, `project_id`, `datasource_id`, `profile_id`, `created_by`, `question`, `status` (`running`/`succeeded`/`blocked`/`failed`), `generated_sql`, `sql_sha256`, `guard_report_json`, `row_count`, `duration_ms`, `masked_columns_json`, `chart_spec_json`, `insight_summary`, `result_preview_json` (脱敏后限幅预览), `error`, `created_at` | `INDEX(session_id, created_at)`、`INDEX(project_id, created_at DESC)` | 持久化每次问数的 SQL、安全校验结论、脱敏预览、图表 Spec 与洞察，供历史回看与审计溯源 |

---

## 六、前端整合规划（ETL Studio → ETLA Studio）

基于现有 Vue 3 + TypeScript 架构（[router/index.ts](file:///C:/Users/zzx/Desktop/11/ETL-Agent/web/src/router/index.ts)、[StudioWorkspace.vue](file:///C:/Users/zzx/Desktop/11/ETL-Agent/web/src/components/studio/StudioWorkspace.vue)）进行增量升级，不推翻现有布局与设计系统：

1. **导航与路由扩展**：
   - 保留 `/studio` 作为 **ETLA Studio** 统一工作台，顶部 Tab 扩展为：**「智能迁移（ETL）」** | **「智能分析（Analysis）」** | **「版本与质量」** | **「算子能力」**；
   - 新增路由 `/analysis` 与 `/analysis/:sessionId`（深链分享与刷新保持选中态，遵循既有约定）。
2. **智能分析工作台组件（新增 `web/src/components/analysis/`）**：
   - `AnalysisWorkspace.vue`：左侧会话历史 + 数据源选择器；右侧对话流与结果面板，通过标准 SSE（修复后的 `\n\n`）实时展示阶段进度（召回 → 生成 SQL → 安全校验 → 执行 → 生成图表）。
   - `SqlPreviewPanel.vue`：只读高亮展示生成的 SQL、6 层安全网关通过徽章、`LIMIT` 与脱敏列提示。
   - `ChartRenderer.vue`：基于 `echarts` 渲染后端声明式 `ChartSpec`（柱状/折线/饼图/KPI 卡），支持切换「图表 / 表格」视图。
   - `ResultTablePanel.vue`：展示脱敏后的受限结果集，标注敏感列脱敏徽章（如 `L3 已脱敏`）。
   - `InsightPanel.vue`：展示确定性统计指标与 AI 业务洞察，提供 **「基于此分析发起 ETL 迁移」** 一键联动按钮（跳转 `/studio` 并预填需求与源数据源）。
3. **ETL Studio 增量增强（改造现有组件）**：
   - [PlanPreview.vue](file:///C:/Users/zzx/Desktop/11/ETL-Agent/web/src/components/studio/PlanPreview.vue)：字段映射表增加「语义命中证据」与「置信度」列；
   - [DatasourceWorkspace.vue](file:///C:/Users/zzx/Desktop/11/ETL-Agent/web/src/components/datasources/DatasourceWorkspace.vue)：增加「语义词典 Overlay 导入（YAML）」与「Qdrant/ES 索引状态」面板。

---

## 七、P0–P5 分阶段实施路线

### P0：统一元数据与语义知识底座（离线可测骨架）
- **目标**：打通 DB `comment` 采集、统一元数据模型、YAML Overlay 合并与可降级的内存版语义检索骨架，零外部依赖即可全量测试。
- **核心模块**：`api/app/services/semantic/{models.py, overlay.py, embedding.py, stores.py, retriever.py}`（含 `FakeEmbeddingClient` 与 `InMemorySemanticStore`）。
- **文件改造**：修改 `api/app/core/config.py`（加 `SEMANTIC_KNOWLEDGE_ENABLED` 开关）、`api/app/services/datasource.py`（`SqlInspector.list_columns()` 采集 `comment`）。
- **API / DB**：暂不新增 DB 表与对外 API（保持纯服务层可测）。
- **测试与验收**：新增 `tests/test_semantic_models.py`、`tests/test_semantic_retriever.py`；验证 Overlay 合并、幽灵列忽略、L3/L4 PII 物理拦截、依赖关闭/异常时 100% 平滑降级；现有 500+ 单测零回归。

### P1：只读 SQL 安全网关与受控查询执行内核
- **目标**：构建生产级、确定性的 6 层只读 SQL 安全网关与脱敏执行器，彻底根除 Data-Agent 的安全漏洞与 `explain{sql}` Bug。
- **核心模块**：`api/app/services/analysis/{sql_guard.py, executor.py, masking.py}`（引入 `sqlglot` 做多方言 AST 校验）。
- **文件改造**：`api/pyproject.toml` 新增 `sqlglot` 依赖；`api/app/services/audit.py` 新增 `EVENT_ANALYSIS_EXECUTED`、`EVENT_ANALYSIS_BLOCKED` 常量。
- **API / DB**：新增内部校验契约；暂不落库会话表。
- **测试与验收**：新增 `tests/test_sql_guard.py`、`tests/test_analysis_executor.py`；构建 20+ SQL 注入/DDL/DML/多语句/跨库越权对抗用例达到 **100% 拦截**，验证自动注入 `LIMIT`、超时中断、L3/L4 结果列 100% 脱敏及审计账本落库。

### P2：Analysis 智能问数引擎（NL2SQL + 纠错 + 统计洞察 + ChartSpec + SSE）
- **目标**：实现完整的自然语言问数后端闭环与流式 API。
- **核心模块**：`api/app/services/analysis/{engine.py, analyzer.py, chart_spec.py}`、`api/app/schemas/analysis.py`、`api/app/api/routes/analysis.py`、`api/app/models/analysis.py`。
- **API**：
  - `POST /api/v1/analysis/sessions` / `GET /api/v1/analysis/sessions`
  - `POST /api/v1/analysis/sessions/{id}/query`（支持 JSON 与标准 SSE `\n\n` 流式返回）
  - `GET /api/v1/analysis/queries/{id}`
- **数据库设计**：经 DBA 评审后，Alembic 迁移新增 `analysis_sessions`、`analysis_queries` 两张表。
- **测试与验收**：新增 `tests/test_analysis_engine.py`、`tests/test_analysis_api.py`（使用内存 SQLite 业务表 + `FakeLLMClient` 离线跑通）；验证正常问数、EXPLAIN 失败自纠错（<=2 轮）、高危 SQL 拦截、ChartSpec 推导准确性、RBAC 与多租户隔离。

### P3：Qdrant / Elasticsearch 生产级增量索引 + ETL 四信号映射增强 + 审批飞轮
- **目标**：将语义知识库正式接通生产级 Qdrant/ES 增量仓储，赋能 ETL 异构字段映射并建立审批回流闭环。
- **核心模块**：`api/app/services/semantic/{qdrant_store.py, es_store.py, indexer.py}`、`api/app/models/semantic.py`。
- **文件改造**：
  - `api/app/services/orchestrator.py` & `prompts.py`：`generate_plan` 前接入 `MappingCandidateRetriever` 注入候选矩阵；Tier 1 `agent_tools` 注册 `search_semantic_columns`。
  - `api/app/worker/tasks.py` & `maintenance.py`：新增 `semantic.index_profile` 异步增量任务与过期 `profile_id` 索引 GC。
  - `api/app/services/approval.py`：双维审批通过后触发异构映射沉淀回流。
- **API / DB**：新增 `POST/GET /api/v1/datasources/{id}/semantic-overlay`、`POST /api/v1/datasources/{id}/semantic-index`；经 DBA 评审后新增 `semantic_overlays` 表。
- **测试与验收**：验证四维隔离 Filter、UUIDv5 增量不删旧索引、L3/L4 禁入 ES、Qdrant/ES 断开熔断降级、审批回流后二次生成自动命中别名。

### P4：Unified ETLA Orchestrator + ETLA Studio 前端整合
- **目标**：完成前端双模式工作台升级、图表可视化与「分析 → 迁移」业务联动。
- **核心模块**：后端 `api/app/services/etla_orchestrator.py` + `POST /api/v1/etla/route`；前端 `web/src/components/analysis/*`（引入 `echarts`）、升级 `StudioWorkspace.vue`、`PlanPreview.vue`、`DatasourceWorkspace.vue`、`router/index.ts`。
- **测试与验收**：`vue-tsc --noEmit && vite build` 零错误；补充前端 Vitest 单测与 Playwright 冒烟用例，验证分析流式展示、图表渲染、脱敏标识、一键转迁移全流程。

### P5：ETLA Benchmark v3 综合评测、压测与安全验收
- **目标**：用量化指标验证 ETLA 全链路智能效果、安全防线与降级韧性。
- **核心模块**：扩展 `api/app/services/benchmark.py`，新增 `api/benchmarks/v3/`（包含异构字段映射用例、NL2SQL 问数用例、SQL 注入/越权/Prompt Injection 对抗用例、降级回退用例）。
- **验收标准**：见第九章总体验收红线。

---

## 八、关键技术风险与防护措施

| 风险项 | 触发场景与后果 | 防护措施 |
|---|---|---|
| **NL2SQL 写操作或 SQL 注入** | 恶意 Prompt 诱导模型生成 `DROP`/`DELETE`/多语句或 `INTO OUTFILE` | 6 层只读安全网关（`sqlglot` AST 强约束 + 表白名单 + 数据库只读会话 + 审计拦截），绝不依赖 Prompt 约束安全 |
| **通过问数绕过敏感分级泄露 PII** | 用户问“列出所有客户手机号和身份证” | 执行器按 `MetadataProfile` 对结果集 L3/L4 列强制 `mask_value()` 脱敏，并对高频明细导出设行数上限 |
| **慢查询拖垮业务源库** | 模型生成无索引全表扫描或笛卡尔积 JOIN | 强制注入 `LIMIT 500` + `EXPLAIN` 预检 + DB 级 15s 语句超时 + 项目级查询并发槽位限制 |
| **Qdrant/ES 索引重建闪断或串租户** | 沿用 Data-Agent 删库逻辑或漏传 Filter | 废弃删库接口，UUIDv5 幂等增量 `upsert`；Qdrant Payload Index 与 ES `bool.filter` 四维隔离键由服务端强制注入 |
| **Embedding 换模型导致维度不匹配** | 新旧向量写入同一 Collection 报错 | Collection 名绑定 `{model}_{dim}`，换模型走新建 + 重建 + 切流蓝绿切换 |
| **LLM 成本与延迟失控** | 沿用 Data-Agent 6+ 次 LLM 调用 | Analysis 压缩为「1 次 NL2SQL + 可选 1 次洞察总结」，纠错上限 2 轮；ETL 仅对非同名异构列做单次批量检索 |

---

## 九、总体验收标准（ETLA v1.0 上线红线）

1. **安全与治理零妥协**：
   - SQL 只读网关对抗评测拦截率 **100%**（DDL/DML/多语句/跨库越权零漏过）；
   - L3/L4 敏感样本在 ES、Qdrant 与 Analysis 响应中的明文泄露率为 **0%**；
   - ETL 迁移的 M4 注册表、M5 确定性门禁、M6 双维审批（SoD）、M7 Ed25519 单次令牌与 M11 哈希链审计 **100% 保持生效**，无任何旁路。
2. **智能效果可量化**：
   - Benchmark v3 中，开启语义检索后的**异构字段映射 F1** 显著高于关闭基线；
   - NL2SQL 合成评测集执行准确率 `>= 85%`，EXPLAIN 纠错收敛率可度量；
   - Benchmark v1/v2 既有指标 **100% 无回归**。
3. **工程韧性与离线可测性**：
   - Qdrant / Elasticsearch / Embedding 任意组件宕机时，ETL 迁移与基础问数降级通过率 **100%**；
   - 全部后端 pytest 与前端 Vitest 单测保持 **100% 离线确定性通过**（不依赖外部集群与真实模型额度）。
