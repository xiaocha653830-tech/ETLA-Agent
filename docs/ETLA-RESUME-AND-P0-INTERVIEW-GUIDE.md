# ETLA-Agent 简历表达与 P0 核心模块面试深度指南

> **整理说明**：本文整合自项目简历定位与 P0 四大核心模块（Analysis Engine、ETL LangGraph、Unified Orchestrator、Outbox + Celery）专题讨论，并对照仓库当前 `main` 分支真实源码逐项校准提炼。  
> **核心面试主线**：**如何让 LLM 从「生成建议」走向「安全、可控地完成数据工程任务（只读分析 + 受管迁移）」？**

---

## 第一部分：简历编写策略与表达定位

### 1.1 项目核心定位

**推荐项目名称**：`ETLA-Agent｜基于 LangGraph 的双引擎数据集成与智能分析平台`

不要把项目包装成单纯的 NL2SQL 工具，也不要只强调 ETL 搬运，更不要简单写成「用 LangGraph 做的 AI Agent 项目」。该项目面向**中级 Agent 应用开发岗位**最核心的差异化价值在于：**把大模型能力嵌入一条有严格业务边界与安全约束的数据工程闭环**：

> 数据源接入 → 元数据理解 → 前置只读分析 → ETL 方案生成 → 静态门禁校验 → 不可变版本冻结 → 双维人工审批 → 异步受管执行 → 全表聚合对账

| 岗位考察能力 | 项目中的具体体现 | 面试官能看到的信号 |
| --- | --- | --- |
| **Agent 工作流编排** | LangGraph 状态机、ReAct 只读探查、澄清中断（`interrupt`）与 Checkpoint 断点恢复 | 不只是调 LLM API，具备复杂多步 Agent 编排能力 |
| **Agent 可靠性控制** | 受管算子注册表、确定性 HOCON 渲染、确定性 Gate 校验、最多 2 轮反思修复；Analysis 端 L1–L6 只读网关、报错 2 轮 SQL 纠错与 Python 确定性统计 | 能用程序化护栏驯服模型幻觉与不确定输出 |
| **后端工程能力** | FastAPI、SQLAlchemy、PostgreSQL、事务性 Outbox、Celery Beat/Worker、租约 Fencing、线程安全 SSE 后台 Session 工厂 | 能把 Agent 真正接入可持续运行的业务后端系统 |
| **数据安全与治理** | `sqlglot` AST 只读网关、独立只读凭据隔离、AST 投影血缘动态脱敏、双维职责分离审批、SHA-256 指纹、Ed25519 单次能力令牌 | 理解只读问数防越权/防泄密与高风险写操作下的安全边界 |

---

### 1.2 简历应突出的五条业务主线

组织简历时按**双引擎定位 + 工程能力与业务闭环**拆分，而不是按代码目录流水账罗列（**注意**：Analysis Engine 必须与 ETL LangGraph 置于同一优先级，避免面试官误判为纯 ETL 工具）：

1. **Analysis Engine（安全型智能问数）**：基于 `MetadataProfile` 提供受控 Schema 上下文，结合 LLM 实现 NL2SQL 与报错 2 轮自动纠错；通过 `sqlglot` 构建 L1–L4 确定性 AST 安全网关，叠加独立只读凭据、L5 `EXPLAIN` 预检、L6 分方言只读事务与超时 fail-closed、强制回滚、AST 投影血缘 L3/L4 动态脱敏、Python 确定性统计/图表生成与线程安全 SSE 流式响应。
2. **ETL Agent 工作流与可靠性**：基于 LangGraph 构建 ETL 方案生成状态机（需求解析、ReAct 只读探查、澄清中断恢复、算子注册表约束、Plan 生成、确定性配置渲染与 Gate 反思修复）。
3. **数据智能与异构字段映射**：基于 `MetadataProfile` 与 `SemanticOverlay` 构建共享数据认知底座，通过同名锁定、词法相似度、语义向量召回、L1/L2 安全值域重合四路信号辅助异构字段映射。
4. **双引擎统一编排**：通过 `Unified Orchestrator` 协调 `analysis`、`migration`、`hybrid`、`auto` 四种模式，将前置只读分析证据安全注入迁移规划，审批通过后单事务自动 Commit 并执行迁后源/目标全表聚合对账。
5. **受控迁移治理与异步执行**：通过不可变 `PipelineVersion` + SHA-256 内容指纹、数据/安全双维审批、Ed25519 单次能力令牌、事务性 Outbox、Celery Beat/Worker 异步执行与 SeaTunnel 数据面，隔离「方案生成」与「真实写库」。

---

### 1.3 可直接落入简历的项目经历范本

> **ETLA-Agent｜双引擎数据集成与智能分析平台**  
> **项目角色**：个人全栈 / 核心开发者  
> **技术栈**：Python、FastAPI、Pydantic、SQLAlchemy、PostgreSQL、LangGraph、Celery、Redis、Apache SeaTunnel、sqlglot、Qdrant、Elasticsearch、Vue 3
>
> **项目描述**：  
> 面向数据工程场景的双引擎智能数据平台，提供受控只读自然语言分析（Analysis Engine / NL2SQL）与受管数据迁移（ETL Engine）两大核心引擎，通过 Unified Orchestrator 协调分析、迁移与混合任务，打通从数据认知、智能问数、迁移规划、治理审批到执行核验的完整业务闭环。
>
> **核心工作与技术实现**：
> - **Analysis Engine（安全型智能问数）**：基于 LLM 与 `MetadataProfile` 实现自然语言到只读 SQL 的生成与最多 2 轮数据库报错反思纠错；使用 `sqlglot` 构建 L1–L4 确定性 AST 安全网关（单语句/语法校验、危险操作与函数拦截、全 AST 表白名单 fail-closed、AST 级 `LIMIT` 注入与重渲染）；结合独立只读数据库凭据隔离、`EXPLAIN` 预检、PG/MySQL/Doris/SQLite 分方言只读事务与超时 fail-closed 及强制回滚构建多层执行防线；基于 AST 投影血缘 + 全量兜底实现 L3/L4 敏感列动态脱敏；由 Python 确定性计算统计指标与声明式 `ChartSpec`，并通过独立线程 Session 工厂支持实时 SSE 流式问数。
> - **ETL Agent 工作流编排**：基于 LangGraph 构建 ETL 方案生成状态机，串联需求解析、ReAct 只读 Schema 探查、用户澄清中断（`interrupt`）、`PostgresSaver` 断点恢复、算子匹配与 Plan 生成；通过受管算子注册表约束模型输出范围，结合确定性 HOCON 渲染、静态 Gate 校验与局部反思修复闭环控制方案可靠性。
> - **数据智能与异构字段映射**：以 `MetadataProfile` 与 `SemanticOverlay` 构建共享数据认知底座，设计同名预锁定、词法匹配、向量语义召回与 L1/L2 低基数安全值域重合四路检索机制（支持可插拔对接 Qdrant / Elasticsearch 与本地 `bge-m3` ONNX 模型），为异构字段映射提供候选证据并叠加类型兼容性校验。
> - **双引擎统一编排**：实现 `Unified Orchestrator`，支持 `analysis`、`migration`、`hybrid`、`auto` 四种模式，在 `hybrid` 链路中强制回查前置只读分析记录并将结构化证据注入迁移规划，自动串联 Gate、版本冻结与准备单创建，双维审批通过后单事务自动 Commit，并在迁移完成后触发源/目标全表 `COUNT / NULL COUNT / SUM` 聚合对账。
> - **受控迁移治理与异步执行**：设计不可变 `PipelineVersion` 与 SHA-256 内容指纹机制，串联数据/安全双维职责分离审批、Ed25519 单次能力令牌与事务性 Outbox；通过 Celery Beat/Worker、Redis 与 SeaTunnel 适配器实现异步调度、条件原子认领、操作幂等台账、Worker 租约 Fencing 守护与故障恢复。

---

### 1.4 简历与面试的三个避坑红线

1. **不要把技术选型写成技术成果**：
   - 不只说「用了 LangGraph」，要能讲清为什么需要 `interrupt`、`PostgresSaver` Checkpoint 以及节点间如何通过 `GenerationState` 协作；
   - 不只说「用了 Celery 做异步」，要能讲清为什么中间还要有 Outbox 表、Redis 扮演什么角色、Worker 如何防重放与防失联；
   - 不只说「做了 SQL 安全校验」，要能讲清 `sqlglot` AST 如何识别并拦截多语句、越权表、DDL/DML 及别名逃逸。
2. **严格区分「已实现 / 默认配置 / 本地实测 / 生产部署」**：
   - 语义检索代码默认 `memory` + `fake` Embedding（便于离线启动与 CI），同时已实现可插拔切换真实 Qdrant + Elasticsearch + 本地 `bge-m3` 并在本地完成实测；简历应表述为「可插拔适配」，**严禁虚构「生产级」「企业级落地」「支撑百万级日活」等无实证说法**。
3. **按优先级吃透代码级细节**：

| 优先级 | 核心模块 | 面试必须讲透的关键问题 |
| --- | --- | --- |
| **P0-1** | **Analysis Engine（智能问数）** | 如何通过 AST 网关、独立只读凭据、分方言只读事务与血缘脱敏防止 NL2SQL 越权读写、数据泄露与统计幻觉？ |
| **P0-2** | **ETL LangGraph 工作流** | Agent 如何完成需求解析、澄清中断、生成、校验和断点恢复？ |
| **P0-3** | **Unified Orchestrator** | Analysis、ETL、Hybrid 之间如何传递任务状态、分析证据与对账闭环？ |
| **P0-4** | **Outbox + Celery 异步执行** | 为什么需要事务性发件箱？如何处理重复投递、副作用幂等与 Worker 崩溃？ |
| **P1** | Data Intelligence | 四路信号如何辅助异构字段映射？为什么 L3/L4 敏感列禁止进入值域索引？ |

---

### 1.5 面试四层叙事主线

面对「介绍一下这个项目」时，建议固定按这四层展开，层层递进：

1. **业务层**：为什么数据工程需要把 Analysis、ETL 和 Unified Orchestrator 收口到一个双引擎平台？
2. **Agent 层**：两大核心引擎如何分别用程序化护栏驯服 LLM——Analysis Engine 的 L1–L6 安全问数闭环 + 确定性统计，与 ETL Engine 的 LangGraph ReAct 探查、澄清断点续跑及确定性 Gate 反思修复？
3. **工程层**：如何落地 RBAC 审批、单次能力令牌、事务性 Outbox、异步调度、消费幂等、崩溃恢复与线程安全 SSE？
4. **数据层**：如何构建元数据认知底座、四信号字段映射候选、AST 投影血缘脱敏与迁移后全表聚合对账？

---

## 第二部分：P0 核心四模块深度拆解

四个 P0 模块并非割裂的功能点，而是共同构成「双引擎 + 总控编排 + 可靠执行」的完整业务闭环：

```mermaid
flowchart TD
    SC["统一业务场景\n对源端 MySQL orders 做安全自然语言问数\n并基于分析证据迁移到 Doris dwd_orders 完成全表对账"]
    P1["P0-1 · Analysis Engine（安全型智能问数）\nNL2SQL -> L1-L4 AST 网关 -> 独立只读凭据 + L5/L6 -> 血缘脱敏 -> 确定性统计/ChartSpec"]
    P2["P0-2 · ETL LangGraph 工作流\n需求理解 -> 澄清断点 -> 算子匹配 -> Plan/HOCON -> Gate 反思修复"]
    P3["P0-3 · Unified Orchestrator\n跨引擎总控 -> 复用分析证据 -> 自动冻结建单 -> 审批回调 -> 自动对账"]
    P4["P0-4 · Outbox + Celery 异步执行\n单事务发件箱 -> Beat 投递 -> Worker 原子认领与租约 -> SeaTunnel 执行"]
    OUT["最终业务产物\nAnalysisQuery / ChartSpec / ExecutionRun / 质量报告 / ReconciliationReport"]

    SC --> P3
    P3 --> P1
    P3 --> P2
    P1 -. "沉淀结构化分析证据" .-> P2
    P2 --> P3
    P3 --> P4 --> OUT
    P1 --> OUT
```

---

### P0-1：Analysis Engine 安全型智能问数引擎

#### 1. 核心问题与源码位置

**核心问题**：业务用户希望直接用自然语言提问（如「统计最近一个月各地区的订单金额」），但如果直接把 LLM 生成的 SQL 丢给数据库执行，会同时触发四类生产级风险：**越权读写/删表、越界访问未授权表或系统表、别名/表达式绕过敏感列脱敏导出明文 PII、以及让模型心算统计指标产生数字幻觉**。Analysis Engine 要解决的核心命题是：**让 LLM 只负责「理解问题并生成 SQL」，把安全裁决、执行隔离、隐私脱敏和数值计算 100% 交给确定性程序**。

| 文件 | 职责 |
| --- | --- |
| `api/app/api/routes/analysis.py` | REST 接口（会话与查询历史）及线程安全实时 SSE 流式问数接口 `POST /analysis/sessions/{session_id}/query/stream` |
| `api/app/services/analysis/runtime.py` | 运行时上下文复检（`revalidate_analysis_context()`）、独立只读引擎装配（`open_readonly_engine()`）、SSE 后台线程独立 Session 工厂（`create_worker_session_factory()`）——**刻意从路由层下沉至此，供 `routes/analysis.py` 与 `etla_orchestrator.py` 复用，消除 Service 反向依赖 API Route 的分层倒置** |
| `api/app/services/analysis/engine.py` | 智能问数主闭环 `run_analysis_query()`（NL2SQL 生成、校验执行、报错最多 2 轮纠错、分析汇总与持久化 `AnalysisQuery`） |
| `api/app/services/analysis/sql_guard.py` | **L1–L4 基于 `sqlglot` AST 的确定性只读 SQL 安全网关**（`validate_readonly_sql()`） |
| `api/app/services/analysis/executor.py` | **L5 EXPLAIN 预检 + L6 分方言只读事务与超时 fail-closed + 强制回滚 + 四级优先动态结果脱敏 + M11 审计留痕**（`execute_readonly_query()`、`mask_result_rows()`） |
| `api/app/services/analysis/analyzer.py` | Python 确定性统计（`compute_deterministic_stats()`）、声明式图表规格（`build_chart_spec()`）与确定性洞察摘要（`build_insight_summary()`） |
| `api/app/models/analysis.py` | `AnalysisSession` 与 `AnalysisQuery` 持久化模型（仅保存脱敏后限幅预览 `result_preview`，绝不落明文 PII） |

#### 2. 智能问数全链路拓扑

```mermaid
flowchart TD
    Q["用户自然语言提问"] --> CTX["1. 上下文复检 (runtime.py)\n项目权限 + 数据源归属 + Profile 版本一致性"]
    CTX --> RO["2. 装配独立只读引擎\n校验 readonly_credential_ref 且指纹 != 主凭据"]
    RO --> GEN["3. NL2SQL 生成 (engine.py)\n注入方言/行数上限/MetadataProfile Schema -> JSON"]
    GEN --> GUARD["4. L1-L4 sqlglot AST 安全网关\n语法单语句 / 禁写与危险函数 / 表白名单 / AST LIMIT 重渲染"]
    GUARD -->|"PermissionDenied"| BLK(["BLOCKED · 写 M11 审计\n绝不重试绕过"])
    GUARD -->|"通过"| EXEC["5. L5 EXPLAIN + L6 分方言只读与超时\n显式事务内执行 -> fetchmany(max_rows+1) -> finally 强制 ROLLBACK"]
    EXEC -->|"PermissionDenied"| BLK
    EXEC -->|"权限不足"| FAIL(["FAILED · 快速失败不重试"])
    EXEC -->|"SQLAlchemyError"| CHK{"attempts < 2?"}
    CHK -->|"是"| REP["SQL 反思纠错 (最多 2 轮)\n携带报错重生成 SQL"] --> GUARD
    CHK -->|"否"| FAIL2(["FAILED · 记录已纠错轮次"])
    EXEC -->|"成功"| MASK["6. 四级优先动态脱敏\nAST 投影血缘 -> Profile 分级 -> 来源不明保守脱敏 -> 全量行兜底"]
    MASK --> ANA["7. Python 确定性统计 & ChartSpec & 摘要\n持久化 AnalysisQuery (预览截断 100 行) + 写审计"]
    ANA --> OUT(["SUCCEEDED · REST / SSE 返回"])
```

#### 3. 五大核心工程设计

1. **会话绑定与执行前上下文强复检（防陈旧 Profile 越权）**：
   - 创建 `AnalysisSession` 时通过 `require_valid_profile()` 强制要求数据源已完成有效元数据探查且至少包含 1 张授权表，并将 `session.profile_id` 绑定到当前最新 `MetadataProfile`；
   - 每次执行查询前，`revalidate_analysis_context()` 重新校验项目成员权限、数据源归属，并强校验 `latest.id == bound.id`——一旦数据源更新了元数据（表白名单或列敏感级别发生变化），立即以 `ResourceConflict` 阻止复用旧会话，防止基于过期授权范围查询。
2. **L1–L4 `sqlglot` AST 确定性只读安全网关（`sql_guard.py`，100% fail-closed）**：
   - 系统**绝不依赖 Prompt 自觉或正则表达式**，而是用 `sqlglot.parse(..., error_level=ErrorLevel.RAISE)` 将 SQL 解析为抽象语法树后做四层确定性校验：

| 安全层 | 检查内容 | 关键工程细节 |
| --- | --- | --- |
| **L1 语法与单语句门禁** | 剥离 Markdown 围栏、拦截条件注释、严格解析、单语句校验 | 显式拦截 MySQL 可执行条件注释 `/*!...*/`；拒绝空 SQL、纯注释、多语句及任何解析异常 |
| **L2 语句类型与危险操作** | 顶层仅允许 `SELECT` / `UNION` / `INTERSECT` / `EXCEPT`；整棵 AST 遍历拦截 | 递归校验所有集合运算分支；禁用 31 类写/DDL/DCL/事务/管理/未知命令节点（含 `exp.Command`、`Insert/Update/Delete/Drop/Alter/Copy/LoadData/Explain` 等）；拦截 `SELECT INTO`、`FOR UPDATE / LOCK IN SHARE MODE` 及 30+ 危险函数（`SLEEP`、`PG_SLEEP`、`LOAD_FILE`、`PG_READ_FILE`、`DBLINK`、`XP_CMDSHELL`、`S3/URL/HDFS` 等） |
| **L3 完整表引用与强制白名单** | 提取全 AST 物理表引用并执行白名单校验 | `_collect_referenced_tables()` 覆盖 `FROM`、`JOIN`、逗号多表、CTE 内部、子查询、标量子查询与 `UNION`；精准区分 CTE 临时表与物理表（**带 schema/catalog 前缀的表即使与 CTE 同名也一律按物理表校验，防止遮蔽绕过**）；禁止访问 `information_schema`、`pg_catalog`、`mysql`、`performance_schema`、`sys`、`sqlite_master` 等系统元数据；**白名单为空一律 fail-closed 拒绝** |
| **L4 AST 级 LIMIT 与重渲染** | 强制注入或收紧顶层 `LIMIT` 并重新序列化 SQL | 未指定、非正数、非常量或超出 `max_rows`（默认 500）时直接在 AST 上改写为上限值；最终用 `stmt.sql(dialect=...)` 从 AST 重新渲染标准化 SQL（**天然剥离所有 SQL 注释**）并重算 `sql_sha256` |

3. **独立只读凭据 + L5/L6 执行防线 + 报错纠错边界（`runtime.py` + `executor.py` + `engine.py`）**：
   - **凭据强制隔离（`open_readonly_engine()`）**：拒绝未配置 `readonly_credential_ref` 的数据源，并比对 `credential_fingerprint != readonly_credential_fingerprint`，**严禁 Analysis 复用数据源主写凭据**；
   - **L5 EXPLAIN 预检**：在只读事务内先执行 `EXPLAIN`（SQLite 走 `EXPLAIN QUERY PLAN`），在真正扫表前验证语法与执行计划；
   - **L6 分方言只读事务与超时（严格 fail-closed）**：
     - **PostgreSQL**：`SET LOCAL TRANSACTION READ ONLY` + `SET LOCAL statement_timeout` + `SET LOCAL lock_timeout`（上限 5000ms）；
     - **MySQL**：`SET SESSION TRANSACTION READ ONLY` + `SET SESSION MAX_EXECUTION_TIME`；
     - **Doris**：`SET SESSION TRANSACTION READ ONLY` + `SET SESSION query_timeout`（单位秒）；
     - **SQLite**：`PRAGMA query_only = ON`；
     - 未知方言或**任一条保护语句执行失败一律抛出 `PermissionDenied` 阻断并落审计，绝不静默降级**；查询在显式 `conn.begin()` 事务中运行并在 `finally` 中强制 `trans.rollback()`，绝不提交；读取采用 `cursor.fetchmany(max_rows + 1)` 精确判定是否截断（`truncated`）；所有拦截/超时/失败/执行事件全部写入 M11 不可篡改审计账本；
   - **反思纠错的两条硬红线（`run_analysis_query()`）**：当普通 `SQLAlchemyError` 发生时，最多允许 `MAX_SQL_REPAIR_ATTEMPTS = 2` 轮将失败 SQL 与截断后的数据库报错交给 LLM 修正（修正后的 SQL **必须重新走完 L1–L6 全部网关**）；但**命中 `PermissionDenied` 安全拦截一律立即 `BLOCKED` 终止，绝不允许 LLM 借纠错循环试探绕过安全防线**；命中数据库账号权限不足（`_is_db_privilege_error()`）也立即快速失败，避免无意义消耗模型调用。
4. **四级优先动态结果脱敏（防别名与表达式逃逸，`executor.py`）**：
   - 仅按结果列名脱敏会被 `SELECT customer_phone AS contact` 或 `CONCAT(customer_phone, '') AS c` 轻易绕过。`mask_result_rows()` 按四级优先级执行确定性脱敏：
     1. **SQLGlot AST 投影血缘传播（`_infer_projection_sensitivity()`）**：解析顶层 `SELECT` 与集合运算分支的投影表达式，将源列 L3/L4 敏感级别传递到结果别名或包含敏感列的复合表达式（取最高级别），同时跳过嵌套子查询避免别名污染；
     2. **直接命中 `MetadataProfile` 列分级（L3/L4）**；
     3. **来源不明的非数值表达式保守脱敏**：排除纯常量、纯数值聚合（`COUNT/SUM/AVG/MIN/MAX`）与日期时间格式化函数后，对标量子查询或含未知列的表达式若返回非空字符串，按 L3 保守脱敏；
     4. **全量结果行兜底识别**：遍历**全部返回行**（不再局限于采样前 10 行，消除采样盲点）调用 `assess_column()` 识别明文 PII；且入库 `AnalysisQuery.result_preview` 仅存脱敏后前 `MAX_PREVIEW_ROWS = 100` 行。
5. **Python 确定性统计/图表与线程安全实时 SSE（`analyzer.py` + `routes/analysis.py`）**：
   - **LLM 不算账**：`compute_deterministic_stats()` 确定性计算数值列 `count / sum / avg / min / max` 与维度列基数 `distinct`；`build_chart_spec()` 结合数据形态与 LLM 的 `chart_hint` 推导 `kpi / line / pie / bar / table` 声明式规格（单行单数值 → KPI，时间列 → 折线，≤6 行单非负指标 → 饼图，其余 ≤50 行 → 柱状图，超限退化为表格）；`build_insight_summary()` 纯代码生成结论摘要，无二次 LLM 延迟且彻底消除模型编数幻觉；
   - **线程安全实时 SSE（`POST /analysis/sessions/{session_id}/query/stream`）**：主线程完成鉴权、Profile 版本复检与只读引擎装配后，**严禁把请求级 SQLAlchemy `Session` 或 ORM 对象跨线程传入工作线程**，而是只传递纯值 ID 与 `create_worker_session_factory(db)`，由后台线程独立创建并关闭自己的 `worker_db`，通过 `queue.Queue` + `threading.Event` 实时推送 `generate_sql` / `validate_and_execute` / `repair_sql` / `analyze` / `completed` / `result` / `blocked` / `failed` 事件，并在 `finally` 中回收数据库连接与 `dw_engine.dispose()`。

#### 4. 面试高频五连问与关键边界

1. **为什么 NL2SQL 不能只依赖 Prompt 约束「只能生成 SELECT」？**  
   Prompt 属于概率性引导，模型可能受提示注入或复杂业务描述影响输出多语句、写操作、越权表或危险函数；只有确定性 AST 网关 + 数据库级只读隔离才能提供硬安全边界。
2. **为什么用 `sqlglot` AST 做校验，而不是正则表达式？**  
   正则难以正确处理注释嵌套、CTE 临时表与物理表同名遮蔽、多层子查询/标量子查询、`UNION` 分支、字符串字面量伪装以及别名血缘追踪；AST 能把语法结构完整展开并支持校验后重渲染标准化 SQL（顺带剥离注释）。
3. **既然已经有了 AST 只读网关，为什么还必须强制配置独立只读数据库账号和分方言只读事务？**  
   纵深防御（Defense in Depth）：AST 属于应用层静态校验，若遇到方言特有扩展语法或未知函数，数据库侧的独立只读账号权限、`SET TRANSACTION READ ONLY` 与强制 `rollback()` 提供最后一道不可绕过的物理防线，且与主写账号指纹比对防止配置误复用。
4. **如何通过 SQL AST 推导敏感字段的别名血缘？**  
   通过 `_infer_projection_sensitivity()` 解析顶层 `SELECT` 投影节点：普通列别名直接把源列 L3/L4 级别映射到 `alias_or_name`；复合表达式遍历其引用的所有 `exp.Column` 并继承最高敏感级；无法确定来源的非数值表达式走保守脱敏；最后叠加全量结果行值扫描兜底。
5. **为什么统计结果和摘要交给 Python 确定性计算，而不是再调一次 LLM 总结？**  
   第一，大模型心算聚合指标容易出现数字幻觉；第二，避免一次额外的 LLM 延迟与 Token 成本；第三，声明式 `ChartSpec` 与确定性摘要直接可单测、输出格式 100% 稳定。

---

### P0-2：ETL LangGraph 工作流

#### 1. 核心问题与源码位置

**核心问题**：用户的迁移需求是模糊的自然语言（如「把 MySQL 订单表迁移到 Doris，金额字段对应目标表总金额」），而 Apache SeaTunnel 只认严格的结构化 HOCON 配置。**如何让 LLM 参与业务理解与方案生成，同时杜绝模型编造不存在的表名、字段名、算子或错误配置？**

| 文件 | 职责 |
| --- | --- |
| `api/app/api/routes/pipelines.py` | 接收 `/pipelines/generate` 与 `/resume` 请求、组装双端上下文、持久化 `PipelineRun` 与草稿 `PipelineVersion` |
| `api/app/services/orchestrator.py` | **ETL 内部 LangGraph 状态机**（`build_generation_graph()`），与跨引擎的 `etla_orchestrator.py` 职责完全独立 |
| `api/app/services/endpoint_context.py` | 将源/目标 `MetadataProfile` 整理为结构化 Schema 上下文 |
| `api/app/services/agent_tools/` | 提供受控只读探查工具（查表、查列、类型兼容、算子详情、方言知识） |
| `api/app/services/config_renderer.py` | 确定性编译器：将结构化 `EtlPlan` 渲染为 SeaTunnel HOCON |
| `api/app/services/gate.py` & `query_schema.py` | 确定性静态门禁检查（含多表 JDBC `query` 的 `sqlglot` AST 虚拟 Schema 校验） |

#### 2. 状态机拓扑与六大核心环节

```mermaid
flowchart TD
    PARSE["1. parse_requirement\n理解需求 + ReAct 只读探查 (上限 6 次)"]
    Q{"需要用户澄清?"}
    CLARIFY["2. ask_clarification\ninterrupt() 存 Checkpoint 暂停"]
    MATCH["3. match_operators\nM4 受管算子注册表硬校验"]
    SUP{"算子全部受支持?"}
    UNSUP(["END: unsupported"])
    PLAN["4. generate_plan\n注入分析证据 + 四信号召回 -> EtlPlan"]
    CFG["5. generate_config\n代码确定性渲染 HOCON (不调 LLM)"]
    VERIFY["6. verify_plan_and_config\n确定性 Gate 校验 (含目标表不存在短路)"]
    PASS{"通过 / 达上限 / 短路?"}
    OK(["END: succeeded\n产出 Plan + Config + GateReport"])
    REPAIR["7. reflect_and_repair\n携带失败项局部修复 (最多 2 轮, 超时降级)"]

    PARSE --> Q
    Q -->|"是 (<10 项)"| CLARIFY
    CLARIFY -->|"POST /resume"| PARSE
    Q -->|"否"| MATCH
    MATCH --> SUP
    SUP -->|"否"| UNSUP
    SUP -->|"是"| PLAN
    PLAN --> CFG --> VERIFY --> PASS
    PASS -->|"是"| OK
    PASS -->|"否"| REPAIR --> CFG
```

逐节点看关键工程设计：

1. **`parse_requirement`（ReAct 只读探查）**：
   - 将用户需求、双端 Schema、已有澄清与前置 `analysis_evidence` 交给 `run_react_json_loop()`；
   - 体现标准 **Reason → Act → Observe → Reason** 循环：模型发现缺信息时主动调用受限只读工具（共 5 个 Tier-1 工具，上限 6 次调用且防重复调用），**绝不开放任意 Python 或写 SQL 执行权限**；
   - 若仍存在必须由人拍板的歧义（如目标表未指定），输出 `pending_questions` 进入澄清，而不是瞎猜。
2. **`ask_clarification`（中断与断点续跑）**：
   - 通过 LangGraph 原生 `interrupt({"questions": ...})` 暂停工作流，并将 `GenerationState` 持久化到 `PostgresSaver`；
   - 用户补充信息后调用 `POST /pipelines/{run_id}/resume`，通过 `graph.invoke(Command(resume=resume_value), config)` 从断点继续；
   - **刻意拆分节点设计**：LangGraph `resume` 会重跑 `interrupt` 所在节点，把 `ask_clarification` 从 `parse_requirement` 拆出后，恢复执行时只合并用户回答，避免重复浪费一次需求解析 LLM 调用。
3. **`match_operators`（受管算子注册表防幻觉）**：
   - 服务端逐一用 `get_operator(step["operator_id"])` 核对 `api/app/registry/catalog.py`，任何未注册的幻觉算子直接拦截并判 `supported=False`；
   - 体现核心 Agent 工程原则：**Prompt 负责引导模型，确定性程序负责真正裁决边界**。
4. **`generate_plan`（结构化方案 + 语义候选证据）**：
   - 若启用 Data Intelligence，先对同名同级列做确定性预锁定，再调用 `semantic_retriever.retrieve()` 获取异构列四信号候选矩阵并注入 Prompt；
   - 语义检索**只提供候选证据、不直接替代映射决策**；服务端同时强制覆盖写死 `source_datasource_id`、`target_datasource_id` 等核心边界字段，防止模型篡改。
5. **`generate_config`（职责分离的确定性渲染）**：
   - 不让 LLM 直接手写易出错的 HOCON 配置文件，而是调用 `render_seatunnel_config()` 确定性编译，凭据全部渲染为 `${SOURCE_*} / ${TARGET_*}` 占位符；
   - **职责清晰分离**：LLM 负责理解业务并产出结构化中间产物（`EtlPlan`），确定性程序负责将其编译为执行引擎配置。
6. **`verify_plan_and_config` + `reflect_and_repair`（确定性门禁与受控反思修复）**：
   - 调用 `run_gate()` 做确定性规则校验（源/目标表列存在性、类型兼容性、映射冲突、算子合规、配置约束；多表 JOIN 场景通过 `query_schema.py` 的 `sqlglot` AST 推导虚拟输出 Schema）；
   - 未通过时进入 `reflect_and_repair`，将具体失败项交给 LLM 局部修复并回到 `generate_config` 重渲染重检（最多 2 轮）；
   - **工程防超时护栏**：若目标库已探查但 `target_table` 物理不存在，直接短路跳过无意义的反思重试并提示建表；修复调用超时时降级保底保留上游方案与 Gate 警告，而不是丢弃全部上下文。

#### 3. 面试高频追问与关键边界

- **为什么选 LangGraph 而不是普通 LLM Chain？**  
  普通 Chain 适合线性流水线，而本流程同时包含：条件路由、多轮 ReAct 工具调用、人工澄清中断与持久化恢复、以及校验失败后的受限循环修复，状态图天然匹配。
- **`GenerationState` 的作用？**  
  所有节点共享的 `TypedDict`（24 个 JSON 可序列化字段），每个节点只读取所需状态并返回增量更新，既避免长参数透传，又保证可被 `PostgresSaver` 完整序列化落盘。
- **`PipelineRun` 与 LangGraph Checkpoint 的区别？**  
  `PipelineRun` 是业务表，记录本次生成的业务元信息、状态与最终产物；Checkpoint 是 LangGraph 内部执行断点。二者通过 `thread_id = str(run.id)` 一一绑定。
- **两个容易答错的边界**：
  1. `/pipelines/generate` 目前是**HTTP 请求内同步执行** LLM 调用；`PostgresSaver` 解决的是澄清中断与恢复持久化，不代表生成接口走了 Celery 异步队列。
  2. 生成阶段的 Gate 自检与正式发布冻结不同：生成成功只产出 `draft` 态 `PipelineVersion`，正式冻结必须经过 `versioning.freeze_version()`。
- **灵魂追问：「为什么不用一个 Prompt 直接让大模型生成完整 SeaTunnel 配置？」**  
  核心答五点：① 需要结构化中间产物（`EtlPlan`）支持门禁校验、审批审阅与字段血缘；② 必须通过算子注册表封杀幻觉插件；③ 配置语法、凭据占位与影子表规则应由确定性编译器保证零格式错误；④ 遇到缺信息需要 `interrupt` 澄清与断点恢复；⑤ 失败时需要确定性 Gate 驱动局部反思修复，而不是整篇重生成。

---

### P0-3：Unified Orchestrator 跨引擎业务编排

#### 1. 两个 Orchestrator 的核心区别（最易混淆点）

| 维度 | ETL LangGraph Orchestrator | Unified Orchestrator |
| --- | --- | --- |
| **源码文件** | `api/app/services/orchestrator.py` | `api/app/services/etla_orchestrator.py` |
| **职责范围** | 仅管理单次 ETL 方案生成内部流程 | 统管整个 ETLA 平台的跨引擎业务流 |
| **实现机制** | LangGraph 状态图 + Checkpoint | Python 业务服务 + PostgreSQL 11 态状态机 |
| **调度对象** | 7 个 Agent 内部节点 | Analysis Engine、ETL Engine、治理审批、异步执行与对账 |
| **形象比喻** | 负责画迁移图纸的**专项工程师** | 统筹分析、迁移、审批与验收的**项目总控经理** |

Unified Orchestrator **绝不重新实现** NL2SQL 或 LangGraph，它的核心价值是把已有引擎、人工决策门禁和异步执行串联成可追踪、防绕过的业务状态机。

#### 2. 入口模式与意图路由真相

入口在 `api/app/api/routes/orchestrator.py` → `create_and_dispatch_task()`，支持四种模式：`analysis`、`migration`、`hybrid`、`auto`。

- **面试诚实点**：`auto` 模式下的 `classify_etla_intent()` 采用**确定性关键词规则**（检测迁移类关键词如「同步/迁移/导入/写入/清洗/入仓」与分析类关键词如「统计/趋势/排名/查询/分析/汇总」，同时命中判 `hybrid`，仅命中迁移判 `migration`，否则默认 `analysis`）。这是一种轻量、可解释、零延迟且易单测的路由策略，**面试时不要夸大成「基于大模型的智能意图识别」**。

#### 3. `EtlaTask`：跨引擎总控对象

单靠 `PipelineRun` 无法描述跨引擎任务。`api/app/models/etla_task.py` 引入 `etla_tasks` 表作为顶层总控记录，通过外键关联全链路实体：

```mermaid
flowchart LR
    TASK["EtlaTask\n(跨引擎总控记录\n11 态状态机 + step_log)"]
    AQ["AnalysisSession /\nAnalysisQuery\n(前置分析证据)"]
    PR["PipelineRun\n(ETL 方案生成)"]
    PV["PipelineVersion\n(不可变冻结版本)"]
    PREP["Preparation\n(风险评估与审批单)"]
    RUN["ExecutionRun\n(真实异步执行)"]
    REC["ReconciliationReport\n(全表聚合对账报告)"]

    TASK --> AQ
    TASK --> PR
    TASK --> PV
    TASK --> PREP
    TASK --> RUN
    TASK --> REC
```

#### 4. Hybrid 五阶段真实推进逻辑

以「先分析源端订单质量，再迁移到 Doris 并对账」为例，全程**仅保留 2 次必须由人拍板的业务决策**（确认迁移需求、数据与安全双维审批），其余环节由系统自动衔接：

1. **阶段一 · 源端只读分析（`analyzing_source` → `awaiting_confirmation`）**：
   - 调用 `_execute_analysis_step()` 委托 Analysis Engine 执行只读查询（或通过 `/tasks/from-analysis` 零重跑复用已验证成功的 `AnalysisQuery`）；
   - 通过 `_build_evidence_from_query()` 提取结构化 `analysis_evidence`（问题、生成 SQL、行数、统计、摘要、脱敏列），随即**暂停在 `AWAITING_CONFIRMATION`**，绝不让 Agent 凭分析结论擅自写库。
2. **阶段二 · 用户确认与证据注入（`confirm_hybrid_migration()`）**：
   - 先调用 `_require_succeeded_pre_analysis()` 强制核验前置 `AnalysisQuery` 归属当前项目且状态为 `succeeded`（防前端篡改或绕过失败分析）；
   - 将证据封装为 `AnalysisEvidenceContext` 传给 ETL Engine（`pipelines_route.generate()`），实现**双引擎松耦合协同**；若遇澄清暂停，用户在 `/resume` 完成后自动回调续推。
3. **阶段三 · 自动门禁、版本冻结与建准备单（`_finalize_hybrid_after_generation()`）**：
   - 依次复用现有能力：`_auto_gate_and_freeze()`（静态门禁未通过直接置 `REJECTED` 且不建准备单）→ `freeze_version()`（锁定草稿并生成 SHA-256 指纹）→ `create_preparation()`（计算风险等级与五维执行预算）；
   - 推进状态到 `AWAITING_APPROVAL`，**严格保留人工双维审批，绝不自动放行**。
4. **阶段四 · 双维审批回调与原子自动 Commit（`advance_hybrid_after_approval()`）**：
   - `CHECKER_DATA` 与 `CHECKER_SECURITY` 独立审批：仅单维通过继续停在 `AWAITING_APPROVAL`；任一维度拒绝立即置 `REJECTED` 禁止 Commit；
   - 两项全部通过后，在 PostgreSQL 行锁保护下以 **`commit=False`** 调用 `commit_preparation()`，将 `ExecutionRun`、`Capability`、`OutboxEvent`、`Preparation(committed)` 与 `EtlaTask.execution_run_id` 在**单事务内原子提交**，状态进入 `EXECUTING_MIGRATION`（避免创建了执行记录却丢了任务关联，也防止并发审批重复 Commit）。
5. **阶段五 · 执行终态回调与全表聚合对账（`sync_hybrid_task_for_execution()`）**：
   - Worker 完成执行后回调同步：若 `ExecutionRun` 为 `FAILED / CANCELLED`，Hybrid 标记失败且禁止对账；若为 `SUCCEEDED`，自动触发源/目标全表只读聚合对账（`COUNT`、映射列 `NULL COUNT`、数值列 `SUM`，非数值列明确标 `unavailable` 不伪造一致），结果落入 `reconciliation_report`；
   - **关键严谨设计**：明确区分「任务执行成功」与「数据对账一致」——`EtlaTask.status == "succeeded"` 代表流程闭环完成，`reconciliation_report["consistent"]` 独立反映数据指标是否一致；
   - **重启自愈兜底**：Celery Beat 每 60s 触发 `maintenance.sweep` 调用 `recover_hybrid_tasks()`，扫描滞留非终态 Hybrid 任务并按库内真实状态补推进。

```mermaid
flowchart TD
    S0["创建 EtlaTask"] --> S1["Analysis Engine 源端只读分析"]
    S1 --> C1{"分析成功?"}
    C1 -->|"否"| F1(["FAILED · 禁绕过"])
    C1 -->|"是"| S2["AWAITING_CONFIRMATION\n(人工决策 #1: 确认迁移需求)"]
    S2 --> S3["ETL Engine 生成 Plan & Config"]
    S3 --> C2{"生成结果"}
    C2 -->|"需澄清"| S2
    C2 -->|"异常"| F2(["FAILED"])
    C2 -->|"成功"| S4["自动 Gate 校验 + 版本冻结"]
    S4 --> C3{"Gate 通过?"}
    C3 -->|"否"| R1(["REJECTED · 不建准备单"])
    C3 -->|"是"| S5["自动创建 Preparation\nAWAITING_APPROVAL (人工决策 #2)"]
    S5 --> C4{"数据 + 安全双维审批"}
    C4 -->|"单维通过"| S5
    C4 -->|"任一拒绝"| R2(["REJECTED · 禁 Commit"])
    C4 -->|"双维全过"| S6["单事务自动 Commit\n写 ExecutionRun + Outbox 并绑定 ID"]
    S6 --> S7["EXECUTING_MIGRATION\nCelery Worker + SeaTunnel 执行"]
    S7 --> C5{"ExecutionRun 成功?"}
    C5 -->|"否"| F3(["FAILED · 禁对账"])
    C5 -->|"是"| S8["RECONCILING_TARGET\n源/目标全表 COUNT/NULL/SUM 对账"]
    S8 --> S9(["SUCCEEDED\n保存 reconciliation_report"])
```

#### 5. 面试高频三连问与边界

1. **为什么不直接把所有流程都塞进一个巨大的 LangGraph？**  
   ETL LangGraph 解决的是单引擎内部方案生成；而跨引擎流转涉及多种持久化实体、长周期人工审批、权限与职责分离、异步执行及对账，放在独立的业务编排服务层能保持引擎解耦、状态清晰可恢复。
2. **如何防止绕过前置分析直接迁移？**  
   不信任前端传入的任何分析摘要；`confirm_hybrid_migration()` 必须通过 `EtlaTask.pre_analysis_query_id` 回查数据库，验证该 `AnalysisQuery` 归属同项目且状态确为 `succeeded`。
3. **`migration` 模式与 `hybrid` 模式的边界？**  
   普通 `migration` 模式生成方案后停在 `awaiting_execution`，保留原有人工冻结、审批与人工 Commit 工作流；只有 `hybrid` 模式才启用自动冻结建单、审批后自动 Commit 与全表对账闭环。

---

### P0-4：Outbox + Celery 异步执行架构

#### 1. 为什么不能在 FastAPI 请求内直接执行迁移？

数据迁移涉及建影子表、提交 SeaTunnel 作业、持续轮询进度、监督五维预算、质量分流与原子换表，耗时从数十秒到数十分钟不等。若直接在 HTTP 接口里同步跑：请求极易超时（且超时并不代表后台任务已停止）、API 重启会中断作业、缺乏独立重试/并发限流机制。因此系统把**控制面（Commit 授权）**与**数据面（Worker 异步搬运）**彻底解耦。

#### 2. 为什么中间必须有一张 PostgreSQL Outbox 表？

这是后端工程面试的经典考点。Commit 阶段需要做两件事：**向 PostgreSQL 写业务记录** + **向 Redis 投递 Celery 任务**。不用 Outbox 无论先做哪步都会出现数据与消息不一致：

- **先写库后发消息**：DB Commit 成功瞬间 API 崩溃或 Redis 抖动 → 库里留下一条 `status = pending` 的「死单」，Redis 里没消息，永远没人执行。
- **先发消息后写库**：Redis 投递成功但 DB 事务回滚 → Worker 立刻来查数据库，根本找不到这条 `ExecutionRun`。

**解决方案：Transactional Outbox Pattern（事务性发件箱）**（`api/app/services/commit.py` + `api/app/services/outbox.py`）：

在 `commit_preparation()` 中（复核双维审批有效、版本已冻结、三方 SHA-256 指纹完全一致、PDP 放行后），把全部状态变更与待投递事件放进**同一个 PostgreSQL 事务**：

1. 创建 `ExecutionRun(status=PENDING)`；
2. 签发 5 分钟一次性 Ed25519 能力令牌 `Capability`；
3. 构造完整 `ExecutionCommand` 并调用 `enqueue()` 写入 `outbox_events` 表（幂等键 `execution_run_key(run.id)`）；
4. 更新 `Preparation.status = COMMITTED`（Hybrid 模式下同事务绑定 `EtlaTask.execution_run_id`）；
5. 写入 M11 不可篡改审计记录。

**要么全部成功落盘，要么全部回滚，彻底消灭双写不一致。**

#### 3. Beat 扫描投递与异步执行时序

- **Celery Beat**（`api/app/worker/celery_app.py`）：周期触发 `outbox.dispatch`（默认 15s）调用 `dispatch_pending()`，扫描 `status == PENDING` 且 `available_at <= now` 的事件，通过 `deliver_to_queue()` 调用 `execute_run.delay(run_id)` 投递给 **Redis Broker**。
- **瘦消息设计**：发给 Redis/Celery 的参数只有 `run_id`，包含能力令牌与完整配置引用的 `ExecutionCommand` 保留在 PostgreSQL `outbox_events` 中，由 Worker 认领后回库读取，避免在消息队列中暴露大载荷与敏感上下文。

```mermaid
sequenceDiagram
    participant API as FastAPI 控制面
    participant PG as PostgreSQL
    participant BEAT as Celery Beat
    participant REDIS as Redis Broker
    participant WKR as Celery Worker
    participant ST as SeaTunnel

    API->>PG: 单事务写 ExecutionRun + Capability + OutboxEvent + Audit
    PG-->>API: Commit 成功

    BEAT->>PG: 定时扫描 PENDING OutboxEvent
    PG-->>BEAT: 返回待投递事件
    BEAT->>REDIS: execute_run.delay(run_id)
    BEAT->>PG: 标记 Outbox DISPATCHED

    REDIS->>WKR: 投递 execution.run(run_id)
    WKR->>PG: claim_run() 条件原子 UPDATE pending -> running
    PG-->>WKR: rowcount == 1 (认领成功)
    WKR->>PG: 读取 Outbox ExecutionCommand & 校验单次令牌
    WKR->>ST: submit_job_once() 提交作业 + 心跳续租 + 预算监督
    ST-->>WKR: 返回进度、度量与终态结果
    WKR->>PG: fenced_update() 写回终态、RunEvent、质量报告并触发 Hybrid 对账
```

#### 4. 重复投递与 Worker 故障的防线设计

Outbox 提供的是 **At-Least-Once（至少一次投递）** 语义——例如 Beat 已将消息发进 Redis 但在写回 `DISPATCHED` 前进程崩溃，下次扫描就会再次投递。因此消费端必须具备多层防护：

1. **防线一 · 数据库条件原子认领（`claim_run()`）**：
   ```sql
   UPDATE execution_runs
   SET status = 'running', worker_lease_owner = :worker_id, ...
   WHERE id = :run_id AND status = 'pending';
   ```
   检查 `result.rowcount != 1` 即回滚退出。即使 Redis 出现重复消息，多个 Worker 并发抢单也**绝对只有一个能认领成功**。
2. **防线二 · 外部副作用幂等台账（`run_operations`）**：
   针对向 SeaTunnel 提交作业这类不可逆外部副作用，通过 `submit_job_once()` 依赖 `(run_id, operation_key)` 唯一约束落账。若此前已提交成功则复用结果；若曾尝试过但因崩溃导致结果不明，则转入失败交由人工核查，**绝不盲目重放造成重复写入**。
3. **防线三 · Worker 租约与 Fencing + 周期巡检**：
   - `ExecutionRun` 维护 `worker_lease_owner`、`lease_expires_at`、`heartbeat_at`；
   - Worker 运行期定时续租，且任何状态更新必须走 `fenced_update()`（校验自己仍是当前租约持有者），防止「假死 Worker 复活后把已接管/已取消的任务写脏」；
   - Celery Beat 每 60s 触发 `maintenance.sweep`，回收失联过期租约、收敛异常运行，并调用 `recover_hybrid_tasks()` 补偿滞留的 Hybrid 任务。
4. **DataPlane 适配器解耦**：
   `execution.py` 通过 `DataPlane` 协议调用数据面，`get_data_plane()` 按配置切换 `SeaTunnelDataPlane` 或 `UnavailableDataPlane`，保证离线单测与核心调度逻辑不与具体引擎强耦合。

#### 5. 面试官高频深挖三个易错点

1. **Outbox ≠ Redis**：Outbox 是 PostgreSQL 里的业务事件表，解决**数据库与消息的事务一致性**；Redis 是 Celery Broker，解决**进程间异步消息分发**。
2. **Celery 不只有 Worker**：本项目同时运行 **Celery Beat**（定时驱动 `outbox.dispatch`、`maintenance.sweep`、`audit.verify`）与 **Celery Worker**（消费任务执行）；API 进程只负责往库里写 Outbox 或发消息，不直接执行作业。
3. **不要吹成数学级 Exactly-Once**：诚实表述为「事务性 Outbox 保证至少一次投递（At-Least-Once），消费端结合数据库原子认领、操作幂等台账、单次能力令牌与租约 Fencing 把重复副作用和脑裂写回降到最低」。

---

## 第三部分：四模块串联与面试通关自检

### 3.1 核心入口速查表

| 模块 | 一句话职责 | 核心入口函数 | 关键文件 |
| --- | --- | --- | --- |
| **P0-1 · Analysis Engine** | 让自然语言问数在多层安全与脱敏护栏下完成只读分析 | `run_analysis_query()`、`validate_readonly_sql()`、`execute_readonly_query()` | `api/app/services/analysis/engine.py`、`sql_guard.py`、`executor.py`、`runtime.py`、`analyzer.py` |
| **P0-2 · ETL LangGraph** | 把自然语言变成受控、可验证的迁移方案 | `build_generation_graph()` | `api/app/services/orchestrator.py` |
| **P0-3 · Unified Orchestrator** | 协调分析、迁移、审批、Commit 与全表对账 | `create_and_dispatch_task()`、`confirm_hybrid_migration()` | `api/app/services/etla_orchestrator.py` |
| **P0-4 · Outbox + Celery** | 将获批任务可靠投递、异步执行并防重放失联 | `commit_preparation()`、`dispatch_pending()`、`run_execution()` | `api/app/services/commit.py`、`outbox.py`、`execution.py` |

### 3.2 90–120 秒标准口述范本

> **面试官问**：「介绍一下你这个双引擎平台里，Agent 是如何安全地完成智能分析并走到真实数据迁移的？」

> **参考答法**：  
> 「整个平台围绕『安全可控地让 LLM 完成数据工程任务』拆成了四个核心层次。  
> **第一块是 Analysis Engine（安全型智能问数引擎）**。用户提问后，系统先复检项目权限与绑定 `MetadataProfile` 版本一致性，再由 LLM 生成只读 SQL。SQL 绝不直接跑，必须先过 `sqlglot` 的 L1–L4 AST 安全网关——拦截多语句、写操作、危险函数、系统表和越权表，并在 AST 层强制注入或收紧 `LIMIT` 后重渲染剥离注释；执行时强制使用与主凭据隔离的独立只读账号，先做 `EXPLAIN` 预检，再按 PG/MySQL/Doris/SQLite 分方言开启只读事务与超时保护且结束后强制回滚；普通数据库报错最多触发两轮 SQL 纠错，但安全拦截和权限不足绝不重试。结果返回前通过 AST 投影血缘和全量兜底对 L3/L4 敏感列动态脱敏，最后由 Python 确定性计算统计指标与 `ChartSpec`，并经线程安全 SSE 推送。  
> **第二块是 ETL Agent 方案生成工作流**。我用 LangGraph 编排了需求解析、ReAct 只读 Schema 探查、澄清中断、受管算子匹配和 Plan 生成；遇到缺信息用 `interrupt` 加 `PostgresSaver` 持久化断点，用户补充后从断点续跑。拿到结构化 Plan 后由程序确定性渲染 SeaTunnel HOCON，再过静态 Gate 门禁，不通过则最多触发两轮局部反思修复。  
> **第三块是 Unified Orchestrator 跨引擎业务编排**。以 Hybrid 模式为例，先调用 Analysis Engine 对源库做只读分析并沉淀结构化证据，暂停等用户确认需求后把证据注入 ETL 规划；方案生成后自动跑门禁、冻结不可变版本并生成准备单，等数据与安全双维审批全过后在单事务内自动 Commit；执行成功后自动做源/目标全表聚合对账，并把『执行成功』和『数据一致』分开记录。  
> **第四块是 Outbox + Celery 异步可靠执行**。Commit 阶段采用事务性 Outbox，把 `ExecutionRun`、一次性 Ed25519 能力令牌和待投递事件写进同一个 PostgreSQL 事务；Celery Beat 定时扫描 Outbox 投递 `run_id` 到 Redis，Worker 通过数据库条件更新原子认领任务，再用 `run_operations` 幂等台账、租约心跳 Fencing 和 `DataPlane` 适配器驱动 SeaTunnel 写入影子表并在质量校验后原子发布。」

### 3.3 代码级考前自检清单

面试前，对着下面 **4 个核心入口** 逐一问自己 **6 个问题**，全部能脱口而出即达到稳过水准：

- **必看入口**：
  1. [engine.py](../api/app/services/analysis/engine.py) → `run_analysis_query()` 与 [sql_guard.py](../api/app/services/analysis/sql_guard.py) → `validate_readonly_sql()` / [executor.py](../api/app/services/analysis/executor.py) → `execute_readonly_query()`
  2. [orchestrator.py](../api/app/services/orchestrator.py) → `build_generation_graph()`
  3. [etla_orchestrator.py](../api/app/services/etla_orchestrator.py) → `confirm_hybrid_migration()` & `advance_hybrid_after_approval()`
  4. [commit.py](../api/app/services/commit.py) → `commit_preparation()` 与 [execution.py](../api/app/services/execution.py) → `run_execution()`
- **每条链路自检六问**：
  1. 输入数据从哪里来，边界上做了哪些权限、Profile 版本与状态校验？
  2. 中间状态载体是什么，如何在节点、阶段或后台线程之间传递？
  3. 调用了哪些核心服务，为什么职责要这么切分（如 `runtime.py` 下沉、确定性统计与配置渲染分离）？
  4. 哪些记录写入了 PostgreSQL，哪些必须在同一事务内提交（以及只读查询为何必须强制回滚）？
  5. 发生安全拦截、模型超时、SQL 报错、门禁失败、并发审批、重复投递或进程崩溃时怎么兜底？
  6. 为什么不采用更简单的写法（如正则校验 SQL、把统计交给 LLM、SSE 跨线程共享请求 Session、单 Prompt 直出配置、单状态图包办一切、接口里直接写库再 `.delay()`）？
