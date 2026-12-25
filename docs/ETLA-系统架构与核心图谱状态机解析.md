# ETLA-Agent 系统架构与核心 Graph / 状态机深度解析

> **代码基准**：`main` 分支最新代码（commit `bcc6625`，Alembic 单头 `b8d4e6f2a537`）  
> **文档说明**：基于仓库实际源码逐行核实，完整拆解五层系统架构、控制面与异步数据面边界、以及项目内全部核心 Graph / 状态机与 ReAct Agent 闭环。为保证阅读清晰度，所有 Mermaid 图均控制单图节点规模与横向宽度，复杂细节同步落入对应文字与表格。

---

## 一、系统架构全景

### 1.1 五层逻辑架构总览

```mermaid
flowchart TB
    L1["1. 前端展示层 · Vue 3 + TypeScript\nAnalysis / Studio / Versions / Approvals / Runs / Audit"]
    L2["2. API 接入层 · FastAPI (/api/v1)\nJWT 鉴权 · 5 角色 RBAC · 线程安全 SSE"]

    subgraph L3["3. 核心业务层 · api/app/services/"]
        UORC["Unified Orchestrator\n跨引擎编排\n(etla_orchestrator.py)"]
        ANA["Analysis Engine\n只读问数与图表"]
        ETL["ETL Engine\nLangGraph 规划与治理"]
        REC["Recovery Agent\n故障只读诊断"]
        DI["Data Intelligence（共享数据认知底座）\nMetadataProfile + SemanticOverlay + 分引擎 Qdrant/ES"]
        UORC --> ANA
        UORC --> ETL
        ANA --> DI
        ETL --> DI
        REC --> DI
    end

    L4["4. 异步执行层 · api/app/worker/ + execution.py\nOutbox · Celery Beat/Worker · 租约 Fencing · SeaTunnel"]
    L5["5. 基础设施层\nPostgreSQL (22 表) · Redis · Vault\nQdrant · Elasticsearch · Source/Target DB"]

    L1 --> L2 --> L3 --> L4 --> L5
```

### 1.2 组件级调用与数据流（拆分为 3 张窄幅独立视图）

> 为避免把路由、服务协作、存储和异步任务挤在一张超宽图里导致字体缩小，以下按**控制面路由边界 → 跨引擎内部协作 → 异步数据面闭环**三张独立视图展开。

#### 图 1.2A：控制面入口路由与存储边界

```mermaid
flowchart LR
    subgraph API["FastAPI 路由 (/api/v1)"]
        R_DS["datasources.py\n数据源 / 元数据"]
        R_ANA["analysis.py\n问数会话 / SSE"]
        R_ORC["orchestrator.py\n统一任务编排"]
        R_PIP["pipelines.py\n方案生成 / 恢复"]
        R_GOV["versions / approvals\ncommits / runs"]
    end

    subgraph SVC["主控服务"]
        DI["Data Intelligence\nsemantic/"]
        ANA["Analysis Engine\nanalysis/"]
        ORCH["Unified Orchestrator\netla_orchestrator.py"]
        LG["ETL LangGraph\norchestrator.py"]
        GOV["治理内核\nversioning / approval\ncommit / pdp"]
    end

    subgraph STORE["数据与索引存储"]
        SEM[("Qdrant & ES\n按引擎分库\n_mysql/_pg/_doris")]
        RO_DB[("Source / Target DB\n独立只读账号")]
        PG[("PostgreSQL\n22 业务表 / 审计链\nLangGraph Checkpoint")]
    end

    R_DS --> DI
    R_ANA --> ANA
    R_ORC --> ORCH
    R_PIP --> LG
    R_GOV --> GOV

    DI -.->|"backend=http"| SEM
    ANA --> RO_DB
    ANA --> PG
    ORCH --> PG
    LG --> PG
    GOV --> PG
```

#### 图 1.2B：控制面跨引擎内部协作与回调链路

```mermaid
flowchart TD
    ORCH["Unified Orchestrator\netla_orchestrator.py"]
    ANA["Analysis Engine\nruntime + engine + sql_guard"]
    LG["ETL LangGraph\npipelines.py + orchestrator.py"]
    GOV["治理内核\nversioning / approval / commit"]
    GATE["Gate & Renderer\ngate.py + config_renderer.py"]
    DI["Data Intelligence\n四信号召回 + 元数据上下文"]

    ORCH -->|"源端分析 / 全表对账"| ANA
    ORCH -->|"确认迁移触发规划"| LG
    ORCH -->|"自动冻结 / 建准备单 / Commit"| GOV

    LG -.->|"澄清 /resume 后回调"| ORCH
    GOV -.->|"双维审批后回调"| ORCH

    LG -->|"渲染与静态门禁"| GATE
    LG -->|"异构列召回"| DI
    ANA -->|"只读元数据上下文"| DI
```

#### 图 1.2C：异步数据面执行、租约守护与自动对账闭环

```mermaid
flowchart TD
    CMT["commit_preparation()\n双维复核 + 三方指纹 + PDP\n签发 5 分钟 Ed25519 能力令牌"]
    PG_TX[("PostgreSQL 单事务落库\nExecutionRun + OutboxEvent + Capability\n+ Audit + 绑定 EtlaTask.execution_run_id")]

    BEAT["Celery Beat (单实例)\noutbox.dispatch (15s)\nmaintenance.sweep (60s)"]
    REDIS[("Redis Broker")]
    WKR["Celery Worker (-P solo)\nexecution.run -> run_execution()"]

    TB["ToolBroker + 租约心跳\n单次令牌校验 + 五维预算监督"]
    ST["Apache SeaTunnel 2.3.13\nJdbc Source -> Sql -> Doris Sink"]
    DB_IO[("Source DB ==> Target Shadow Table\n质量校验通过后原子 REPLACE Swap")]

    SYNC["终态回调 sync_hybrid_task_for_execution()\nSUCCEEDED -> 自动全表聚合对账\nFAILED/CANCELLED -> 标失败且禁对账"]
    SWEEP["重启补偿 recover_hybrid_tasks()\n扫描滞留审批 / 执行 / 对账任务"]

    CMT --> PG_TX
    PG_TX -->|"15s 扫描待发"| BEAT
    BEAT -->|"投递 execution.run"| REDIS
    REDIS --> WKR
    WKR -->|"原子认领 pending->running"| TB
    TB --> ST --> DB_IO
    DB_IO -->|"终态写回 & 审计"| SYNC
    BEAT -.->|"60s 重启兜底"| SWEEP
```

### 1.3 两个 Orchestrator 的职责边界

| 模块 | 文件路径 | 核心职责 | 持久化载体 |
| --- | --- | --- | --- |
| **Unified Orchestrator** | [etla_orchestrator.py](file:///C:/Users/zzx/Desktop/11/ETL-Agent/api/app/services/etla_orchestrator.py) | 跨 Analysis 与 ETL 双引擎的业务总控：意图分流、复用分析证据、自动串联冻结/建准备单/审批后 Commit/执行同步/全表对账、重启补偿 | `etla_tasks` 表（11 态状态机） |
| **ETL LangGraph 状态机** | [orchestrator.py](file:///C:/Users/zzx/Desktop/11/ETL-Agent/api/app/services/orchestrator.py) | 仅负责单次 ETL 方案生成内部流程：ReAct 探查 → 澄清中断 → 算子注册表匹配 → Plan 生成 → HOCON 渲染 → 门禁自检反思 | `pipeline_runs` 表 + LangGraph `PostgresSaver` Checkpoint 表 |

### 1.4 同步与异步执行边界

| 执行模型 | 真实实现机制 | 覆盖业务 |
| --- | --- | --- |
| **HTTP 请求内同步执行** | FastAPI `def` 路由（Starlette 线程池） | 数据源探查与语义建索引、`POST /pipelines/generate` & `/resume`（LangGraph 状态机）、`POST /analysis/sessions/{id}/query`、Unified Orchestrator 全部调度接口（创建、确认、冻结建准备单、审批自动 Commit、手动对账）。 |
| **请求级后台线程流（SSE）** | `threading.Thread` + `queue.Queue` + 线程独立 `SessionLocal()` | `POST /analysis/sessions/{id}/query/stream` 实时推送各阶段帧，流结束自动释放线程、Session 与只读引擎（**不走 Celery**）。 |
| **Celery 后台异步任务** | `api/app/worker/celery_app.py` + `tasks.py` | 全库仅 4 条任务：`outbox.dispatch`（15s）、`execution.run`（消费执行 SeaTunnel 并自动触发 Hybrid 对账）、`maintenance.sweep`（60s 租约回收 + Hybrid 重启补偿）、`audit.verify`（300s 证据链巡检）。 |

---

## 二、核心 Graph 1：ETL 方案生成 LangGraph 状态机

源码位置：[api/app/services/orchestrator.py](file:///C:/Users/zzx/Desktop/11/ETL-Agent/api/app/services/orchestrator.py)（`build_generation_graph()`，共 **7 个节点 + 3 条条件边 + 2 个闭环**）。

### 2.1 完整 LangGraph 拓扑图

```mermaid
flowchart TD
    S(["START"]) --> PARSE["1. parse_requirement\n内嵌 ReAct 只读探查 (上限 6 次工具)"]

    PARSE --> R_PARSE{"route_after_parse()\n存在待澄清问题?"}
    R_PARSE -->|"clarify (且已收集 < 10 项)"| CLARIFY["2. ask_clarification\nLangGraph 原生 interrupt()\n保存 Checkpoint 并暂停"]
    CLARIFY -->|"POST /resume\n合并 answers"| PARSE

    R_PARSE -->|"match"| MATCH["3. match_operators\nM4 注册表选算子 + 防幻觉校验"]
    MATCH --> R_MATCH{"route_after_match()\nsupported?"}
    R_MATCH -->|"stop"| E_UNSUP(["END: unsupported"])

    R_MATCH -->|"continue"| PLAN["4. generate_plan\nData Intelligence 四信号召回\n+ 注入澄清与分析证据"]
    PLAN --> CFG["5. generate_config\n确定性渲染 HOCON\n(不调用 LLM)"]
    CFG --> VERIFY["6. verify_plan_and_config\nM5 静态门禁 + 多表 AST 校验"]

    VERIFY --> R_VER{"route_after_verify()\n结果判定"}
    R_VER -->|"通过 / 达上限 /\n目标表不存在短路"| E_OK(["END: succeeded\n产出 Plan + Config + GateReport"])
    R_VER -->|"未通过且 attempts < 2"| REPAIR["7. reflect_and_repair\nLLM 局部修复\n(超时降级保留原方案)"]
    REPAIR --> CFG
    VERIFY -.->|"达上限仍有 render_error\n抛 ModelOutputInvalid"| E_FAIL(["异常收敛: failed"])
```

### 2.2 逐节点逻辑与边界核实

| 节点 / 路由 | 核心行为 | 关键护栏与约束 |
| --- | --- | --- |
| `parse_requirement` | 拼接 `requirement` + 双端 `MetadataProfile` + `clarifications` + `analysis_evidence_text`，调用 `run_react_json_loop()` 解析源/目标表与字段 | 内嵌 5 个只读工具（`list_tables`、`describe_table`、`check_type_compatibility`、`lookup_operator_detail`、`query_dialect_skill`），最多 6 次调用并防重复调用；不引导新建目标表；已达 10 项澄清上限时清空 `pending_questions` 强制收敛 |
| `ask_clarification` | 调用 `interrupt({"questions": ...})`，恢复时合并用户答案到 `clarifications` | 刻意与 `parse_requirement` 拆分：LangGraph `resume` 会重跑 `interrupt` 所在节点，拆开后恢复零重复 LLM 调用 |
| `match_operators` | 注入完整 M4 算子清单 + `analysis_evidence_text` + `clarifications`，输出 `steps` | 服务端逐一查 `get_operator(operator_id)`，任何未注册算子直接拦截并判 `supported=False` |
| `generate_plan` | 若启用 `semantic_retriever` 且源/目标表均命中物理表，先锁定同名同级列，再对异构列执行四信号召回；注入 `clarifications` + `analysis_evidence` + 候选矩阵生成 `EtlPlan` | `source_datasource_id`、`target_datasource_id`、`quality_rules=[]` 由服务端强制覆盖写死，模型无法篡改 |
| `generate_config` | 调用 `render_seatunnel_config()` 确定性生成 SeaTunnel HOCON | 纯确定性渲染，凭据全用 `${SOURCE_*}` / `${TARGET_*}` 占位，渲染失败写入 `render_error` 交给下一节点 |
| `verify_plan_and_config` | 调用 M5 确定性静态门禁 `run_gate()`（含多表 JDBC `query` 的 `sqlglot` AST 虚拟 Schema 推导） | **短路 1**：目标库已探查但 `plan.target_table` 不存在 → 跳过反思修复（防超时），附带现有表列表和建表提示；**硬失败**：达修复上限后仍有 `render_error` → 抛 `ModelOutputInvalid` 收敛为 `failed` |
| `reflect_and_repair` | 携带 `failed_checks` 调 LLM 做最多 2 轮局部修复，回到 `generate_config` 重渲染重检 | 再次校验算子注册表防幻觉；捕获 `AppError`（含 `ModelTimeout` / `ModelUnavailable`）时**降级保底**保留上游方案并置 `repair_attempts = max` |

### 2.3 `GenerationState` 共享状态与断点持久化

- **24 个 JSON 可序列化字段**：稳定输入（`run_id`、`requirement`、`source/target_datasource_id`）、双端上下文（`source/target_context`、`source/target_meta`）、需求澄清（`clarifications`、`parsed`、`pending_questions`）、算子匹配（`supported`、`steps`、`unsupported_reason`）、产物（`plan`、`config`、`warnings`）、自检与可观测（`render_error`、`gate_report`、`repair_attempts`、`repair_history`、`tool_trace`）、跨引擎上下文（`analysis_evidence_text`、`semantic_retrieval_used`、`semantic_candidate_count`）。
- **断点存储**：生产使用 `PostgresSaver` 单例连接池（`autocommit=True, row_factory=dict_row`，`thread_id = str(run.id)`）；单测使用 `InMemorySaver`。

---

## 三、核心 Graph 2：Unified Orchestrator 跨引擎状态机

源码位置：[api/app/models/etla_task.py](file:///C:/Users/zzx/Desktop/11/ETL-Agent/api/app/models/etla_task.py)、[api/app/services/etla_orchestrator.py](file:///C:/Users/zzx/Desktop/11/ETL-Agent/api/app/services/etla_orchestrator.py)、[api/app/api/routes/orchestrator.py](file:///C:/Users/zzx/Desktop/11/ETL-Agent/api/app/api/routes/orchestrator.py)。

### 3.1 `EtlaTaskStatus` 11 态状态流转图

```mermaid
stateDiagram-v2
    [*] --> created: 创建任务
    [*] --> awaiting_confirmation: 复用成功分析

    created --> analyzing_source: analysis / hybrid
    created --> planning_migration: migration

    analyzing_source --> succeeded: analysis 成功
    analyzing_source --> awaiting_confirmation: hybrid 分析成功
    analyzing_source --> failed: 分析失败/拦截

    planning_migration --> awaiting_execution: migration 完成
    planning_migration --> awaiting_confirmation: 需澄清中断
    planning_migration --> awaiting_approval: 自动冻结+建单
    planning_migration --> rejected: Gate 未通过
    planning_migration --> failed: 规划异常

    awaiting_confirmation --> planning_migration: 确认迁移
    awaiting_confirmation --> awaiting_approval: resume 自动冻结
    rejected --> planning_migration: 修改后重确认

    awaiting_approval --> awaiting_approval: 单维通过
    awaiting_approval --> rejected: 任一拒绝
    awaiting_approval --> failed: 过期 / Commit 异常
    awaiting_approval --> executing_migration: 双维全过 Commit

    executing_migration --> failed: 执行失败/取消
    executing_migration --> reconciling_target: 执行成功

    reconciling_target --> succeeded: 对账完成
    reconciling_target --> failed: 对账异常

    failed --> planning_migration: retry 规划
    failed --> executing_migration: retry/sweep Commit
    failed --> reconciling_target: retry/sweep 对账
```

| 状态 | 含义与关键门禁约束 |
| --- | --- |
| `analyzing_source` | 执行源端只读问数；失败或被 SQL 网关拦截后直接落 `failed`，**严禁绕过进入迁移规划** |
| `awaiting_confirmation` | 源端分析成功（或 `from-analysis` 复用已校验查询）等待人工确认，或 LangGraph 触发澄清中断 |
| `planning_migration` | `migration` 模式下生成完停在 `awaiting_execution`（保留人工治理）；`hybrid` 模式下自动完成 Gate 冻结 + 建准备单进 `awaiting_approval` |
| `rejected` | Gate 未通过（不建准备单）或双维审批任一拒绝（禁止 Commit）；允许用户调整需求后重新确认 |
| `awaiting_approval` | 等待 `CHECKER_DATA` 与 `CHECKER_SECURITY` 独立审批；仅双维全过才原子自动 Commit 并绑定 `execution_run_id` |
| `executing_migration` | SeaTunnel 异步执行中；仅 `ExecutionRun == SUCCEEDED` 可进对账，`FAILED/CANCELLED` 落 `failed` |
| `reconciling_target` / `succeeded` | 全表只读聚合对账；`status == succeeded` 表示流程闭环，`reconciliation_report.consistent` 单独表示数据是否一致 |

### 3.2 Hybrid 全链路自动协调时序图

整个 Hybrid 链路仅保留 **2 处人类业务决策**（确认迁移需求、数据与安全双维人工审批），其余全部自动衔接：

```mermaid
sequenceDiagram
    actor User as 工程师 (MAKER)
    actor Checkers as 审批人 (DATA/SEC)
    participant ORC as Unified Orchestrator
    participant ANA as Analysis Engine
    participant ETL as ETL Engine & Gov
    participant WKR as Worker & SeaTunnel

    User->>ANA: 1. 源端只读问数 (NL2SQL)
    ANA-->>User: 返回已验证 AnalysisQuery (succeeded)

    User->>ORC: 2. POST /orchestrator/tasks/from-analysis
    ORC-->>User: 创建 EtlaTask (awaiting_confirmation，零重跑复用)

    User->>ORC: 3. 确认迁移需求 [人工决策 #1]
    ORC->>ETL: 生成 Plan -> 自动 Gate 冻结 -> 自动建 Preparation
    Note over ORC,ETL: 若遇澄清，/resume 成功后自动回调补完冻结与准备单
    ORC-->>User: 状态 -> awaiting_approval (返回 version_id / preparation_id)

    Checkers->>ETL: 4. 双维独立审批 [人工决策 #2]
    ETL->>ORC: 回调 advance_hybrid_after_approval()
    Note over ORC,ETL: 单维等待 / 任一拒绝置 rejected / 双维全过原子 Commit
    ORC->>ETL: commit_preparation(..., commit=False) + 同事务绑定 execution_run_id
    ORC-->>User: 状态 -> executing_migration

    WKR->>WKR: Beat 投递 Outbox -> Worker 认领 -> SeaTunnel 影子表 Swap
    WKR->>ORC: 终态回调 sync_hybrid_task_for_execution(run_id)
    ORC->>ANA: _run_full_table_reconciliation() (源/目标全表 COUNT/NULL/SUM)
    ORC-->>User: 状态 -> succeeded + 产出 reconciliation_report (Studio 自动轮询展示)
```

### 3.3 并发、幂等与重启补偿要点

1. **原子绑定防丢关联**：`advance_hybrid_after_approval()` 以 `commit=False` 调用 `commit_preparation()`，将 `ExecutionRun`、`Capability`、`OutboxEvent`、`Preparation.status = COMMITTED` 与 `EtlaTask.execution_run_id` 在**单事务**内原子提交。
2. **行锁防重复 Commit**：PostgreSQL 下对 `EtlaTask` 与 `Preparation` 执行 `SELECT ... FOR UPDATE`，并校验 `ExecutionRun.preparation_id` 无既有记录，确保双维并发审批或重试绝不产生重复执行。
3. **重启自愈补偿**：`maintenance.sweep`（每 60s）调用 `recover_hybrid_tasks(db)`，扫描滞留非终态 Hybrid 任务，按数据库真实 `Preparation` / `ExecutionRun` 状态自动补推进。
4. **普通 ETL 零侵入**：未关联 Hybrid `EtlaTask` 的准备单在双维审批后停在 `approved`，保持操作员人工 `POST /commits` 行为不变。

---

## 四、核心 Graph 3：Analysis Engine 受控只读问数流

源码位置：[routes/analysis.py](file:///C:/Users/zzx/Desktop/11/ETL-Agent/api/app/api/routes/analysis.py)、[services/analysis/](file:///C:/Users/zzx/Desktop/11/ETL-Agent/api/app/services/analysis)（`runtime.py`、`engine.py`、`sql_guard.py`、`executor.py`、`analyzer.py`）。

```mermaid
flowchart TD
    REQ["POST /analysis/sessions/{id}/query/stream\n主线程：JWT + 项目权限 + 上下文重验"]
    REQ --> PRE["校验 Profile 有效 + 非空白名单\n校验独立只读账号 != 主写账号 (fail-closed)"]
    PRE --> TH["启动后台线程 + 独立 SessionLocal()\n不跨线程共享 Session，queue.Queue 推 SSE"]

    TH --> GEN["LLM 生成只读 SELECT SQL"]
    GEN --> GUARD{"sqlglot AST 安全网关 (L1-L4)\n单语句 / 禁 DDL·DML / 白名单 / LIMIT"}

    GUARD -->|"拦截"| BLK["blocked (0 轮纠错)\n写 analysis.blocked 审计"]
    GUARD -->|"通过"| DB["L5 EXPLAIN + L6 分方言只读/超时\n显式事务执行 + finally rollback"]

    DB -->|"SQLAlchemy 报错"| ERR{"权限不足 或\nattempts >= 2?"}
    ERR -->|"是"| FAIL["failed + 审计\n(权限不足 0 轮快速失败)"]
    ERR -->|"否"| FIX["LLM 反思纠错 SQL"] --> GUARD

    DB -->|"执行成功"| MASK["mask_result_rows()\nAST 投影血缘 + 全量行动态脱敏"]
    MASK --> STAT["analyzer.py 确定性统计\n+ ChartSpec (kpi/bar/line/pie/table)"]
    STAT --> END_OK["落库 AnalysisQuery + 审计\nfinally 释放 Session 与只读引擎"]
```

---

## 五、核心 Graph 4：Data Intelligence 语义管线与多表 JDBC AST

源码位置：[api/app/services/semantic/](file:///C:/Users/zzx/Desktop/11/ETL-Agent/api/app/services/semantic) 与 [api/app/services/query_schema.py](file:///C:/Users/zzx/Desktop/11/ETL-Agent/api/app/services/query_schema.py)。

### 5.1 分引擎语义写入与四信号检索流

#### 图 5.1A：索引写入链路（`POST /profile` · `PUT /semantic-overlay` · 冷启动补索引）

```mermaid
flowchart TD
    MP["MetadataProfile\n(物理真值)"] --> MERGE["merge_profile_with_overlay()\n合并注释/别名；L3/L4 硬拦截禁提枚举"]
    OV["SemanticOverlay\n(人工业务词典)"] --> MERGE
    MERGE --> DOC["UnifiedColumnDoc\n展开多 Facet: name / description / alias"]
    DOC --> EMB["EmbeddingClient\n本地 bge-m3 ONNX (1024d)"]
    EMB --> Q_W[("Qdrant 按引擎分集合\netl_columns_v1_mysql / _postgresql / _doris\n含四维键 + datasource_name")]
    DOC -->|"仅 L1/L2 低基数枚举"| ES_W[("ES 按引擎分索引\netl_value_catalog_v1_mysql / _postgresql / _doris\n含四维键 + datasource_name")]
```

#### 图 5.1B：四信号检索链路（LangGraph `generate_plan` 节点）

```mermaid
flowchart TD
    SRC["源表 UnifiedColumnDoc"] --> LOCK{"同名 + 类型兼容\n+ 敏感级一致?"}
    LOCK -->|"是"| EX["确定性锁定\n(跳过向量召回)"]
    LOCK -->|"否 (异构列)"| RETR["MappingCandidateRetriever.retrieve()\n轻量熔断器 (连续 3 次失败冷却 60s)"]

    SIG["四路融合打分\n1. Qdrant 语义向量  2. ES L1/L2 值域重合\n3. 词法相似度       4. 类型兼容性"] -.-> RETR

    EX --> MAT["MappingCandidateMatrix\n仅作候选证据注入 Plan Prompt"]
    RETR --> MAT
```

### 5.2 多表 JOIN / 聚合直写目标表机制（`query_schema.py`）

- **静态门禁期**（[gate.py#L276-L372](file:///C:/Users/zzx/Desktop/11/ETL-Agent/api/app/services/gate.py#L276-L372) → [query_schema.py#L96-L246](file:///C:/Users/zzx/Desktop/11/ETL-Agent/api/app/services/query_schema.py#L96-L246)）：
  - `extract_jdbc_query_schema(query, source)` 先调 `validate_readonly_sql()` 校验只读单语句及所有引用表在源端白名单内；
  - 建立表别名映射并遍历 `SELECT` 投影：禁止多表 `SELECT *` 与无别名聚合，递归校验每个 `exp.Column` 均存在于源端 `MetadataProfile`；
  - 推导输出列类型（`COUNT→BIGINT`、`SUM` 继承数值族、`AVG→DOUBLE`、`MIN/MAX`/普通列继承原类型）与最高敏感级，产出与 `EndpointContext.column_map()` 同构的虚拟 Schema 供门禁校验。
- **Hybrid 自动对账期**（[etla_orchestrator.py#L229-L380](file:///C:/Users/zzx/Desktop/11/ETL-Agent/api/app/services/etla_orchestrator.py#L229-L380)）：
  - 源端自动采用只读子查询 `FROM (<jdbc_query>) AS __reconcile_src LIMIT 1` 执行 `COUNT` / `NULL COUNT` / 数值列 `SUM`，仍走 `sqlglot` 安全网关与独立只读账号。

---

## 六、辅助 Agent 闭环：故障诊断与恢复提案 Agent

源码位置：[api/app/services/recovery_agent.py](file:///C:/Users/zzx/Desktop/11/ETL-Agent/api/app/services/recovery_agent.py)（路由 `POST /runs/{id}/diagnose` 与 `POST /runs/{id}/recovery-proposals/{proposal_id}/apply`）。

```mermaid
flowchart TD
    TRIG["POST /runs/{id}/diagnose\n(仅允许 FAILED / CANCELLED 运行)"] --> CTX["还原冻结版本与历史 Profile 上下文\n装配 8 个 Tier 1 只读工具\n(3 运行诊断 + 5 Schema 发现)"]
    CTX --> LOOP["run_react_json_loop() (上限 6 次调用)\n读取运行事件、质量拒绝分布与冻结方案"]
    LOOP --> PROP["输出 RecoveryProposal\n8 类根因 + 证据 + 建议动作"]
    PROP --> CHK{"根因属于可补丁 3 类?\ntype_mismatch / mapping_error / operator_config"}
    CHK -->|"否"| ADV["剥离 plan_patch，仅输出文字排查建议"]
    CHK -->|"是"| PGATE["合并 PlanPatch -> 渲染 HOCON\n-> run_gate() 静态门禁预检"]
    ADV & PGATE --> SAVE["写入 run_events (run.diagnosed) 冻结留档"]
    SAVE --> APPLY["人工采纳 POST .../apply\n创建新草稿 PipelineVersion\n(原冻结版本不可变，新草稿须重走冻结审批)"]
```

---

## 七、安全内核与持久化数据模型总览

### 7.1 六道纵深防御矩阵

| 阶段 | 核心机制 | 代码位置 | 拦住什么风险 |
| --- | --- | --- | --- |
| 1. 认证与权限 | JWT + 项目成员隔离 + 5 角色 RBAC（`maker` / `checker_data` / `checker_security` / `operator` / `auditor`） | [deps.py](file:///C:/Users/zzx/Desktop/11/ETL-Agent/api/app/api/deps.py) | 越权访问、跨项目操作、越角色审批或提交 |
| 2. 静态门禁与不可变版本 | 5 项确定性门禁 + 多表 AST 虚拟 Schema + SHA-256 规范化内容指纹 + 冻结后禁写 | [gate.py](file:///C:/Users/zzx/Desktop/11/ETL-Agent/api/app/services/gate.py)、[versioning.py](file:///C:/Users/zzx/Desktop/11/ETL-Agent/api/app/services/versioning.py) | 模型幻觉算子/字段、审批后偷偷篡改配置 |
| 3. 职责分离双维审批 | `CHECKER_DATA` + `CHECKER_SECURITY` 独立槽位；硬拦截自批、一人占两槽、超时审批 | [approval.py](file:///C:/Users/zzx/Desktop/11/ETL-Agent/api/app/services/approval.py) | 单人闭环放行高危迁移 |
| 4. 三方指纹 + PDP + 单次能力令牌 | Commit 重算 SHA-256 + PDP 准入 + 签发 5 分钟 Ed25519 单次 `Capability` | [commit.py](file:///C:/Users/zzx/Desktop/11/ETL-Agent/api/app/services/commit.py)、[pdp.py](file:///C:/Users/zzx/Desktop/11/ETL-Agent/api/app/services/pdp.py)、[capability.py](file:///C:/Users/zzx/Desktop/11/ETL-Agent/api/app/services/capability.py) | 令牌重放、审批错配制品、证据链受损继续放行 |
| 5. 执行安全与预算监督 | 事务性 Outbox + Worker 原子租约 Fencing + 五维预算硬中断 + 影子表原子 Swap 与回滚 | [execution.py](file:///C:/Users/zzx/Desktop/11/ETL-Agent/api/app/services/execution.py)、[seatunnel.py](file:///C:/Users/zzx/Desktop/11/ETL-Agent/api/app/services/seatunnel.py)、[lease.py](file:///C:/Users/zzx/Desktop/11/ETL-Agent/api/app/services/lease.py)、[budget.py](file:///C:/Users/zzx/Desktop/11/ETL-Agent/api/app/services/budget.py) | 重复提交、脑裂写回、大数据失控、污染正式表 |
| 6. 不可篡改审计账本 | 逐条 SHA-256 哈希链 + 周期 Ed25519 签名检查点 + 启动/定时巡检 | [audit.py](file:///C:/Users/zzx/Desktop/11/ETL-Agent/api/app/services/audit.py)、[audit_verifier.py](file:///C:/Users/zzx/Desktop/11/ETL-Agent/api/app/services/audit_verifier.py) | 事后篡改审批、执行或分析审计证据 |

### 7.2 核心持久化数据模型（全库 22 张表）

- **身份与租户（3 张）**：`users`、`projects`、`memberships`
- **数据源与元数据（2 张）**：`datasources`（写凭据 + 独立只读凭据引用）、`metadata_profiles`
- **Analysis Engine（2 张）**：`analysis_sessions`（强制绑定 `profile_id`）、`analysis_queries`
- **ETL 规划与不可变版本（2 张）**：`pipeline_runs`、`pipeline_versions`
- **治理与授权（3 张）**：`preparations`、`approvals`、`capabilities`
- **受管执行与质量（5 张）**：`execution_runs`、`run_events`、`run_operations`、`outbox_events`、`quality_reports`
- **Unified Orchestrator（1 张）**：`etla_tasks`（通过 `analysis_session_id`、`pre_analysis_query_id`、`post_analysis_query_id`、`pipeline_run_id`、`pipeline_version_id`、`preparation_id`、`execution_run_id` 串联双引擎全链路）
- **审计与评测（4 张）**：`audit_records`、`audit_chain_heads`、`audit_verifications`、`benchmark_runs`
- **LangGraph 独立表**：由 `PostgresSaver.setup()` 自动维护（不走 Alembic），保存每个 `PipelineRun` 的断点快照。
