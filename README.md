# ETLA-Agent v2.0 — 双引擎数据集成与智能分析平台

> **ETLA = Extract · Transform · Load · Analysis**
> 本文档完全基于仓库当前实际代码梳理，既是项目总览，也是一份可直接对照源码阅读的**架构与业务流程说明书**。

---

## 1. 项目介绍

### 1.1 ETLA 含义与项目定位

**ETLA-Agent** 是一个面向 **Agent 应用工程** 的全栈双引擎数据集成与智能分析方案，提供从自然语言问数、受控数据迁移、双维治理审批到迁移后全表对账的完整工程闭环。

它试图解决数据工程中一个常见痛点：**「先看清数据，再安全搬运数据，最后验证搬运结果」**。传统 ETL 工具只管数据搬运，独立 NL2SQL 工具只管查数，二者割裂。ETLA-Agent 将两套能力收口到同一个平台：

- **Extract / Transform / Load（ETL Engine）**：用自然语言生成受控的数据迁移方案（`EtlPlan` + SeaTunnel HOCON 配置），并在真正写库前强制经过静态门禁、不可变版本冻结、数据/安全双维人工审批、Ed25519 单次能力令牌授权与预算监督。
- **Analysis（Analysis Engine）**：与 ETL 并列运行，支持对任意已探查数据源执行只读自然语言问数（NL2SQL）、`sqlglot` AST 安全网关拦截、分方言只读超时控制、L3/L4 敏感列动态脱敏、确定性统计与声明式图表。
- **Data Intelligence**：共享元数据与语义底座，以 `MetadataProfile` 为物理真值，为 ETL 异构字段映射提供向量语义与安全值域重合候选证据。
- **Unified Orchestrator**：统一业务调度入口，协调 `analysis`、`migration`、`hybrid` 三种任务模式，并沉淀跨引擎任务状态与全表聚合对账报告。

### 1.2 典型业务案例：为什么需要 Analysis + ETL + Orchestrator？

> **场景**：数据工程师想把业务库 MySQL 的 `orders` 订单数据同步到数仓 Doris 的 `dwd_orders`，但事先不清楚源表数据分布与质量，且迁移完成后需要核对行数和金额是否一致。

1. **只靠 ETL Engine 的问题**：直接写同步任务容易在源数据口径不清时把脏数据或错误字段映射写进目标表。
2. **只靠 Analysis Engine 的问题**：查完数后无法进入受控的数据搬运、版本冻结与审批发布流程。
3. **ETLA Hybrid 闭环的价值**：
   - 先由 **Analysis Engine** 只读分析 MySQL 源端数据质量与业务口径，输出结构化 `analysis_evidence`；
   - **Unified Orchestrator** 复用这份已验证的分析证据（不重跑分析），暂停等待用户确认或修改迁移需求；
   - 用户确认后，Orchestrator 将 `AnalysisEvidenceContext` 注入 **ETL Engine**，结合 **Data Intelligence** 检索出的字段映射候选生成迁移方案，再走原有冻结 → 双维审批 → 受管执行（SeaTunnel）；
   - 执行完成后，Orchestrator 关联真实成功的 `ExecutionRun`，对 MySQL 源表与 Doris 目标表执行全表只读聚合对账（`COUNT` / `NULL COUNT` / `SUM`），输出差异明细。

### 1.3 核心技术栈

| 层级 | 技术选型 | 在业务中解决的问题 |
| --- | --- | --- |
| 控制面后端 | FastAPI + Pydantic v2 + SQLAlchemy 2.0 + Alembic | REST/SSE 接口、统一错误码、ORM 与迁移管理 |
| Agent 编排 | LangGraph + `PostgresSaver` / `InMemorySaver` + OpenAI SDK | 需求理解（ReAct 工具探查）、澄清断点续跑、门禁反思修复 |
| SQL 安全与分析 | `sqlglot` AST + 分方言只读事务/超时 + 敏感列脱敏 | 确定性拦截 DDL/DML/越权表，沿 AST 投影别名传递敏感脱敏 |
| 语义检索底座 | `LocalEmbeddingClient`（ONNX `bge-m3`）/ `OpenAICompatibleEmbeddingClient` + Qdrant + Elasticsearch（默认离线内存同构） | 异构列名多 Facet 语义召回与 L1/L2 低基数安全值域重合匹配 |
| 异步执行与数据面 | Celery + Redis + 事务性 Outbox + Apache SeaTunnel 2.3.13 | 将「Commit 授权」与「耗时数据搬运」解耦，保障可靠投递与租约 fencing |
| 治理与审计 | RBAC（5 角色）+ Ed25519 Capability + ToolBroker + SHA-256 哈希链 | 职责分离审批、防重放能力令牌、不可篡改审计证据账本 |
| 前端控制台 | Vue 3 + TypeScript + Vite + Vue Router + Vitest | 实时 SSE 问数、SVG 折线/柱状/饼图、统一 Hybrid 编排与对账视图 |

### 1.4 平台界面预览

以下截图均采自真实端到端演示链路（PostgreSQL 多表聚合只读问数 → Hybrid 自动编排 → 双维人工审批 → SeaTunnel 受管写入 Doris → 全表聚合对账与审计链验证）：

#### ① 智能分析工作台（Analysis Engine）
受控只读自然语言问数，支持 `sqlglot` AST 安全网关、实时 SSE 进度推送、L3/L4 敏感列动态脱敏与确定性图表推导。

![智能分析工作台](docs/assets/01-analysis-workspace.png)

#### ② 迁移编排与 Hybrid 全表对账（Unified Orchestrator + Studio）
复用已验证分析证据进入 Hybrid 跨引擎编排，完整展示四阶段进度、源/目标全表聚合对账明细（`COUNT` / `NULL COUNT` / `SUM` 及 `unavailable` 显式标注）与字段映射方案。

![迁移编排与 Hybrid 全表对账](docs/assets/02-studio-hybrid.png)

#### ③ 准备单与双维独立审批（Governance & Approvals）
清晰呈现影子表写入影响范围、五维执行预算与数据/安全双维职责分离审批状态；Hybrid 模式下双维通过后自动触发受管 Commit。

![准备单与双维独立审批](docs/assets/03-approvals-workspace.png)

#### ④ 受管执行运行中心（Execution Runs）
追踪 SeaTunnel 异步执行状态、版本内容指纹、读写/拒绝行数统计、Worker 租约心跳与正式表原子发布状态。

![受管执行运行中心](docs/assets/04-runs-workspace.png)

#### ⑤ 不可篡改审计证据台（Audit Trail）
基于 SHA-256 哈希链与 Ed25519 签名检查点逐条核验每一次受管操作，支持 JSON / NDJSON 离线证据导出与第三方独立复算。

![不可篡改审计证据台](docs/assets/05-audit-workspace.png)

---

## 2. 系统全貌

在进入技术细节和代码目录之前，先用一张五层业务全貌图建立整体认知：

```mermaid
flowchart TB
    L1["1. 前端展示层 · Frontend (Vue 3)\nAnalysis Workspace / Studio / Runs / Governance"]
    L2["2. API 接入层 · FastAPI (/api/v1)\n认证、项目级 RBAC、参数校验、路由分发"]

    subgraph L3["3. 核心业务层 · Core Business Layer"]
        direction TB
        UORC["Unified Orchestrator\n跨引擎业务协调 (analysis / migration / hybrid)"]
        subgraph ENGINES["并列双引擎"]
            direction LR
            ENG_A["Analysis Engine\n受控只读自然语言问数"]
            ENG_E["ETL Engine\n迁移方案生成与治理"]
        end
        DI_CAP["Data Intelligence（底层共享数据认知能力）\nMetadataProfile + SemanticOverlay + 向量/值域检索"]
        UORC --> ENG_A & ENG_E
        ENG_A & ENG_E --> DI_CAP
    end

    L4["4. 异步执行层 · Execution Layer\nOutbox / Celery Beat & Worker / Apache SeaTunnel"]
    L5["5. 基础设施层 · Infrastructure Layer\nPostgreSQL / Redis / Qdrant / Elasticsearch / Source & Target DB"]

    L1 --> L2 --> L3 --> L4 --> L5
    L3 --> L5
```

**阅读后续章节前，请先明确这四个边界关系：**

1. **Analysis Engine 与 ETL Engine 是并列关系**：Analysis 不是 ETL 的固定末端步骤，既可以独立分析源端/目标端，也可以为迁移提供前置证据与后置对账。
2. **Data Intelligence 是底层共享能力，不是第三套业务引擎**：它沉淀元数据探查快照与业务语义索引，供 Analysis（Schema 上下文、敏感级脱敏）和 ETL（异构字段映射候选）共同消费。
3. **系统中有两个名字相近但职责完全不同的 Orchestrator**：

| 文件 | 模块定位 | 核心职责 |
| --- | --- | --- |
| `api/app/services/etla_orchestrator.py` | **Unified Orchestrator** | 跨 Analysis 与 ETL 的业务流程协调（`EtlaTask` 状态机、复用分析证据、触发对账），不替代 ETL 内部编排。 |
| `api/app/services/orchestrator.py` | **ETL LangGraph 状态机** | 仅负责 ETL 方案生成内部流程（需求解析 → 澄清断点 → 算子匹配 → Plan/HOCON 渲染 → 门禁反思修复）。 |

4. **Celery / Outbox / SeaTunnel 属于异步执行基础设施**：它们只负责把已经审批通过的迁移任务可靠地投递并执行到数据面，与 Analysis/ETL 业务逻辑分层解耦。

---

## 3. 核心业务模块

### 3.1 Data Intelligence（共享元数据与语义检索）

- **输入**：`MetadataProfile`（数据库探查快照）+ 可选 `SemanticOverlay`（人工业务词典）+ 租户/项目四维作用域（`MetadataScope`）。
- **处理链路**：
  `MetadataProfile` → `merge_profile_with_overlay()`（合并物理列与业务别名/描述，仅提取 L1/L2 低基数样本并二次 PII 复核）→ `UnifiedColumnDoc` → `EmbeddingClient.embed_texts()`（多 Facet 向量化：列名/描述/别名）→ 写入 `ColumnSemanticStore` 与 `ValueCatalogStore` → `MappingCandidateRetriever.retrieve()`（四路信号：确定性同名预匹配 + 词法相似度 + 向量语义召回 + L1/L2 值域重合度，并叠加类型兼容性推荐受控转换）。
- **输出**：`MappingCandidateMatrix`，通过 `.to_prompt_text()` 注入 ETL `generate_plan` 的 LLM Prompt，**仅作为候选证据**，最终字段映射仍须经 LLM 裁决与确定性 Gate 校验。

**关键区分与真实配置状态：**

| 概念 / 组件 | 职责与当前代码真实状态 |
| --- | --- |
| `MetadataProfile` | 数据库实时只读探查落库的**唯一物理真值**（表名、列名、类型、L1–L4 敏感分级、脱敏样本）。 |
| `SemanticOverlay` | 可选业务语义增强（表/列描述、同义词别名、指标定义）。通过 `PUT /api/v1/datasources/{id}/semantic-overlay` 人工维护并立即触发增量重索引；**当前缓存在 `SemanticRuntime._overlays` 进程内字典，尚未建独立数据库表**。 |
| Qdrant (`QdrantColumnStore`) | 存储多 Facet 列语义向量，强制四维 Payload Filter 隔离（`tenant_id / project_id / datasource_id / profile_id`），支持按 `profile_id` 删除。 |
| Elasticsearch (`ESValueStore`) | 仅存储 **L1/L2 低基数安全枚举值**（L3/L4 硬拦截绝不入库）；`value.raw` (`keyword`) 用于精确枚举交集，`value` (`text`) 走默认 `standard` 分词。 |
| 默认配置 vs 外部集群 | 代码默认 `SEMANTIC_KNOWLEDGE_ENABLED=true`、`SEMANTIC_STORE_BACKEND=memory`、`EMBEDDING_BACKEND=fake`（离线零依赖可跑）。设置 `SEMANTIC_STORE_BACKEND=http` + `EMBEDDING_BACKEND=local`（本地 `bge-m3` ONNX，1024 维）或 `openai_compat` 即可无缝切到真实 Qdrant + ES + 真实 Embedding。 |
| 审批别名回流 | `api/app/services/semantic/feedback.py` 中的 `extract_approved_aliases()` 与 `SemanticRuntime.record_approved_plan_feedback()` 已实现，但**尚未自动挂载到审批通过回调中**。 |

- **核心文件**：[runtime.py](api/app/services/semantic/runtime.py)、[overlay.py](api/app/services/semantic/overlay.py)、[embedding.py](api/app/services/semantic/embedding.py)、[retriever.py](api/app/services/semantic/retriever.py)、[http_stores.py](api/app/services/semantic/http_stores.py)。

---

### 3.2 Analysis Engine（受控只读智能分析）

- **输入**：自然语言问题 + 已绑定有效 `MetadataProfile` 的 `AnalysisSession` + 独立只读数据库凭据（`readonly_credential_ref`）。
- **处理链路**：
  1. `POST /api/v1/analysis/sessions`：校验项目权限、数据源归属及存在非空 `MetadataProfile`，绑定 `session.profile_id`；
  2. `POST /api/v1/analysis/sessions/{id}/query` 或 `/query/stream`：
     - 主线程调用 `revalidate_analysis_context()` 重新校验项目权限、数据源归属、绑定 Profile 仍为最新有效版本、授权表非空；
     - `open_readonly_engine()` 强制要求配置独立只读账号且指纹不得与主写账号相同（fail-closed）；
     - `run_analysis_query()` 调用 LLM 生成只读 SQL → 进入 `execute_readonly_query()`：
       - **L1–L4（`sql_guard.py`）**：`sqlglot` AST 解析，拒绝多语句、条件注释、未知语法（`exp.Command`）、DDL/DML/锁/`INTO`/危险函数、逗号多表/子查询/UNION/CTE 遮蔽越权表、空白名单 fail-closed，并在 AST 层注入/收紧 `LIMIT`；
       - **L5–L6（`executor.py`）**：按 PostgreSQL / MySQL / Doris / SQLite 施加数据库级只读与超时保护（任一失败即 fail-closed）→ `EXPLAIN` 预检 → 显式事务执行查询并在 `finally` 强制 `rollback`；
       - **动态纠错边界**：安全拦截立即 `blocked` 零重试；数据库权限错误（`permission denied`）立即快速失败零重试；普通 SQL 语法/列错最多允许 LLM 反思纠错 2 轮；
       - **动态脱敏（`mask_result_rows`）**：沿 `sqlglot` AST 投影血缘将源列 L3/L4 敏感级传递到结果别名与表达式，结合全量结果行兜底识别，并放行业务维度名（如 `region_name`、`product_name`）与日期格式化函数；
     - `analyzer.py` 确定性计算数值/维度统计、声明式 `ChartSpec`（`kpi` / `bar` / `line` / `pie` / `table`）与摘要文案，全程写入 M11 审计账本。
- **输出**：持久化 `AnalysisQuery` 记录（含 SQL、SHA-256、安全网关报告、脱敏预览、统计与图表 Spec），流式接口通过线程安全 SSE 实时推送各阶段事件。
- **核心文件**：[routes/analysis.py](api/app/api/routes/analysis.py)、[analysis/runtime.py](api/app/services/analysis/runtime.py)、[analysis/engine.py](api/app/services/analysis/engine.py)、[analysis/sql_guard.py](api/app/services/analysis/sql_guard.py)、[analysis/executor.py](api/app/services/analysis/executor.py)、[analysis/analyzer.py](api/app/services/analysis/analyzer.py)。

---

### 3.3 ETL Engine（方案生成与受管迁移治理）

**核心原则：明确区分「方案生成阶段」与「受管执行阶段」，生成绝不等于执行。**

1. **方案生成阶段（同步，LangGraph 状态机）**：
   - 入口：`POST /api/v1/pipelines/generate` / `POST /api/v1/pipelines/{run_id}/resume`（仅 `MAKER` 角色）；
   - 状态机（[services/orchestrator.py](api/app/services/orchestrator.py)）：
     `parse_requirement`（ReAct 只读 Schema 工具探查）→ 若有歧义则 LangGraph `interrupt` 到 `ask_clarification` 保存断点等待用户补充 → `match_operators`（受 M4 算子注册表硬约束，未注册算子直接判 `unsupported`）→ `generate_plan`（自动注入 Data Intelligence 四信号候选矩阵与可选 `AnalysisEvidenceContext`）→ `generate_config`（确定性渲染 SeaTunnel HOCON 配置）→ `verify_plan_and_config`（复用 M5 确定性静态门禁 `run_gate`）→ 未通过时进入 `reflect_and_repair`（最多 2 轮局部反思修复）；
   - 生成成功后自动创建一条草稿态 `PipelineVersion`（绑定生成时的 `source_profile_id` / `target_profile_id`）。
2. **受管治理与执行阶段（异步，Outbox + Celery + SeaTunnel）**：
   - 工程师在草稿版本声明质量规则（`PUT /versions/{id}/quality-rules`）→ 冻结不可变版本并计算 SHA-256 指纹（`POST /versions/{id}/freeze`）；
   - 生成准备单 `Preparation`（`POST /preparations`，确定性计算风险评级与预算）→ 数据与安全两位审批人独立审批（`POST /approvals/{id}/decide`，硬拦截职责分离）；
   - 操作员提交执行（`POST /commits`，复核双维审批与指纹 → 签发 Ed25519 单次能力令牌 `Capability` → 同事务写入 `ExecutionRun` 与 `OutboxEvent`）；
   - Celery Beat 分发 Outbox → Celery Worker 消费 `execution.run` → 经 ToolBroker 提交 SeaTunnel 作业、心跳续租、五维预算监督、质量分流与影子表原子换表，支持 `cancel` / `rollback` / `diagnose`。

**四个核心对象的关系：**
- `EtlPlan`：结构化迁移方案 JSON（表、算子链、受控字段映射、质量规则槽位）。
- `PipelineRun`：一次自然语言需求生成任务的会话与状态记录（关联 LangGraph `thread_id`）。
- `PipelineVersion`：从成功的 `PipelineRun` 固化的不可变版本快照（含 `EtlPlan`、HOCON 配置、SHA-256 指纹与两端 Profile 绑定）。
- `ExecutionRun`：基于已冻结版本 + 已批准 `Preparation` + 单次 `Capability` 触发的一次真实数据面执行记录。

---

### 3.4 Unified Orchestrator（跨引擎统一调度）

**定位**：统一协调 Analysis Engine 与 ETL Engine，**不重复实现两个引擎的内部逻辑，也不绕过任何既有 RBAC、Gate、Approval、Capability 或 ToolBroker 安全边界**。

**四种调度模式（`POST /api/v1/orchestrator/tasks`）：**
- `analysis`：仅调用 Analysis Engine 执行源端只读分析，产出 `analysis_evidence`，任务收敛为 `succeeded` / `failed`。
- `migration`：校验 `MAKER` 角色，直接调用 ETL Engine 生成迁移方案，保存 `pipeline_run_id`，任务停在 `awaiting_execution`（等待原有冻结/审批/执行链路）。
- `hybrid`：先执行源端只读分析 → 产出结构化 `analysis_evidence` → 停在 `awaiting_confirmation` 等待用户确认 → 确认后注入 `AnalysisEvidenceContext` 调 ETL Engine 生成 Plan → 原有受管执行 → 关联真实成功的 `ExecutionRun` 执行全表聚合对账。
- `auto`：调用确定性词根路由 `classify_etla_intent()` 自动分流到上述三种模式之一。

**`api/app/services/etla_orchestrator.py` 核心函数在业务流程中的位置：**

| 函数名 | 对应 API | 在业务流程中的职责与门禁 |
| --- | --- | --- |
| `create_and_dispatch_task()` | `POST /orchestrator/tasks` | 统一入口：解析意图、落库 `EtlaTask` 并写审计，按 `analysis` / `migration` / `hybrid` 分发首阶段任务。 |
| `create_hybrid_task_from_analysis()` | `POST /orchestrator/tasks/from-analysis` | **前端 Analysis → Studio 统一入口**：严格校验已有 `AnalysisQuery` 的项目/数据源归属、权限及 `status=succeeded`，**不重跑分析**，直接创建 `awaiting_confirmation` 的 Hybrid 任务。 |
| `_execute_analysis_step()` | 内部委托 | 复用 `analysis/runtime.py` 与 `run_analysis_query()` 执行受控只读分析（走全部 AST、独立只读账号与脱敏防线）。 |
| `confirm_hybrid_migration()` | `POST /orchestrator/tasks/{id}/confirm-migration` | Hybrid 阶段 2：校验 `MAKER` 角色 + `_require_succeeded_pre_analysis()`（前置分析必须真实成功）→ 组装 `AnalysisEvidenceContext` 委托 `pipelines.generate()` 生成 Plan → 推进至 `awaiting_execution`。 |
| `reconcile_hybrid_task()` | `POST /orchestrator/tasks/{id}/reconcile` | Hybrid 阶段 3：双重硬门禁（前置分析成功 + `_require_succeeded_execution_run()` 校验关联 `ExecutionRun` 归属本任务 `PipelineVersion` 且状态为 `succeeded`）→ 调用 `_run_full_table_reconciliation()` 对源/目标表执行只读全表聚合查询（`COUNT` / `NULL COUNT` / 数值列 `SUM`），非数值项标记 `unavailable`，不一致项写入 `discrepancies`，严格区分 `task.status=succeeded` 与 `reconciliation_report.consistent`。 |

**核心对象串联关系**：`EtlaTask` 作为跨引擎总控单，通过外键关联 `AnalysisSession` / `AnalysisQuery`（前置证据）→ `PipelineRun`（迁移规划）→ `ExecutionRun`（受管执行），并在 `reconciliation_report` JSON 字段沉淀全表对账结论。

---

## 4. 整体架构图

理解四大核心模块后，下图展示真实代码中的组件依赖、调用路径与数据流向（虚线表示通过配置切换的可选外部基础设施，默认离线运行使用内存同构实现）：

```mermaid
flowchart TB
    FE["Frontend (Vue 3 + TS)\nAnalysisWorkspace / StudioWorkspace / Runs / Approvals / Audit"]

    subgraph API["Control Plane API (FastAPI /api/v1)"]
        R_ANA["routes/analysis.py\nREST + 线程安全 SSE"]
        R_ORC["routes/orchestrator.py\nanalysis / migration / hybrid"]
        R_PIP["routes/pipelines.py\nPlan 生成与澄清续跑"]
        R_GOV["routes/datasources / versions / approvals / commits / runs / audit"]
    end

    subgraph SVC["Core Services (api/app/services/)"]
        ORCH["Unified Orchestrator\netla_orchestrator.py"]
        ANA["Analysis Engine\nengine.py + sql_guard.py + executor.py + analyzer.py + runtime.py"]
        ETL["ETL Generation Graph\norchestrator.py (LangGraph) + gate.py + config_renderer.py"]
        DI["Data Intelligence\nsemantic/runtime.py + overlay.py + embedding.py + retriever.py"]
        GOV["Governance & Security\napproval.py + commit.py + capability.py + tool_broker.py + audit.py"]
    end

    subgraph ASYNC["Async Execution Layer (api/app/worker/)"]
        BEAT["Celery Beat (单实例)\noutbox.dispatch / maintenance.sweep / audit.verify"]
        WORKER["Celery Worker\nexecution.run -> services/execution.py"]
    end

    PG[("PostgreSQL\n业务表 / Outbox / 审计链 / LangGraph Checkpoint")]
    REDIS[("Redis\nCelery Broker & Backend")]
    SEATUNNEL["Apache SeaTunnel\n(DATA_PLANE_BACKEND=seatunnel)"]
    SRC_DB[("Source Datasource\nMySQL / PostgreSQL")]
    TGT_DB[("Target Datasource\nDoris / PostgreSQL")]

    subgraph OPT_DI["Semantic Stores (默认 memory，配 http 启用真实集群)"]
        QDRANT[("Qdrant\n四维隔离列向量")]
        ES[("Elasticsearch\nL1/L2 安全枚举值")]
    end

    FE --> R_ANA & R_ORC & R_PIP & R_GOV

    R_ANA --> ANA
    R_ORC --> ORCH
    R_PIP --> ETL
    R_GOV --> GOV & DI

    ORCH -->|"复用分析/执行分析/全表聚合对账"| ANA
    ORCH -->|"确认后生成 Plan"| R_PIP
    ETL -->|"四信号字段映射候选"| DI

    ANA -->|"独立只读账号 + AST 校验"| SRC_DB & TGT_DB
    ANA & ETL & ORCH & GOV --> PG

    DI -.->|"SEMANTIC_STORE_BACKEND=http"| QDRANT & ES

    GOV -->|"Commit 同事务写 ExecutionRun + Outbox"| PG
    BEAT -->|"扫描 outbox_events"| PG
    BEAT -->|"投递 execution.run"| REDIS
    REDIS --> WORKER
    WORKER -->|"ToolBroker + 租约心跳"| SEATUNNEL
    SEATUNNEL -->|"Extract / Transform / Load"| SRC_DB & TGT_DB
    WORKER -->|"状态 / 质量报告 / 审计"| PG
```

---

## 5. 项目目录结构

为便于初次接触项目时自顶向下定位代码，目录结构分为三层：**仓库总览 → 后端核心结构 → 前端核心结构**。

### 5.1 第一层：仓库整体结构

```text
ETLA-Agent/
├── api/                  # 后端控制面：FastAPI 接口、业务引擎、ORM 模型、Celery 任务与测试
├── web/                  # 前端控制台：Vue 3 + TypeScript + Vite
├── deploy/               # 本地数据面环境：MySQL 8.0 / Apache Doris 2.1.7 / SeaTunnel 配置
├── docs/                 # 项目文档：架构设计、PRD/SPEC、实现状态追踪与运维手册
├── .github/              # CI：GitHub Actions 离线自动化测试、Lint 与前端构建
├── docker-compose.yml    # 基础设施：PostgreSQL / Redis / Vault / Qdrant / Elasticsearch
└── README.md             # 项目入口与架构说明文档
```

### 5.2 第二层：后端核心代码结构（`api/app/`）

> 注：异步任务目录在 `api/app/worker/`（并非 `api/app/tasks/`）。当前 `services/` 保持扁平结构以降低跨模块引用复杂度，下面按业务职责分组标注。

```text
api/app/
├── main.py                         # FastAPI 应用入口、路由挂载、启动期审计链校验
├── api/                            # 【API 接入层】
│   ├── deps.py                     # JWT 鉴权、DbSession、项目成员与 5 角色校验
│   └── routes/                     # HTTP/SSE 业务路由
│       ├── analysis.py             # Analysis 会话、同步问数与线程安全 SSE 流式问数
│       ├── orchestrator.py         # Unified Orchestrator 统一任务与 Hybrid 阶段推进
│       ├── pipelines.py            # ETL 方案生成与澄清断点续跑
│       ├── datasources.py          # 数据源登记、只读凭据配置、元数据探查与语义覆盖
│       ├── versions.py             # 质量规则声明、静态门禁冻结与版本 Diff
│       ├── approvals.py            # 准备单生成与数据/安全双维独立审批
│       ├── commits.py              # 操作员执行授权（签发能力令牌 + 写 Outbox）
│       ├── runs.py                 # 执行监控、取消、受管回滚与 AI 诊断
│       ├── audit.py                # M11 审计账本检索、链校验与离线报告导出
│       ├── auth.py / projects.py   # 用户登录与项目成员管理
│       └── benchmark.py / health.py
├── services/                       # 【核心业务层】
│   ├── analysis/                   # Analysis Engine（sql_guard / executor / engine / analyzer / runtime）
│   ├── semantic/                   # Data Intelligence（overlay / embedding / stores / http_stores / retriever / runtime / feedback）
│   ├── agent_tools/                # LangGraph 需求理解阶段的只读 Schema 探查工具（ReAct）
│   ├── etla_orchestrator.py        # Unified Orchestrator（跨引擎协调与全表聚合对账）
│   ├── orchestrator.py             # ETL LangGraph 状态机（解析 → 澄清 → 算子匹配 → 渲染 → 反思修复）
│   ├── gate.py / config_renderer.py / field_mapping.py   # 静态门禁、SeaTunnel HOCON 渲染、字段映射
│   ├── versioning.py / approval.py / commit.py           # 不可变版本冻结、双维审批、提交授权
│   ├── capability.py / pdp.py / tool_broker.py           # Ed25519 单次能力令牌、策略裁决与工具代理
│   ├── execution.py / seatunnel.py / budget.py / quality.py / rollback.py  # 执行引擎、预算监督、质量分流与回滚
│   ├── outbox.py / lease.py / maintenance.py             # 事务性 Outbox、Worker 租约心跳与故障回收
│   ├── datasource.py / credentials.py / sensitivity.py / redaction.py      # 元数据探查、凭据脱敏与 L1-L4 分级
│   └── audit.py / audit_verifier.py / audit_report.py / diagnosis.py       # 哈希链审计与故障诊断
├── models/                         # SQLAlchemy 2.0 ORM 模型（共 22 张表）
├── schemas/                        # Pydantic v2 API 请求与响应契约
├── registry/                       # M4 受控 SeaTunnel 算子能力注册表（防 LLM 幻觉）
├── worker/                         # 【异步执行层】
│   ├── celery_app.py               # Celery 应用实例与 Beat 周期调度表
│   └── tasks.py                    # 4 条后台任务（outbox.dispatch / execution.run / maintenance.sweep / audit.verify）
├── core/                           # 全局配置 (config.py)、JWT/Ed25519 安全、统一错误码 (errors.py)
├── db/                             # 数据库引擎与 SessionLocal (session.py)
└── scripts/                        # 演示种子数据、受管链路演练与审计链校验脚本
```

### 5.3 第三层：前端核心代码结构（`web/src/`）

```text
web/src/
├── main.ts / App.vue / router.ts   # 应用入口与路由定义
├── api/                            # 鉴权 REST 客户端与 SSE 逐帧流式解析器 (client.ts / index.ts)
├── composables/                    # 跨页面状态复用（项目上下文、鉴权状态等）
├── views/                          # 路由级页面容器（Dashboard / Analysis / Studio / Runs / Approvals / Versions / Datasources / Audit / Governance / Login）
└── components/                     # 按业务域组织的 UI 组件
    ├── layout/                     # 双引擎侧边栏主导航与顶栏 (AppLayout.vue)
    ├── analysis/                   # 智能分析工作台 (AnalysisWorkspace.vue) 与声明式图表 (ChartRenderer.vue)
    ├── studio/                     # 独立迁移规划 + Unified Orchestrator Hybrid 编排与对账面板 (StudioWorkspace.vue)
    ├── datasources/                # 数据源登记、只读账号配置、连通性测试与探查视图
    ├── versions/                   # 质量规则配置、版本冻结与 Diff
    ├── approvals/                  # 准备单与双维审批流
    ├── runs/                       # 执行监控、质量报告、AI 诊断与受管回滚
    └── audit/ / governance/ / dashboard/ / shared/
```

---

## 6. 完整业务流程

### 流程 A：Analysis 独立分析（请求内执行 + 线程安全 SSE）

```mermaid
flowchart TD
    U["用户提出自然语言问题"] --> API["POST /api/v1/analysis/sessions/{id}/query/stream\n(主线程：鉴权 + revalidate_analysis_context)"]
    API --> RO["open_readonly_engine()\n校验独立只读账号 (fail-closed)"]
    RO --> TH["启动后台线程 + 独立 SessionLocal()\n(绝不跨线程共享请求 Session)"]
    TH --> LLM["LLM 生成只读 SQL (NL2SQL)"]
    LLM --> GUARD{"sqlglot AST 安全网关\nL1-L4 + 非空白名单"}
    GUARD -->|"不通过"| BLK["status=blocked (0 轮纠错)\n写 analysis.blocked 审计"]
    GUARD -->|"通过"| DB["L5 EXPLAIN + L6 分方言只读/超时\n显式事务执行 + finally rollback"]
    DB -->|"权限不足"| PERR["status=failed (0 轮快速失败)\n提示授予 SELECT 权限"]
    DB -->|"语法/列报错且纠错<2轮"| REP["LLM 反思纠错 SQL"] --> GUARD
    DB -->|"执行成功"| MASK["mask_result_rows()\nAST 投影血缘 + 全量行脱敏"]
    MASK --> STAT["analyzer.py\n确定性统计 + ChartSpec + 摘要"]
    STAT --> SAVE["持久化 AnalysisQuery (succeeded)\n写 analysis.executed 审计 + 释放资源"]
    SAVE --> SSE["SSE 推送 result 帧至前端渲染图表"]
```

### 流程 B：Migration 独立迁移（同步生成 + 异步受管执行）

```mermaid
flowchart TD
    U["工程师提交迁移需求"] --> GEN["POST /api/v1/pipelines/generate\n(HTTP 请求内同步执行 LangGraph)"]
    GEN --> PARSE["parse_requirement\n(ReAct 只读 Schema 探查)"]
    PARSE -->|"存在歧义"| INT["status=interrupted\nLangGraph Checkpoint 暂停"]
    INT -->|"用户补充 POST /resume"| PARSE
    PARSE -->|"需求明确"| MATCH{"match_operators\n校验 M4 算子注册表"}
    MATCH -->|"不在册"| UNSUP["status=unsupported 结束"]
    MATCH -->|"合法"| DI["Data Intelligence\n四信号检索字段映射候选"]
    DI --> PLAN["generate_plan + generate_config\n渲染 SeaTunnel HOCON"]
    PLAN --> GATE{"verify_plan_and_config\n确定性静态门禁"}
    GATE -->|"失败且修复<2轮"| FIX["reflect_and_repair"] --> PLAN
    GATE -->|"完成"| DRAFT["落库 PipelineRun + 草稿 PipelineVersion"]

    DRAFT --> FREEZE["声明质量规则 -> POST /versions/{id}/freeze\n冻结不可变版本与 SHA-256 指纹"]
    FREEZE --> PREP["POST /preparations\n生成准备单 + 双维独立审批"]
    PREP --> COMMIT["POST /commits (操作员)\n复核指纹/审批 -> 签发 Capability\n同事务写 ExecutionRun + OutboxEvent"]
    COMMIT -.->|"异步边界：Celery Beat (15s)"| DISP["outbox.dispatch -> Redis Broker"]
    DISP -.->|"异步消费：Celery Worker"| EXEC["execution.run -> run_execution()\nToolBroker -> SeaTunnel 执行 + 预算监督"]
    EXEC --> PUB{"质量校验通过?"}
    PUB -->|"通过"| OK["影子表原子换表发布\nExecutionRun=succeeded + M11 审计"]
    PUB -->|"超预算/失败"| FAIL["硬中断不碰正式表\nExecutionRun=failed (支持 diagnose/rollback)"]
```

### 流程 C：Hybrid 跨引擎协作（复用分析 → 确认规划 → 受管执行 → 全表对账）

```mermaid
flowchart TD
    A["入口 A：Analysis 已有成功查询\nPOST /orchestrator/tasks/from-analysis\n(校验归属与 succeeded，不重跑分析)"] --> WAIT
    B["入口 B：统一任务创建\nPOST /orchestrator/tasks (mode=hybrid)\n先执行源端只读分析"] --> A_OK{"前置分析成功?"}
    A_OK -->|"失败/拦截"| FAIL1["EtlaTask=failed\n禁止绕过进入迁移"]
    A_OK -->|"成功"| WAIT["EtlaTask=awaiting_confirmation\n保存 analysis_evidence 等待用户确认"]

    WAIT --> CONF["用户在 Studio 确认/修改需求\nPOST /orchestrator/tasks/{id}/confirm-migration\n(校验 MAKER + 前置分析成功)"]
    CONF --> ETL["注入 AnalysisEvidenceContext\n同步调用 ETL Engine 生成 Plan & 草稿版本"]
    ETL --> AEXEC["EtlaTask=awaiting_execution\n绑定 pipeline_run_id"]

    AEXEC -.->|"复用原有 ETL 治理链路 (异步执行)"| RUN["冻结 -> 双维审批 -> Commit\n-> Outbox/Celery Worker -> SeaTunnel"]
    RUN --> REC["POST /orchestrator/tasks/{id}/reconcile\n绑定 execution_run_id"]
    REC --> CHK{"ExecutionRun 归属本版本\n且状态为 succeeded?"}
    CHK -->|"否"| REJ["409 拒绝，不可对账"]
    CHK -->|"是"| AGG["源/目标双端全表只读聚合 SQL\nCOUNT / NULL COUNT / 数值 SUM"]
    AGG --> DONE["EtlaTask=succeeded (对账流程完成)\n输出 reconciliation_report\n(独立标明 consistent 与 discrepancies)"]
```

---

## 7. 异步任务架构与同步/异步执行边界

项目同时存在三类执行模型，**严禁将它们混为一谈**：

| 执行模型 | 代码中的真实体现 | 覆盖的业务场景 |
| --- | --- | --- |
| **1. HTTP 请求内同步执行** | FastAPI `def` 同步路由（由 Starlette 线程池托管），直接执行 SQLAlchemy 同步会话与同步 LLM/HTTP 调用 | 数据源探查、`POST /pipelines/generate` & `/resume`（LangGraph 状态机）、`POST /analysis/sessions/{id}/query`、Unified Orchestrator 全部接口（`create` / `from-analysis` / `confirm-migration` / `reconcile`）、审批与冻结。 |
| **2. 请求生命周期内后台线程（SSE）** | `routes/analysis.py` 的 `execute_query_stream` 使用 `threading.Thread` + `queue.Queue` + 线程独立 `SessionLocal()` | `POST /analysis/sessions/{id}/query/stream` 实时分阶段推流。**它不走 Celery**，随 HTTP 流结束自动释放线程、Session 与只读引擎。 |
| **3. Celery 后台异步任务** | `api/app/worker/celery_app.py` + `tasks.py`，Redis 同时作为 Broker 与 Backend | **仅覆盖 4 条任务**：`outbox.dispatch`（Beat 每 15s）、`execution.run`（Worker 消费执行 SeaTunnel 迁移）、`maintenance.sweep`（Beat 每 60s 回收超时/失联运行）、`audit.verify`（Beat 每 300s 校验 M11 哈希链）。 |

### Outbox + Celery 可靠投递链路
1. `POST /api/v1/commits` 在**同一个 PostgreSQL 事务**中写入 `execution_runs`（`status=pending`）与 `outbox_events`（`status=pending`，带唯一 `idempotency_key`），接口立即返回 `202 Accepted` 与 `run_id`。
2. 单实例 Celery Beat 周期触发 `outbox.dispatch`，扫描待发事件并投递到 Redis 队列（失败指数退避，重试耗尽标记 `dead`）。
3. Celery Worker 消费 `execution.run`，以进程唯一 `worker_id` 原子认领租约并推进 `run_execution()`（提交 SeaTunnel、心跳续期、预算监督、发布与审计）。
4. 任务状态全部持久化在 PostgreSQL（`execution_runs`、`run_events`、`quality_reports`）；前端在 Runs 页面通过 `GET /api/v1/runs/{run_id}` 定时轮询（每 5 秒）获取最新执行进度与终态。

> **明确说明**：当前 Analysis 查询、ETL Plan 生成以及 Unified Orchestrator 的对账步骤均在请求内执行，**不是 Celery 后台任务**。只有真正涉及数据面长时间搬运的 `ExecutionRun` 以及系统级维护/审计巡检走 Celery。

---

## 8. 核心数据模型与表关系

数据库共 22 张表，按角色可分为三类：
- **业务主记录**：`projects`、`datasources`、`metadata_profiles`、`analysis_sessions`、`pipeline_versions`、`etla_tasks`
- **执行与审批记录**：`analysis_queries`、`pipeline_runs`、`preparations`、`approvals`、`capabilities`、`execution_runs`、`quality_reports`
- **运维与审计关联记录**：`memberships`、`run_events`、`run_operations`、`outbox_events`、`audit_records`、`audit_chain_heads`、`audit_verifications`、`benchmark_runs`

```mermaid
erDiagram
    PROJECTS ||--o{ MEMBERSHIPS : "has"
    PROJECTS ||--o{ DATASOURCES : "owns"
    PROJECTS ||--o{ ANALYSIS_SESSIONS : "owns"
    PROJECTS ||--o{ PIPELINE_RUNS : "owns"
    PROJECTS ||--o{ PIPELINE_VERSIONS : "owns"
    PROJECTS ||--o{ ETLA_TASKS : "owns"

    DATASOURCES ||--o{ METADATA_PROFILES : "sampled_into"
    DATASOURCES ||--o{ ANALYSIS_SESSIONS : "analyzed_by"
    METADATA_PROFILES ||--o{ ANALYSIS_SESSIONS : "binds_version"

    ANALYSIS_SESSIONS ||--o{ ANALYSIS_QUERIES : "contains"

    PIPELINE_RUNS ||--o| PIPELINE_VERSIONS : "produces_draft"
    PIPELINE_VERSIONS ||--o{ PREPARATIONS : "prepares"
    PREPARATIONS ||--o{ APPROVALS : "dual_dimension"
    PREPARATIONS ||--o{ EXECUTION_RUNS : "commits_to"
    EXECUTION_RUNS ||--o| QUALITY_REPORTS : "evaluates"
    EXECUTION_RUNS ||--o{ RUN_EVENTS : "emits"
    EXECUTION_RUNS ||--o{ OUTBOX_EVENTS : "dispatches_via"

    ETLA_TASKS }o--o| ANALYSIS_SESSIONS : "references"
    ETLA_TASKS }o--o| ANALYSIS_QUERIES : "pre_and_post_evidence"
    ETLA_TASKS }o--o| PIPELINE_RUNS : "plans_via"
    ETLA_TASKS }o--o| EXECUTION_RUNS : "reconciles_against"
```

---

## 9. API 接口索引（均统一挂载在 `/api/v1`）

### 认证与项目（`auth.py` / `projects.py`）
| Method | 路径 | 用途 |
| --- | --- | --- |
| `POST` | `/auth/register` · `/auth/login` | 用户注册与 JWT 登录 |
| `GET` | `/auth/me` | 当前登录用户信息 |
| `POST` / `GET` | `/projects` · `/projects/{project_id}` | 创建、列表与查询项目 |
| `GET` / `POST` / `PATCH` / `DELETE` | `/projects/{project_id}/members[/{membership_id}]` | 项目成员与 5 角色管理 |

### 数据源与 Data Intelligence（`datasources.py`）
| Method | 路径 | 用途 |
| --- | --- | --- |
| `POST` / `GET` | `/datasources` · `/datasources/{id}` | 登记与查询数据源（凭据脱敏托管） |
| `PUT` | `/datasources/{id}/readonly-credential` | 配置或轮转 Analysis 独立只读账号凭据 |
| `POST` | `/datasources/{id}/test` | `SELECT 1` 只读连通性测试 |
| `POST` / `GET` | `/datasources/{id}/profile` · `/profiles` | 只读元数据探查（自动触发语义索引）与历史快照查询 |
| `PUT` | `/datasources/{id}/semantic-overlay` | 维护人工业务语义词典并增量重索引 |
| `DELETE` | `/datasources/{id}/profiles/{profile_id}/semantic-index` | 按四维作用域删除指定 Profile 版本索引 |

### Analysis Engine（`analysis.py`）
| Method | 路径 | 用途 |
| --- | --- | --- |
| `POST` / `GET` | `/analysis/sessions` | 创建（强制绑定有效 Profile）与列举分析会话 |
| `GET` | `/analysis/sessions/{session_id}/queries` · `/analysis/queries/{query_id}` | 查询会话历史与单次问数详情 |
| `POST` | `/analysis/sessions/{session_id}/query` | 同步执行受控只读 NL2SQL 分析 |
| `POST` | `/analysis/sessions/{session_id}/query/stream` | 线程安全实时 SSE 流式问数 |

### ETL 方案生成与版本治理（`pipelines.py` / `versions.py` / `registry/router.py`）
| Method | 路径 | 用途 |
| --- | --- | --- |
| `POST` | `/pipelines/generate` · `/pipelines/{run_id}/resume` | LangGraph 生成迁移方案（支持注入 `analysis_context`）与澄清续跑 |
| `GET` | `/pipelines` · `/pipelines/{run_id}` | 列表与详情查询生成记录 |
| `GET` | `/versions` · `/versions/{id}` · `/versions/{id}/diff` | 版本列表、详情与跨版本 Diff |
| `PUT` / `POST` | `/versions/{id}/quality-rules` · `/versions/{id}/freeze` | 声明质量契约、静态门禁与不可变版本冻结 |
| `GET` | `/operators` · `/operators/{operator_id}` | 查询 M4 受管算子能力注册表 |

### Unified Orchestrator（`orchestrator.py`）
| Method | 路径 | 用途 |
| --- | --- | --- |
| `POST` | `/orchestrator/classify` | 确定性意图判定（`analysis` / `migration` / `hybrid`） |
| `POST` / `GET` | `/orchestrator/tasks` · `/orchestrator/tasks/{task_id}` | 统一调度入口（`auto/analysis/migration/hybrid`）与任务查询 |
| `POST` | `/orchestrator/tasks/from-analysis` | 复用已有成功 `AnalysisQuery` 创建 Hybrid 任务（不重跑分析） |
| `POST` | `/orchestrator/tasks/{task_id}/confirm-migration` | Hybrid 阶段 2：用户确认需求并注入分析证据生成迁移 Plan |
| `POST` | `/orchestrator/tasks/{task_id}/reconcile` | Hybrid 阶段 3：关联真实成功 `ExecutionRun` 执行全表聚合对账 |
| `POST` | `/orchestrator/tasks/{task_id}/retry` | 失败断点恢复（严格复用前置分析与执行门禁） |

### 审批、执行、审计与评测（`approvals.py` / `commits.py` / `runs.py` / `audit.py` / `benchmark.py`）
| Method | 路径 | 用途 |
| --- | --- | --- |
| `POST` / `GET` | `/preparations` · `/preparations/{id}` | 创建与查看准备单（风险评级、预算与回滚方案） |
| `POST` | `/approvals/{approval_id}/decide` | 数据/安全双维独立审批决策 |
| `POST` | `/commits` | 操作员提交授权（签发能力令牌 + 写 ExecutionRun 与 Outbox） |
| `GET` / `POST` | `/runs` · `/runs/{id}` · `/cancel` · `/rollback` · `/diagnose` | 执行监控、取消、影子表受管回滚与 AI 故障诊断 |
| `GET` | `/audit/records` · `/audit/verification` · `/audit/report` | M11 证据链检索、完整性校验与离线报告导出 |
| `POST` / `GET` | `/benchmark/runs` · `/benchmark/runs/{run_id}` | 评测集触发与历史查询 |

---

## 10. 核心代码阅读路线

建议第一次阅读项目的开发者严格按以下 9 步由浅入深阅读：

1. **项目启动与配置**：[api/app/main.py](api/app/main.py) → [api/app/core/config.py](api/app/core/config.py) → [api/app/core/errors.py](api/app/core/errors.py)
   - 重点：路由注册、统一 `{code, message, detail}` 错误体系、非开发环境密钥校验与后端开关。
2. **API 鉴权与路由骨架**：[api/app/api/deps.py](api/app/api/deps.py) → [api/app/api/routes/datasources.py](api/app/api/routes/datasources.py)
   - 重点：JWT 认证、项目成员隔离、`ensure_role` 五角色控制与凭据只进不出机制。
3. **核心数据模型**：[api/app/models/datasource.py](api/app/models/datasource.py) → [analysis.py](api/app/models/analysis.py) → [pipeline.py](api/app/models/pipeline.py) → [version.py](api/app/models/version.py) → [execution.py](api/app/models/execution.py) → [etla_task.py](api/app/models/etla_task.py)
   - 重点：厘清 `PipelineRun` / `PipelineVersion` / `ExecutionRun` / `EtlaTask` 四张核心表的边界。
4. **Data Intelligence**：[api/app/services/semantic/overlay.py](api/app/services/semantic/overlay.py) → [embedding.py](api/app/services/semantic/embedding.py) → [retriever.py](api/app/services/semantic/retriever.py) → [runtime.py](api/app/services/semantic/runtime.py)
   - 重点：PII 硬拦截、四维隔离（`MetadataScope`）、多信号打分与熔断降级。
5. **Analysis Engine**：[api/app/services/analysis/sql_guard.py](api/app/services/analysis/sql_guard.py) → [executor.py](api/app/services/analysis/executor.py) → [engine.py](api/app/services/analysis/engine.py) → [runtime.py](api/app/services/analysis/runtime.py) → [routes/analysis.py](api/app/api/routes/analysis.py)
   - 重点：`sqlglot` AST 安全网关、AST 投影敏感列脱敏、分方言只读 fail-closed、SSE 线程独立 Session。
6. **ETL Engine（LangGraph + 治理）**：[api/app/services/orchestrator.py](api/app/services/orchestrator.py) → [gate.py](api/app/services/gate.py) → [config_renderer.py](api/app/services/config_renderer.py) → [approval.py](api/app/services/approval.py) → [commit.py](api/app/services/commit.py)
   - 重点：LangGraph `interrupt` 断点续跑、门禁反思循环、确定性 HOCON 渲染、双维审批与 Ed25519 能力令牌。
7. **Unified Orchestrator**：[api/app/services/etla_orchestrator.py](api/app/services/etla_orchestrator.py) → [api/app/api/routes/orchestrator.py](api/app/api/routes/orchestrator.py)
   - 重点：`from-analysis` 复用校验、前置 Analysis 与 `ExecutionRun` 双重门禁、全表聚合对账。
8. **Celery / Outbox / Worker**：[api/app/worker/celery_app.py](api/app/worker/celery_app.py) → [tasks.py](api/app/worker/tasks.py) → [services/outbox.py](api/app/services/outbox.py) → [services/execution.py](api/app/services/execution.py)
   - 重点：事务性 Outbox、Worker 租约 fencing、五维预算监督与影子表原子换表。
9. **前端业务闭环**：[web/src/components/layout/AppLayout.vue](web/src/components/layout/AppLayout.vue) → [web/src/api/client.ts](web/src/api/client.ts) → [AnalysisWorkspace.vue](web/src/components/analysis/AnalysisWorkspace.vue) → [StudioWorkspace.vue](web/src/components/studio/StudioWorkspace.vue)
   - 重点：前端 SSE 逐帧解析、SVG 折线图、Hybrid 任务 URL `?task_id=` 状态恢复与对账差异视图。

---

## 11. 快速启动与测试

### 启动基础设施与后端
```bash
# 1. 启动 PostgreSQL / Redis / Vault / Qdrant / Elasticsearch
docker compose up -d

# 2. 安装后端依赖并建表
cd api
cp .env.example .env
uv sync --extra dev                         # 如需本地 bge-m3 ONNX 推理：uv pip install -e ".[dev,local-embedding]"
alembic upgrade head
python -m app.scripts.seed                  # 创建「演示项目」与 5 角色账号（统一口令 Demo@12345）
uvicorn app.main:app --reload --port 8000   # API 文档：http://127.0.0.1:8000/docs

# 3. 按需启动异步执行层（仅受管作业执行与定期巡检需要）
celery -A app.worker.celery_app:celery_app worker -l info
celery -A app.worker.celery_app:celery_app beat -l info
```

### 启动前端控制台
```bash
cd web
npm install
npm run dev                                 # 默认 http://127.0.0.1:5173
```

### 运行离线测试与静态检查
```bash
# 后端（使用内存 SQLite 与离线替身，不依赖外部容器，不消费 LLM 额度）
cd api && pytest -q && ruff check app tests

# 前端
cd web && npm run test && npm run build
```

---

## 12. 当前实现边界与待完善事项

### 已实现并验证
- **离线全量测试**：647 个后端 pytest 用例 + Ruff 静态检查 + Alembic 单头检查 + 31 个前端 Vitest 用例 + `vue-tsc` + `vite build` 全部通过，并已接入 [`.github/workflows/ci.yml`](.github/workflows/ci.yml)。
- **本地真实组件实测**：
  - 本地 PostgreSQL 演示数仓（`etla_demo_dw`）+ 独立只读账号 `etla_ro` + 阿里云百炼 `qwen3.7-plus` 已完成 5 轮端到端问数与脱敏实测；
  - 本地 `bge-m3` ONNX（1024 维）+ 真实 Qdrant (`v1.16`) + 真实 Elasticsearch (`8.19.6`) 已完成写入、语义召回、值域重合检索与定向清理冒烟。

### 部分实现 / 默认未启用
- **Data Intelligence 外部后端**：代码默认 `memory` + `fake` Embedding（便于离线启动与 CI），切换 `api/.env` 即可启用本地 `bge-m3` + Qdrant + ES。
- **SeaTunnel 数据面**：默认 `DATA_PLANE_BACKEND=unavailable`，需显式设为 `seatunnel` 并配合 `deploy/` 环境启用。
- **`SemanticOverlay` 存储**：当前为进程内字典缓存，重启进程后需重新通过 `PUT /semantic-overlay` 下发。
- **审批别名回流**：核心提取与增量索引函数已实现，尚未自动挂载到审批通过回调。

### 后续演进方向（尚未实现）
- `SemanticOverlay` 独立数据库表持久化与多 Worker 共享；
- Analysis / ETL Plan 生成 / Hybrid 对账的 Celery 全面异步化（当前为请求内同步或 SSE 线程流）；
- 真实 MySQL 8.0 + Apache Doris 2.1.7 + SeaTunnel 环境下的跨库 Hybrid 全表对账端到端复验；
- ES 中文分词插件（`analysis-ik`）集成（当前 `etl_value_catalog_v1` 使用 `value.raw` 精确枚举交集与默认 `standard` 分词）。

> 更多详细设计与验收记录见 [`docs/ETLA-ARCHITECTURE.md`](docs/ETLA-ARCHITECTURE.md) 与 [`docs/ETLA-IMPLEMENTATION-STATUS.md`](docs/ETLA-IMPLEMENTATION-STATUS.md)。
