# ETLA-Agent 全栈架构梳理、简历表达与 Agent 工程面试复习手册

> **源码基准**：仓库 `main` 分支最新代码（commit `63fbd15`，Alembic 单头 `b8d4e6f2a537`）  
> **适用目标**：系统复盘 ETLA-Agent 全部核心架构、业务链路与安全工程设计，直接用于**简历编写**与**中/高级 AI Agent 应用开发面试深挖**。  
> **全篇唯一主线**：**如何让 LLM 从「生成建议的聊天框」，走向「有边界、可审计、能安全完成真实数据工程任务的受控系统」？**

---

## 一、项目定位与简历表达策略

### 1.1 项目核心定位

**推荐项目名称**：`ETLA-Agent｜基于 LangGraph 的双引擎数据集成与智能分析平台`

面对 Agent 应用开发岗位，该项目最大的竞争力**不是**「接了大模型 API」，而是**把 LLM 嵌入一条有严格安全边界与工程闭环的数据处理流水线**：

> 数据源接入与元数据探查 → 只读智能分析（NL2SQL）→ 复用分析证据进入迁移规划（LangGraph）→ 静态门禁与不可变版本冻结 → 数据/安全双维人工审批 → 事务性 Outbox + Celery + SeaTunnel 异步受管执行 → 源/目标全表聚合对账 → 不可篡改审计证据链

| 面试官核心考察维度 | 项目中的真实落地点 | 释放的工程信号 |
| --- | --- | --- |
| **Agent 编排与状态机** | LangGraph 7 节点状态机、ReAct Tier-1 只读工具循环、`interrupt` 人工澄清与 `PostgresSaver` 断点续跑、故障诊断 Recovery Agent | 掌握复杂多步有状态 Agent 编排，而非简单单轮 Prompt |
| **幻觉治理与可靠性** | 受管算子注册表硬校验、确定性 HOCON 编译器、确定性 Gate 门禁 + 多表 AST 校验、受控 2 轮反思修复与超时降级 | 明白 **Prompt 只能引导，确定性程序才是真正的边界** |
| **安全边界与治理内核** | `sqlglot` L1–L6 只读网关、双维职责分离审批、SHA-256 内容指纹、PDP、Ed25519 单次能力令牌、五维纯函数预算监督、受管回滚、SHA-256 + Ed25519 审计账本 | 真正理解高风险写操作下 Agent 的权限隔离与防重放设计 |
| **后端与数据工程底座** | FastAPI + SQLAlchemy 2.0 + PostgreSQL (22 表)、Transactional Outbox、Celery Beat/Worker、原子认领 + 操作幂等台账 + 租约 Fencing、分引擎 Qdrant/ES 语义检索 | 能将 Agent 工程化接入真实异步后端与异构数仓生态 |

---

### 1.2 可直接落入简历的项目经历范本

> **ETLA-Agent｜双引擎数据集成与智能分析平台**  
> **角色**：核心开发者（全栈后端 / Agent 架构）  
> **技术栈**：Python、FastAPI、SQLAlchemy 2.0、PostgreSQL、LangGraph、Celery、Redis、Apache SeaTunnel、sqlglot、Qdrant、Elasticsearch、ONNX (`bge-m3`)、Vue 3 + TypeScript
>
> **项目背景**：  
> 传统 ETL 工具只负责数据搬运、NL2SQL 工具只负责查数，且大模型直接操作数据库存在幻觉算子、越权读写与数据口径失真风险。本项目构建集只读智能分析（Analysis）与受控数据迁移（ETL）于一体的双引擎平台，通过统一编排层打通「先查数认知 → 确认规划 → 审批治理 → 受管执行 → 全表对账」全链路闭环。
>
> **核心工作与技术实现**：
> - **LangGraph ETL 方案生成与幻觉治理**：基于 LangGraph 设计 7 节点方案生成状态机，串联需求解析、ReAct Tier-1 只读工具探查、原生 `interrupt` 人工澄清与 `PostgresSaver` 断点恢复；以受管算子注册表拦截幻觉插件，通过确定性 HOCON 编译器与 `sqlglot` AST 多表虚拟 Schema 门禁替代模型自评，结合最多 2 轮局部反思修复、目标表缺失短路及超时保底降级提升收敛稳定性。
> - **跨引擎统一编排（Unified Orchestrator）**：设计 11 态跨引擎状态机协调 `analysis`、`migration`、`hybrid`、`auto` 四种模式；Hybrid 链路复验并零重跑复用前置只读分析证据，规划完成后自动串联门禁冻结与准备单创建，仅保留「确认迁移」与「双维人工审批」两处人工决策，审批全过后单事务行锁自动 Commit 并绑定执行 ID，执行成功后自动触发源/目标全表 `COUNT / NULL COUNT / SUM` 聚合对账，显式分离「执行成功」与「数据一致」。
> - **安全治理内核与可靠异步执行**：严格隔离 Tier-1 只读探查与 Tier-2 写入副作用；构建 5 角色 RBAC、不可变版本与三方 SHA-256 指纹、数据/安全双维职责分离审批、PDP 准入与 5 分钟 Ed25519 单次能力令牌；以 **Transactional Outbox + Celery Beat/Worker + Redis + SeaTunnel** 解耦授权与搬运，落地数据库条件原子认领、操作幂等台账、Worker 租约 Fencing、五维纯函数预算硬中断、影子表原子发布/受管回滚及 SHA-256 哈希链 + Ed25519 签名锚点审计账本。
> - **只读安全问数与语义检索底座**：Analysis Engine 基于 `sqlglot` 构建 L1–L6 只读防线（禁多语句/DDL/DML/危险函数、全表白名单、AST 强注 `LIMIT`、分方言只读超时 fail-closed、独立只读凭据校验）、AST 投影血缘敏感列脱敏及线程独立 `SessionLocal()` 的 SSE 推流；Data Intelligence 以 `MetadataProfile + SemanticOverlay` 融合同名锁定、词法、按引擎分库 Qdrant 语义向量与 ES 仅 L1/L2 值域重合四路信号辅助异构字段映射，并内置连续失败熔断降级。

---

### 1.3 简历与面试的 4 条红线（决定真实可信度）

1. **绝不把技术栈名词当成果**：提到 LangGraph 就要讲清 `interrupt` 节点拆分与 `GenerationState`；提到 Celery 就要讲清 Outbox 双写一致性与消费端幂等；提到脱敏就要讲清 AST 投影血缘而非正则猜列。
2. **诚实区分「默认离线模式」与「可插拔真实组件实测」**：
   - 代码默认 `SEMANTIC_STORE_BACKEND=memory`、`EMBEDDING_BACKEND=fake`、`DATA_PLANE_BACKEND=unavailable`，目的是让离线开发与 CI 零外部依赖跑通全部 647+ 后端测试与 31 个前端测试；
   - 本地 Docker 环境已完整跑通 **PostgreSQL 多表聚合只读问数 → Hybrid 自动编排 → 双维审批 → Celery + SeaTunnel 写入 Doris → 全表对账一致** 以及 **本地 `bge-m3` ONNX (1024d) + 按引擎分库 Qdrant + Elasticsearch** 真实链路；
   - **绝不夸大**成「生产环境支撑千万级日均流量」「企业级高可用集群」。
3. **不虚构不存在的 AI 能力**：
   - `classify_etla_intent()` 是**确定性关键词规则**，不是 LLM 分类器（轻量、零延迟、可解释、易测试）；
   - `SemanticOverlay` 当前是进程内缓存，尚未建独立持久化表；审批后别名回流函数已写好但尚未自动挂载回调。主动说清边界反而显资深。
4. **按四层框架讲述项目**（从业务到工程层层递进）：
   `业务层（为什么双引擎 + Hybrid）` → `Agent 层（LangGraph / ReAct / 幻觉控制 / Recovery）` → `工程与安全层（双维审批 / 令牌 / Outbox / Celery / 租约 / 审计）` → `数据层（元数据认知 / 分引擎四路召回 / AST 脱敏 / 全表对账）`。

---

## 二、系统全景架构与核心边界

### 2.1 五层逻辑架构总览

```mermaid
flowchart TB
    L1["1. 前端展示层 · Vue 3 + TypeScript\nAnalysis / Studio / Versions / Approvals / Runs / Audit"]
    L2["2. API 接入层 · FastAPI (/api/v1)\nJWT 认证 · 5 角色 RBAC · 统一错误体 · 线程安全 SSE"]

    subgraph L3["3. 核心业务层 · api/app/services/"]
        UORC["Unified Orchestrator\netla_orchestrator.py\n跨引擎 11 态总控"]
        ANA["Analysis Engine\n受控只读 NL2SQL + 图表"]
        ETL["ETL Engine\nLangGraph 规划 + 治理内核"]
        REC["Recovery Agent\n故障只读诊断与提案"]
        DI["Data Intelligence（底层共享数据认知能力）\nMetadataProfile + SemanticOverlay + 分引擎 Qdrant/ES"]
        UORC --> ANA
        UORC --> ETL
        ANA --> DI
        ETL --> DI
        REC --> DI
    end

    L4["4. 异步执行层 · api/app/worker/ + execution.py\nTransactional Outbox · Celery Beat/Worker · 租约 Fencing · ToolBroker · SeaTunnel"]
    L5["5. 基础设施层\nPostgreSQL (22 表 + Checkpoint) · Redis · Vault · Qdrant · ES · Source/Target DB"]

    L1 --> L2 --> L3 --> L4 --> L5
```

### 2.2 面试必须先厘清的 4 个架构边界

#### 边界 1：Analysis Engine 与 ETL Engine 是并列双引擎，不是上下游附属
- Analysis 既可独立做源端/目标端只读问数与可视化，也可作为 Hybrid 的前置探索与迁后对账引擎；
- ETL 既可独立完成迁移方案规划与受管发布，也可消费 Analysis 产出的结构化 `AnalysisEvidenceContext`。

#### 边界 2：Data Intelligence 是底层共享认知底座，不是第三套业务引擎
- 统一沉淀物理真值 `MetadataProfile` 与业务词典 `SemanticOverlay`，同时服务于 Analysis（Schema 上下文、表白名单、列敏感分级）与 ETL（异构字段四信号召回）。

#### 边界 3：两个 Orchestrator 名字相近但职责彻底分离（高频必考）

| 维度 | ETL LangGraph Orchestrator | Unified Orchestrator |
| --- | --- | --- |
| 源码路径 | [orchestrator.py](../api/app/services/orchestrator.py) | [etla_orchestrator.py](../api/app/services/etla_orchestrator.py) |
| 管理粒度 | 单次 ETL 方案生成内部（微观 Agent 编排） | 跨 Analysis / ETL / 审批 / 执行 / 对账全生命周期（宏观业务编排） |
| 实现方式 | LangGraph 状态图 + `PostgresSaver` Checkpoint | Python 业务服务 + PostgreSQL `etla_tasks` 11 态状态机 |
| 持久化载体 | `pipeline_runs` + LangGraph Checkpoint 表 | `etla_tasks`（通过外键关联各引擎实体） |
| 角色类比 | 负责出图纸并自检的**专项迁移工程师** | 统筹调研、出图、审批、施工与验收的**总控项目经理** |

#### 边界 4：同步执行 vs 请求级线程流 vs Celery 异步（绝不能答混）

| 执行模型 | 真实机制 | 覆盖的真实业务 |
| --- | --- | --- |
| **HTTP 请求内同步** | FastAPI `def` 路由（Starlette 线程池） | 数据源探查建索引、`POST /pipelines/generate` & `/resume`（LangGraph 调用）、`POST /analysis/sessions/{id}/query`、Unified Orchestrator 调度接口（创建/确认/冻结建单/审批回调 Commit/手动对账）。 |
| **请求级后台线程流（SSE）** | `threading.Thread` + `queue.Queue` + 线程独立 `SessionLocal()` | `POST /analysis/sessions/{id}/query/stream` 实时推送阶段帧；**不走 Celery**，流结束或断连在 `finally` 释放 Session 与只读连接池。 |
| **Celery 后台异步任务** | [celery_app.py](../api/app/worker/celery_app.py) + [tasks.py](../api/app/worker/tasks.py) | 全系统共 **4 个 Celery 任务**：`outbox.dispatch`（Beat 15s）、`execution.run`（Worker 执行 SeaTunnel 并触发 Hybrid 对账）、`maintenance.sweep`（Beat 60s 租约回收 + Hybrid 重启补偿）、`audit.verify`（Beat 300s 证据链全量巡检）。 |

### 2.3 核心持久化数据模型地图（全库 22 张表 + Checkpoint）

- **身份与租户（3）**：`users`、`projects`、`memberships`（5 角色：`maker`、`checker_data`、`checker_security`、`operator`、`auditor`）
- **数据源与元数据（2）**：`datasources`（写凭据 + 独立只读凭据引用 `readonly_credential_ref`）、`metadata_profiles`
- **Analysis Engine（2）**：`analysis_sessions`（强制绑定 `profile_id`）、`analysis_queries`
- **ETL 规划与不可变版本（2）**：`pipeline_runs`、`pipeline_versions`（草稿可编辑，冻结后不可变并锁定 SHA-256 指纹）
- **治理与授权（3）**：`preparations`、`approvals`（数据/安全双槽位）、`capabilities`（Ed25519 单次令牌）
- **受管执行与质量（5）**：`execution_runs`、`run_events`、`run_operations`（幂等台账）、`outbox_events`、`quality_reports`
- **跨引擎总控（1）**：`etla_tasks`（串联 `analysis_session_id` / `pre_analysis_query_id` / `post_analysis_query_id` / `pipeline_run_id` / `pipeline_version_id` / `preparation_id` / `execution_run_id`）
- **审计与评测（4）**：`audit_records`、`audit_chain_heads`、`audit_verifications`、`benchmark_runs`
- **LangGraph Checkpoint 表**：由 `PostgresSaver.setup()` 独立建表维护，`thread_id = str(pipeline_run.id)`。

---

## 三、核心链路 1（P0）：ETL LangGraph 工作流与多表 AST 门禁

> 源码：[pipelines.py](../api/app/api/routes/pipelines.py) · [orchestrator.py](../api/app/services/orchestrator.py) · [agent_tools/](../api/app/services/agent_tools) · [config_renderer.py](../api/app/services/config_renderer.py) · [gate.py](../api/app/services/gate.py) · [query_schema.py](../api/app/services/query_schema.py)

### 3.1 核心问题与整体拓扑

**要解决的核心问题**：如何把模糊的自然语言迁移需求转为可执行、零幻觉的 SeaTunnel HOCON 配置，同时支持缺信息时暂停追问、校验失败时局部自修？

```mermaid
flowchart TD
    S(["START"]) --> PARSE["1. parse_requirement\n内嵌 ReAct 只读探查 (上限 6 次工具)"]
    PARSE --> R1{"存在待澄清问题?"}
    R1 -->|"是 (已收集 < 10 项)"| CLARIFY["2. ask_clarification\nLangGraph interrupt() 存 Checkpoint 暂停"]
    CLARIFY -->|"POST /resume\nCommand(resume=...)"| PARSE

    R1 -->|"否"| MATCH["3. match_operators\nM4 注册表硬校验 (防幻觉算子)"]
    MATCH --> R2{"算子全部受支持?"}
    R2 -->|"否"| E_UNSUP(["END: unsupported"])

    R2 -->|"是"| PLAN["4. generate_plan\n注入分析证据 + 四信号召回 -> EtlPlan"]
    PLAN --> CFG["5. generate_config\n确定性编译 HOCON (不调 LLM)"]
    CFG --> VERIFY["6. verify_plan_and_config\nM5 静态门禁 + 多表 AST 虚拟 Schema"]
    VERIFY --> R3{"通过 / 达上限 /\n目标表不存在短路?"}
    R3 -->|"是"| E_OK(["END: succeeded\n产出 Plan + Config + GateReport"])
    R3 -->|"否 (attempts < 2)"| REPAIR["7. reflect_and_repair\n局部反思修复 (超时保底降级)"]
    REPAIR --> CFG
    VERIFY -.->|"达上限仍有 render_error"| E_FAIL(["ModelOutputInvalid -> failed"])
```

### 3.2 逐环节深度工程设计

1. **`parse_requirement`（内嵌 Tier-1 ReAct 探查闭环）**：
   - 将需求 + 双端 `MetadataProfile` + 历史澄清 + 前置 `analysis_evidence_text` 交给 `run_react_json_loop()`；
   - 仅暴露 **5 个 Tier-1 只读工具**：`list_tables`、`describe_table`、`check_type_compatibility`、`lookup_operator_detail`、`query_dialect_skill`（最多 6 次调用且按 `(tool_name, args)` 去重防死循环），**绝不开放任意 SQL/Python**；
   - 遇到必须由人决定的歧义输出 `pending_questions`；已收集 ≥ 10 项澄清时清空问题强制收敛，防无限追问。
2. **`ask_clarification`（为什么刻意拆成独立节点？）**：
   - 内部调用 LangGraph 原生 `interrupt({"questions": ...})`，恢复时走 `graph.invoke(Command(resume=answers), thread_config)`；
   - **关键细节**：LangGraph 恢复执行时会**从 `interrupt` 所在节点开头重跑**。如果把 `interrupt()` 写在 `parse_requirement` 里，用户每回答一次就会白白重调一次上游 ReAct LLM！拆成独立节点后，恢复时只合并 `clarifications` 字典，零浪费 Token。
3. **`match_operators`（Prompt 引导 + 注册表硬裁决）**：
   - 服务端逐一查 `get_operator(operator_id)` 校验 [catalog.py](../api/app/registry/catalog.py)，任何未注册算子直接判 `supported=False` 终止。
4. **`generate_plan`（语义候选证据 + 服务端防篡改覆写）**：
   - 当源/目标均为物理表且启用语义检索时，先对同名同类型同敏感度列确定性锁定，再调用 `MappingCandidateRetriever.retrieve()` 获取异构列四信号候选矩阵并写入 Prompt（**候选只作参考证据，最终仍须过 Gate**）；
   - 产出 `EtlPlan` 后，服务端**强制覆盖写死** `source_datasource_id`、`target_datasource_id` 与 `quality_rules=[]`，堵死提示词注入篡改目标库的风险。
5. **`generate_config`（为什么不让 LLM 直接写 HOCON？）**：
   - 调用 `render_seatunnel_config()` 确定性编译，凭据全部替换为 `${SOURCE_*} / ${TARGET_*}` 占位符，表名/SQL 严格转义。
   - **工程分离原则**：LLM 擅长语义理解产出结构化 IR（`EtlPlan`），确定性编译器擅长保证零语法错误和凭据隔离。
6. **`verify_plan_and_config` + `reflect_and_repair`（确定性自检 + 多表 AST + 工程防超时）**：
   - 调用 `run_gate()` 做 5 项静态校验（算子合规、Schema 对齐、类型兼容、敏感级与脱敏、配置规范）；
   - **多表 JOIN / 聚合直写支持（`query_schema.py`）**：单表门禁直接查物理列，多表 JDBC `query`（如 `fact_sales JOIN dim_product JOIN dim_region GROUP BY ...`）没有物理表。`extract_jdbc_query_schema()` 先过 `validate_readonly_sql()` 校验只读与表白名单，再遍历 `SELECT` 投影（禁止多表 `SELECT *` 与无别名聚合），递归验证每个 `exp.Column` 存在，并确定性推导输出列类型（`COUNT→BIGINT`、`SUM` 继承数值族、`AVG→DOUBLE`）与最高敏感级，产出与物理表同构的虚拟 Schema 交给门禁校验！
   - **两道防超时工程护栏**：
     1. **目标表不存在短路**：目标库已探查但 `plan.target_table` 物理不存在时，反思修复不可能凭空变出目标表，直接短路退出循环并附带现有表清单和建表提示；
     2. **修复超时降级保底**：`reflect_and_repair` 最多 2 轮，若 LLM 超时或不可用，捕获 `AppError` 保留上游已产出方案与 Gate 报告而不整单失败（仅在达上限后仍存在 `render_error` 时抛 `ModelOutputInvalid` 收敛为 `failed`）。

### 3.3 `GenerationState` 与断点持久化
- 共 **24 个严格 JSON 可序列化字段**（稳定输入、双端上下文、澄清问答、算子步骤、方案配置产物、门禁与修复历史、工具调用轨迹、跨引擎分析证据与语义检索指标）；
- 生产通过 `PostgresSaver` 单例连接池（`autocommit=True`、`row_factory=dict_row`）按 `thread_id = str(run.id)` 持久化断点，单测使用 `InMemorySaver`。

---

## 四、核心链路 2（P0）：Unified Orchestrator 跨引擎与 Hybrid 闭环

> 源码：[etla_task.py](../api/app/models/etla_task.py) · [etla_orchestrator.py](../api/app/services/etla_orchestrator.py) · [routes/orchestrator.py](../api/app/api/routes/orchestrator.py)

### 4.1 入口模式与 `EtlaTask` 关联全景

- 4 种模式：`analysis`（纯只读分析）、`migration`（独立迁移规划，保留人工冻结/审批/Commit）、`hybrid`（分析 → 确认 → 自动冻结建单 → 双维审批 → 自动 Commit 执行 → 全表对账）、`auto`（基于关键词规则 `classify_etla_intent()` 自动路由）。
- `EtlaTask` 作为跨引擎总控表，通过外键串联 6 类核心对象，并记录 `step_log`、`analysis_evidence` 与 `reconciliation_report`：

```mermaid
flowchart LR
    TASK["EtlaTask\n(11 态总控 + step_log)"]
    AQ["AnalysisSession /\nAnalysisQuery"]
    PR["PipelineRun\n(LangGraph 规划)"]
    PV["PipelineVersion\n(不可变冻结版本)"]
    PREP["Preparation\n(风险与双维审批单)"]
    RUN["ExecutionRun\n(SeaTunnel 执行)"]
    REC["ReconciliationReport\n(全表聚合对账)"]

    TASK --> AQ
    TASK --> PR
    TASK --> PV
    TASK --> PREP
    TASK --> RUN
    TASK --> REC
```

### 4.2 Hybrid 五阶段自动协调（仅保留 2 处人工决策）

```mermaid
flowchart TD
    S0["创建任务 / from-analysis 零重跑复用"] --> S1["阶段 1: 源端只读分析\nanalyzing_source"]
    S1 --> C1{"分析成功?"}
    C1 -->|"否"| F1(["failed · 严禁绕过"])
    C1 -->|"是"| S2["awaiting_confirmation\n[人工决策 #1] 确认迁移需求"]

    S2 --> S3["阶段 2: 注入 AnalysisEvidenceContext\n调用 ETL LangGraph 生成方案"]
    S3 --> C2{"规划结果"}
    C2 -->|"需澄清"| S2
    C2 -->|"异常"| F2(["failed"])
    C2 -->|"成功"| S4["阶段 3: 自动 Gate + 冻结版本 + 建 Preparation"]

    S4 --> C3{"Gate 通过?"}
    C3 -->|"否"| R1(["rejected · 不建准备单"])
    C3 -->|"是"| S5["awaiting_approval\n[人工决策 #2] DATA + SECURITY 双维审批"]

    S5 --> C4{"审批回调判定"}
    C4 -->|"单维通过"| S5
    C4 -->|"任一拒绝"| R2(["rejected · 禁 Commit"])
    C4 -->|"双维全过"| S6["阶段 4: 行锁 + commit=False 单事务自动 Commit\n同事务绑定 execution_run_id"]

    S6 --> S7["executing_migration\nCelery Worker + SeaTunnel 执行"]
    S7 --> C5{"ExecutionRun 终态?"}
    C5 -->|"FAILED/CANCELLED"| F3(["failed · 禁对账"])
    C5 -->|"SUCCEEDED"| S8["阶段 5: reconciling_target\n源/目标全表 COUNT / NULL / SUM 对账"]
    S8 --> S9(["succeeded\nstatus 与 consistent 独立表达"])
```

### 4.3 五个关键工程亮点（面试加分项）

1. **前置分析防绕过与零重跑复用**：
   - 前端从 Analysis 一键转 Hybrid 调 `POST /orchestrator/tasks/from-analysis` 直接复用已有成功 `AnalysisQuery`（零重复调 LLM 查库）；
   - 但后端绝不信任前端传入摘要：`confirm_hybrid_migration()` 与 `retry_task()` 均强制调用 `_require_succeeded_pre_analysis()` 回库核验项目归属、数据源归属与 `status == succeeded`。
2. **澄清恢复自动续推**：
   - 若 Hybrid 规划触发 LangGraph `interrupt`，用户在 Studio 回答后调 `/pipelines/{id}/resume`，路由层在恢复成功后自动回调 `advance_hybrid_after_pipeline_resume()` 补完自动 Gate 冻结与准备单创建。
3. **并发双维审批防重复 Commit 与防丢关联**：
   - `advance_hybrid_after_approval()` 在 PostgreSQL 下对 `EtlaTask` 与 `Preparation` 加 `SELECT ... FOR UPDATE` 行锁，先查 `ExecutionRun.preparation_id` 无既有记录，再以 **`commit=False`** 调用 `commit_preparation()`；
   - `ExecutionRun`、`Capability`、`OutboxEvent`、`Preparation(committed)` 与 `EtlaTask.execution_run_id` **在同一事务内原子提交**，绝不出现「任务提交了但 Hybrid 没绑上 ID」或「两人同时点通过导致双执行」。
   - 非 Hybrid 准备单无关联 `EtlaTask`，双维审批后照旧停在 `approved` 等待操作员人工 `POST /commits`，零侵入原有流程。
4. **全表聚合对账（含多表子查询对账）与语义分离**：
   - 绝不用限量预览行冒充全表统计：对源端（单表或 `FROM (<jdbc_query>) AS __reconcile_src` 只读子查询）与目标端分别走 `sqlglot` 安全网关与只读账号执行全表 `COUNT(*)`、映射列 `NULL COUNT` 与数值列 `SUM`；
   - 非数值列或无法比较项明确标 `unavailable` 并给出原因，绝不伪造一致；
   - **严格分离状态边界**：`EtlaTask.status == "succeeded"` 表示整个编排与对账流程跑完，`reconciliation_report.consistent` 单独表示数据是否一致。
5. **崩溃重启自愈补偿**：
   - Celery Beat 每 60s 触发 `maintenance.sweep` 调用 `recover_hybrid_tasks(db)`，扫描滞留在 `awaiting_approval` / `executing_migration` / `reconciling_target` 的 Hybrid 任务，对照库里真实的 `Preparation` 与 `ExecutionRun` 状态自动补推进，API 或 Worker 任意重启都不会永久卡死。

---

## 五、核心链路 3（P0）：安全治理内核、Outbox 与 Celery 异步执行

> 源码：[versioning.py](../api/app/services/versioning.py) · [approval.py](../api/app/services/approval.py) · [pdp.py](../api/app/services/pdp.py) · [capability.py](../api/app/services/capability.py) · [commit.py](../api/app/services/commit.py) · [outbox.py](../api/app/services/outbox.py) · [execution.py](../api/app/services/execution.py) · [budget.py](../api/app/services/budget.py) · [rollback.py](../api/app/services/rollback.py) · [audit.py](../api/app/services/audit.py)

### 5.1 六道纵深安全防御内核（把 Agent 关进笼子）

| 防线 | 核心设计（源码级细节） | 挡住什么风险 |
| --- | --- | --- |
| **1. RBAC + 不可变版本指纹** | 5 角色按路由硬隔离；草稿冻结后不可修改，按规范 JSON 计算 SHA-256 `content_hash` | 越权操作、审批通过后偷换配置 |
| **2. 双维职责分离审批** | `CHECKER_DATA` + `CHECKER_SECURITY` 独立槽位；硬拦截申请人自批、一人占两槽、准备单过期审批 | 单人闭环放行高危写库 |
| **3. 三方指纹 + PDP + Ed25519 单次令牌** | Commit 重算内容指纹核对 Version/Preparation/调用方三方一致；`PDP` 只按 `(subject, tool, env, artifact)` 四维短路判定不掺杂业务语义；签发 5 分钟 Ed25519 紧凑令牌（`header.payload.sig` 覆盖四维绑定 + TTL），消费走 `UPDATE ... WHERE consumed=false` 检查 `rowcount==1`，细分为 6 类错误码 | 篡改制品、令牌重放、绕过准入策略 |
| **4. 五维纯函数预算监督** | 运行期轮询实时判定 `max_rows / max_bytes / max_duration_seconds / max_amplification_ratio / max_reject_ratio`；纯函数可复现；显式区分 `None`（未观测）与 `0`、排除 Python `bool`（防 `True==1` 误杀）；越界立刻硬中断并只落数字快照不记原始行 | 大表失控写爆目标库、事后才发现超标 |
| **5. 影子表原子发布与受管回滚** | SeaTunnel 先写 `target__shadow_vN`，质量分流通过后原子 `REPLACE` 换表；回滚仅执行 Prepare 时已批准的 `discard-shadow`（接口不接受外部传表名），且**先校验是否已 `swap=true`**（换表后影子表名下是旧正式表，拒绝删除防误删上一版生产数据！），走 `run_operations` 幂等台账 | 脏数据污染正式表、误删生产旧表、重复 DROP |
| **6. 不可篡改审计证据账本** | 每条记录按固定 `HASH_FIELD_ORDER`（不用 `sort_keys`、强制 UTC 微秒格式）连同 `prev_hash` 做 SHA-256 哈希链，第三方可离线独立复算；按批用 Ed25519 给链头签检查点（防“能改库就整条重算”）；`record_audit()` 不自提交，与业务事实同事务落盘；启动与每 300s 自动全链巡检 | 事后篡改审批/执行证据、业务成功但漏审计 |

### 5.2 为什么必须用 Transactional Outbox + Celery？

**不能在 FastAPI 里同步跑 SeaTunnel**：迁移耗时数秒到数十分钟，同步请求会超时断开、无法管理并发与重启恢复。  
**不能简单「写 DB 后 `.delay()` 发 Redis」**：
- 先写库后发消息 → DB Commit 后进程崩溃，留下一条 `pending` 死单没人消费；
- 先发消息后写库 → DB 回滚但 Worker 已启动，查不到 `ExecutionRun`。

**本项目解法**：在 `commit_preparation()` 的**同一个 PostgreSQL 事务**内落盘 5 件事（Hybrid 模式下为 6 件事）：
`ExecutionRun(pending)` + `Capability` + `OutboxEvent(pending)` + `Preparation(committed)` + `AuditRecord`（+ 绑定 `EtlaTask.execution_run_id`）——要么全部提交，要么全部回滚。

```mermaid
sequenceDiagram
    participant API as FastAPI 控制面
    participant PG as PostgreSQL
    participant BEAT as Celery Beat (15s/60s)
    participant REDIS as Redis Broker
    participant WKR as Celery Worker
    participant ST as SeaTunnel & Target DB

    API->>PG: 单事务写 ExecutionRun + Capability + Outbox + Audit
    PG-->>API: Commit 成功

    BEAT->>PG: 扫描 PENDING 且 available_at <= now 的 Outbox
    PG-->>BEAT: 返回待发事件
    BEAT->>REDIS: execute_run.delay(run_id) (仅传瘦消息 ID)
    BEAT->>PG: 标记 Outbox DISPATCHED

    REDIS->>WKR: 投递 execution.run(run_id)
    WKR->>PG: claim_run() 条件原子 UPDATE pending -> running
    PG-->>WKR: rowcount == 1 (抢单成功)
    WKR->>PG: 回库读取 Outbox ExecutionCommand & 原子消费单次令牌
    WKR->>ST: submit_job_once() 提交作业 + 心跳续租 + 五维预算监督
    ST-->>WKR: 写入影子表 -> 质量校验 -> 原子 Swap 发布
    WKR->>PG: fenced_update() 写终态、RunEvent、质量报告 -> 回调 Hybrid 对账
```

### 5.3 消费端三道防重放与防脑裂防线

Outbox 保证的是 **At-Least-Once（至少一次投递）**，消费端必须兜底重复投递与 Worker 崩溃：

1. **防线一 · 条件原子认领（`claim_run()`）**：`UPDATE execution_runs SET status='running', worker_lease_owner=:wid ... WHERE id=:rid AND status='pending'`，仅 `rowcount == 1` 的唯一 Worker 继续执行，其余直接回滚退出。
2. **防线二 · 副作用幂等台账（`run_operations`）**：向 SeaTunnel 提交作业（`data-plane.submit-job`）和受管回滚（`data-plane.discard-shadow`）均受 `(run_id, operation_key)` 唯一约束保护。若已成功则复用结果；若上次提交时崩溃导致状态不明，转为失败交人工核查，**绝不盲目重放造成重复写库**。
3. **防线三 · Worker 租约心跳与 Fencing + 周期巡检**：
   - 运行期定时续期 `lease_expires_at` / `heartbeat_at`；
   - 所有状态写回必须走 `fenced_update()`（校验 `worker_lease_owner == 当前 Worker`），防止假死 Worker 复活后把已被回收/取消的任务写脏；
   - `maintenance.sweep`（每 60s）统一回收失联租约、收敛异常运行并触发 `recover_hybrid_tasks()`。
4. **DataPlane 适配器解耦**：[execution.py](../api/app/services/execution.py) 仅面向 `DataPlane` Protocol 编程，运行时按配置切换 `SeaTunnelDataPlane` 或 `UnavailableDataPlane`。

---

## 六、核心链路 4（P1）：Analysis Engine 只读安全问数与线程安全 SSE

> 源码：[routes/analysis.py](../api/app/api/routes/analysis.py) · [runtime.py](../api/app/services/analysis/runtime.py) · [engine.py](../api/app/services/analysis/engine.py) · [sql_guard.py](../api/app/services/analysis/sql_guard.py) · [executor.py](../api/app/services/analysis/executor.py) · [analyzer.py](../api/app/services/analysis/analyzer.py)

```mermaid
flowchart TD
    REQ["POST /analysis/sessions/{id}/query/stream\n主线程: JWT + 项目权限 + 上下文重验"]
    REQ --> PRE["校验绑定 Profile 有效 + 非空白名单\n校验独立只读账号指纹 != 主写账号 (fail-closed)"]
    PRE --> TH["后台线程 + 独立 SessionLocal()\n(绝不跨线程共享 Session, queue.Queue 推 SSE)"]
    TH --> GEN["LLM 生成只读 SELECT SQL"]
    GEN --> GUARD{"L1-L4 sqlglot AST 安全网关\n单语句 / 禁写与危险函数 / 白名单 / 强注 LIMIT"}
    GUARD -->|"拦截"| BLK(["blocked · 0 轮纠错 + 审计"])
    GUARD -->|"通过"| DB["L5 EXPLAIN + L6 分方言只读/超时\n显式事务执行 + finally 强制 rollback"]
    DB -->|"SQLAlchemy 报错"| ERR{"权限不足 或\nattempts >= 2?"}
    ERR -->|"是"| FAIL(["failed · 权限不足 0 轮快败"])
    ERR -->|"否"| FIX["LLM 反思纠错 SQL"] --> GUARD
    DB -->|"成功"| MASK["mask_result_rows()\nAST 投影血缘 + 全量行兜底脱敏"]
    MASK --> STAT["确定性统计 + ChartSpec (kpi/bar/line/pie/table)\n落库 + 审计 + finally 释放 Session 与只读引擎"]
```

### 面试必讲的 4 个深度设计点

1. **L1–L6 全链路确定性只读防线（绝不依赖正则或 LLM 自觉）**：
   - **L1**：`sqlglot` 解析，拒空 SQL、多语句、MySQL 可执行条件注释 `/*!...*/` 及未知语法节点 `exp.Command`；
   - **L2**：顶层仅允许 `Select / Union / Intersect / Except`，遍历整棵 AST 封杀 30+ 写/DDL/DCL/锁/管理节点与 30+ 危险函数（`SLEEP / PG_SLEEP / LOAD_FILE / DBLINK / XP_CMDSHELL` 等）；
   - **L3**：递归提取全部真实表引用（涵盖 `FROM / JOIN / 逗号多表 / CTE / 子查询 / UNION / Schema 前缀`），封杀 `information_schema / pg_catalog / mysql` 等系统 schema，空白名单一律 fail-closed；
   - **L4**：在 AST 层强制注入或收紧 `LIMIT`，并用 `sqlglot` 重新渲染标准 SQL（天然剥离所有注释）；
   - **L5–L6**：`EXPLAIN` 预检 + 分方言数据库级只读/超时保护（任一设置失败即 fail-closed）+ 强制要求独立只读账号且指纹不得与主写账号相同 + 显式事务 `finally rollback`。
2. **智能分级纠错边界**：安全网关拦截（`blocked`）**0 轮重试**（不给 LLM 试探绕过防线的机会）；数据库 `permission denied` **0 轮快败**（改 SQL 救不了缺授权）；仅普通语法/列名报错允许 LLM 反思纠错最多 2 轮。
3. **AST 投影血缘敏感列脱敏（`mask_result_rows`）**：
   - 早期按“前 10 行采样猜敏感列”存在两大漏洞：字段起别名（`SELECT customer_phone AS contact`）绕过表定义，以及前 10 行为空但第 11 行起有手机号；
   - 改造后优先解析 `sqlglot` AST `SELECT` 投影，把源列在 `MetadataProfile` 中的 L3/L4 敏感级沿别名与表达式传递到结果列，无法确认来源的表达式走保守脱敏，同时遍历全量结果行兜底；并精准放行普通业务维度名（如 `region_name`、`product_name`）与日期函数防止过度误杀。
4. **SSE 数据库 Session 线程安全**：
   - 后台流式线程绝不复用 FastAPI 依赖注入的请求级 `Session`，而是只传递原始 ID，在线程内独立创建 `SessionLocal()` 并重新查询 ORM 对象，无论正常完成、查询报错还是客户端中途断开，均在 `finally` 中安全关闭 Session 并 `dispose()` 只读引擎。

---

## 七、核心链路 5（P1）：Data Intelligence 语义底座与 Recovery 诊断 Agent

### 7.1 Data Intelligence：分引擎存储与四信号异构映射检索

> 源码：[semantic/runtime.py](../api/app/services/semantic/runtime.py) · [overlay.py](../api/app/services/semantic/overlay.py) · [retriever.py](../api/app/services/semantic/retriever.py) · [http_stores.py](../api/app/services/semantic/http_stores.py)

1. **物理真值与业务词典分离**：`MetadataProfile` 是数据库实时探查的唯一物理真值；`SemanticOverlay` 挂载业务注释与同义词别名，合并为 `UnifiedColumnDoc` 并按 `name / description / alias` 多 Facet 展开向量化（本地 `bge-m3` ONNX 1024 维 / OpenAI 兼容 / 离线 `fake`）。
2. **PII 严防泄露到搜索引擎**：`merge_profile_with_overlay()` 硬拦截所有 L3/L4 敏感列并做二次 PII 复核，**仅 L1/L2 低基数安全枚举值**允许进入 Elasticsearch（`value.raw` 做精确枚举交集，`value` 做文本分词）。
3. **按数据库引擎分库隔离 + 四维作用域过滤**：
   - Qdrant 按引擎分集合：`etl_columns_v1_mysql`、`etl_columns_v1_postgresql`、`etl_columns_v1_doris`；
   - Elasticsearch 按引擎分索引：`etl_value_catalog_v1_mysql`、`etl_value_catalog_v1_postgresql`、`etl_value_catalog_v1_doris`；
   - 检索强制携带四维 `MetadataScope` 过滤（`tenant_id / project_id / datasource_id / profile_id`），并写入人类可读 `datasource_name` 与 `engine` 元数据，彻底防止跨租户、跨数据源与旧快照污染。
4. **四路信号融合与熔断平滑降级（`MappingCandidateRetriever`）**：
   - ① 同名 + 类型兼容 + 敏感度一致 → **确定性预锁定**（直接跳过向量检索）；
   - ② 词法归一化相似度（拆下划线/驼峰 Jaccard）；
   - ③ Qdrant 多 Facet 语义向量召回；
   - ④ ES L1/L2 值域重合度（专治 `col_01 / flag_x` 这类无语义暗码列）；
   - 叠加 `field_mapping.py` 类型兼容规则自动预推白名单转换（如 `cast_bigint`、`cast_date`、`cast_decimal(18,2)`）；
   - **轻量熔断器**：外部 Qdrant/ES/Embedding 连续失败 3 次自动打开熔断冷却 60s，平滑退化为确定性 + 词法匹配，绝不拖垮主 ETL 规划链路。

### 7.2 辅助闭环：Recovery 故障诊断与恢复提案 Agent

> 源码：[recovery_agent.py](../api/app/services/recovery_agent.py)（路由 `POST /runs/{id}/diagnose` 与 `.../apply`）

- **严格只读权限隔离**：仅允许对 `FAILED / CANCELLED` 运行诊断；装配 **8 个 Tier-1 只读工具**（3 个运行诊断工具 `get_run_failure_context / get_quality_reject_summary / inspect_version_plan` + 5 个 Schema 发现工具），**无任何能力令牌，看不到任何写工具**；
- **收敛根因与受控补丁**：输出 8 类结构化根因，但**仅 3 类**（`type_mismatch / mapping_error / operator_config`）允许附带 `PlanPatch`，其余一律剥离补丁仅给人工排查建议；携带补丁时先在服务端合并渲染并预跑静态 Gate；
- **不可变提案与安全采纳**：提案随只增不改的 `run.diagnosed` 事件冻结在 `run_events`；人工采纳时**原冻结版本一字不动**，只生成一条新草稿 `PipelineVersion`，新草稿必须重新走完冻结、准备单与双维人工审批才能执行。

---

## 八、面试实战：口述模板、高频追问 Q&A 与代码自检地图

### 8.1 两档口述模板

#### 30 秒电梯版（开场自我介绍 / 项目概览）
> 「ETLA-Agent 是我做的一个双引擎智能数据平台，把自然语言只读分析（Analysis）和受管数据迁移（ETL）收口到同一套编排框架里。它的核心不是简单调 LLM，而是解决**大模型介入真实数据工程时的可靠性与安全边界问题**：上层用 LangGraph 和 Unified Orchestrator 编排探查、澄清、方案生成和跨引擎全表对账；中间用受管算子注册表、`sqlglot` AST、双维审批、Ed25519 单次能力令牌管住权限和幻觉；底层用事务性 Outbox + Celery + SeaTunnel + 租约 Fencing 做可靠的异步执行和审计证据链。」

#### 2 分钟深度版（被问「讲讲从一句需求到真实迁移落库的完整链路」）
> 「我把整条链路分成四层来解耦：
> 1. **第一层是前置只读分析与认知底座**。数据源接入后先探查落库 `MetadataProfile`，同时按引擎写入 Qdrant 语义向量与 ES（仅 L1/L2 枚举值，L3/L4 硬拦截）。用户可以用自然语言先查源库质量，Analysis Engine 通过 `sqlglot` AST L1–L6 网关、独立只读账号与 AST 投影血缘脱敏保证绝对只读与隐私安全。
> 2. **第二层是 ETL LangGraph 方案生成**。确定迁移后，Unified Orchestrator 回库复验前置分析结果并将其作为结构化证据注入 LangGraph。状态机里先走 ReAct 只读工具探查，缺信息用原生 `interrupt` 加 `PostgresSaver` 断点暂停（刻意拆成独立节点避免恢复重跑 LLM）；接着用受管算子注册表拦截幻觉插件，结合四信号语义检索生成 `EtlPlan`，再由确定性编译器渲染 SeaTunnel HOCON，过静态 Gate 门禁（含多表 JOIN 的 AST 虚拟 Schema 推导），不通过最多反思修复两轮。
> 3. **第三层是安全治理与自动编排衔接**。Hybrid 模式下方案生成后自动完成 Gate、版本冻结（算 SHA-256 指纹）与准备单生成，进入数据与安全双维人工审批。两项全部通过后，Unified Orchestrator 加行锁复核三方指纹、PDP 和能力令牌，以 `commit=False` 在**同一事务**内完成 Commit 并绑定 `execution_run_id`。
> 4. **第四层是可靠异步执行与迁后对账**。Commit 通过事务性 Outbox 把 `ExecutionRun`、单次能力令牌、待投递事件和哈希链审计记录同事务写进 PostgreSQL；Celery Beat 定时扫描 Outbox 发瘦消息 `run_id` 给 Redis；Worker 原子条件更新认领任务，靠 `run_operations` 幂等台账、租约心跳 Fencing 与五维纯函数预算监督驱动 SeaTunnel 写入影子表并原子 Swap 发布。成功后自动回调执行源/目标全表 `COUNT / NULL COUNT / SUM` 对账，并把『流程成功』和『数据一致』分开落盘；即使中途进程重启，60s 巡检也会自动补推进。」

---

### 8.2 面试官高频刁钻追问 Q&A（12 题）

1. **Q：为什么不用一个大 Prompt 直接让大模型输出 SeaTunnel 配置？**  
   A：五点刚需：① 需要结构化 `EtlPlan` 作为门禁校验、审批展示与血缘的中间契约；② 必须通过注册表代码硬拦截幻觉算子；③ HOCON 语法、凭据占位和影子表名应由确定性编译器 100% 保证；④ 缺信息需 `interrupt` 断点追问；⑤ 失败需确定性 Gate 驱动精准局部修复而非盲目重生成。
2. **Q：LangGraph 里为什么要把 `ask_clarification` 从 `parse_requirement` 拆成两个节点？**  
   A：LangGraph `Command(resume=...)` 恢复时会从 `interrupt()` 所在节点开头重跑。拆开后恢复只重跑轻量的答案合并逻辑，零重复调用昂贵的 ReAct LLM。
3. **Q：为什么有了 LangGraph，还要单独写一个 `Unified Orchestrator`？**  
   A：职责与周期完全不同。LangGraph 管的是秒级单引擎方案生成内部状态；Unified Orchestrator 管的是跨 Analysis/ETL/长周期人工审批/异步执行/全表对账的宏观业务状态，实体跨越 6 张表并需对接回调与重启巡检，拆层后两个引擎保持松耦合。
4. **Q：Hybrid 模式下怎么防止前端伪造分析结论，或者绕过失败的分析直接迁库？**  
   A：绝不信任前端传入摘要。`confirm_hybrid_migration()` 和 `retry_task()` 都会按 `EtlaTask.pre_analysis_query_id` 回库强制校验项目归属、数据源归属和 `AnalysisQuery.status == succeeded`。
5. **Q：两位审批人同一毫秒点击「通过」，会不会触发两次 Commit 跑两遍 SeaTunnel？**  
   A：不会。`advance_hybrid_after_approval()` 对 `EtlaTask` 与 `Preparation` 加 `SELECT ... FOR UPDATE` 行锁，检查 `ExecutionRun.preparation_id` 无既有记录，再以 `commit=False` 与 `execution_run_id` 绑定在同一事务提交，后到的请求会看到状态已变迁直接幂等返回。
6. **Q：为什么不直接在 Commit 接口里写完 DB 就调 `execute_run.delay()`？**  
   A：存在双写不一致窗口（DB 提交后崩溃产生死单，或先发 Redis 后 DB 回滚产生幽灵任务）。Transactional Outbox 把业务记录与待发事件写进同一 PostgreSQL 事务，靠 Beat 轮询保底投递。
7. **Q：那 Outbox 是不是保证了严格的 Exactly-Once？**  
   A：不是，诚实讲 Outbox 保证的是 **At-Least-Once**（比如发完 Redis 没来得及标 `DISPATCHED` 就崩了会重发）。我们靠消费端三道防线收敛副作用：`claim_run()` 条件原子更新抢单、`run_operations` `(run_id, operation_key)` 唯一约束幂等台账、以及 `ExecutionCommand` 里的单次消费 Ed25519 能力令牌。
8. **Q：Worker 执行到一半 OOM 假死，另一个 Worker 接管后旧 Worker 又活过来了怎么办？**  
   A：这就是租约 Fencing（栅栏）解决的脑裂问题。Worker 持有 `worker_lease_owner` 和租约过期时间并定期续租，所有状态写回必须走 `fenced_update()` 校验自己仍是当前租约持有者，失去租约的旧 Worker 写不脏新状态；超时失联任务由 `maintenance.sweep` 统一回收。
9. **Q：已经 `swap=true` 发布正式表了，操作员点「回滚」会发生什么？**  
   A：会被直接拒绝（`RollbackUnavailable`）。因为换表后影子表名下躺着的是被换下来的上一版正式表数据，再执行 `discard-shadow` 删影子表等于误删上一版生产数据。回滚前必须核对未发布状态，且调用方无权传表名，只能按 Prepare 批准的方案幂等清理。
10. **Q：NL2SQL 怎么防 `SELECT customer_phone AS c1` 绕过脱敏，以及怎么防越权查 `information_schema` 或 `PG_SLEEP(60)`？**  
    A：脱敏不靠正则也不靠前 10 行采样，而是解析 `sqlglot` AST `SELECT` 投影，把源列 L3/L4 敏感级沿别名和表达式传递到输出列，再配合全量结果行兜底；越权与 DoS 通过 AST 递归遍历整棵语法树，封杀系统 schema、30+ 危险函数和一切写/DDL 节点，外加独立只读账号指纹校验和数据库级只读/超时 fail-closed。
11. **Q：为什么 Elasticsearch 里只存 L1/L2 列的值，不存 L3/L4？如果向量库挂了会影响主流程吗？**  
    A：L3/L4 含手机号/身份证等敏感信息，进搜索引擎会造成脱敏之外的二次数据泄露，因此在 `merge_profile_with_overlay()` 阶段硬拦截；如果 Qdrant/ES/Embedding 挂了，`MappingCandidateRetriever` 连续失败 3 次触发 60s 熔断，自动降级为确定性同名 + 词法匹配，不影响 ETL 方案生成主链路。
12. **Q：为什么审计账本有了 SHA-256 哈希链，还要周期做 Ed25519 签名检查点？**  
    A：纯哈希链只能发现单条篡改，但拥有数据库写权限的攻击者可以篡改某条后把后面整条链全部重算一遍。加上周期 Ed25519 私钥签名检查点后，没有私钥就无法伪造自洽链；同时哈希配方和固定字段序公开，第三方导出报告后可完全离线独立验真。

---

### 8.3 代码级考前复习地图（必看 6 大入口 + 自检六问）

面试前花 2 小时按顺序通读这 6 个入口函数，对每个入口回答下面 **6 个问题**，即可做到任意追问都不慌：

1. **ETL LangGraph 状态机**：[orchestrator.py](../api/app/services/orchestrator.py) → `build_generation_graph()`
2. **多表 JDBC AST 门禁**：[query_schema.py](../api/app/services/query_schema.py) → `extract_jdbc_query_schema()` 与 [gate.py](../api/app/services/gate.py) → `run_gate()`
3. **跨引擎 Hybrid 总控**：[etla_orchestrator.py](../api/app/services/etla_orchestrator.py) → `confirm_hybrid_migration()`、`advance_hybrid_after_approval()`、`sync_hybrid_task_for_execution()`
4. **单事务 Commit 与异步执行**：[commit.py](../api/app/services/commit.py) → `commit_preparation()` 与 [execution.py](../api/app/services/execution.py) → `run_execution()`
5. **只读安全问数与脱敏**：[sql_guard.py](../api/app/services/analysis/sql_guard.py) → `validate_readonly_sql()` 与 [executor.py](../api/app/services/analysis/executor.py) → `execute_readonly_query()` / `mask_result_rows()`
6. **四信号语义检索**：[retriever.py](../api/app/services/semantic/retriever.py) → `MappingCandidateRetriever.retrieve()`

> **每个入口的考前自检六问**：
> 1. **入口与校验**：输入从哪来？在边界上拦截了哪些非法权限、状态或数据？
> 2. **状态流转**：核心状态载体是什么？有哪些合法与非法状态变迁？
> 3. **事务边界**：哪些表操作必须在同一 PostgreSQL 事务内提交？为什么？
> 4. **AI 边界**：哪些事交给 LLM，哪些事坚决交给确定性代码裁决？
> 5. **故障兜底**：模型超时、审批并发、消息重发、Worker 假死、外部检索挂掉时各自怎么降级或恢复？
> 6. **Trade-off**：为什么不用更简单的方案？当前实现的边界与未来演进方向是什么？
