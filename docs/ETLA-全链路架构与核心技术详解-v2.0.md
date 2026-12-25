# ETL-Agent v2.0 全链路架构与核心技术详解

> 本文档面向源码深入理解、系统架构复盘与技术面试表达，完整梳理 **ETL-Agent v2.0** 的端到端业务链路、调用顺序、数据流与核心工程技术点。
>
> **一句话定位**：一个**「受管安全内核 + 闭环 Agent 智能决策 + 分布式可靠执行」**的生产级 ETL 数据集成平台。它将自然语言驱动的 ReAct 探查、反思自检、故障诊断能力，严格约束在确定性门禁、不可变版本、双维独立审批、单次能力令牌与影子表原子发布的护栏之内。

---

## 1. 系统总体架构与技术栈

### 1.1 四层分层架构

```mermaid
flowchart TD
    subgraph L1["1. 表现层（Vue 3 + TypeScript）"]
        FE1["Studio 工作台 / Agent 轨迹"]
        FE2["版本门禁 / 双维审批台"]
        FE3["运行中心 / AI 故障诊断 / 审计台"]
    end

    subgraph L2["2. Agent 智能层（LangGraph + Tool Calling）"]
        AG1["Tier 1 只读探查 ReAct\n5 个 Schema/方言工具"]
        AG2["interrupt 澄清续跑\nPostgresSaver"]
        AG3["门禁反思自修复\nverify <-> repair"]
        AG4["故障诊断恢复 Agent\n提案 -> 新草稿"]
    end

    subgraph L3["3. 安全与治理控制面（FastAPI + PostgreSQL）"]
        GV1["M2/M13 凭据隔离\n只读探查与敏感分级"]
        GV2["M4/M5 算子白名单\n确定性门禁与 SHA256 冻结"]
        GV3["M6/M7 双维审批 SoD\nPDP + Ed25519 令牌 + Broker"]
        GV4["M11 证据账本\n哈希链与签名检查点"]
    end

    subgraph L4["4. 异步调度与数据面（Celery + SeaTunnel + Doris）"]
        EX1["M8 事务性 Outbox\nRedis + Worker 租约 Fencing"]
        EX2["M9 SeaTunnel 2.3.13\n运行时凭据注入与轮询"]
        EX3["M10 质量分流 & 五维预算\nDoris 影子表原子换表 / 回滚"]
    end

    L1 --> L2
    L1 --> L3
    L2 --> L3
    L3 --> L4
    EX3 -. "失败事件 / 质量报告" .-> AG4
    AG4 -. "采纳生成新草稿" .-> GV2
```

**分层职责速览**：
- **表现层**：Studio（方案/配置/Agent 轨迹）、Versions（质量规则与冻结）、Approvals（双维审批与 Commit）、Runs（度量/AI 诊断/回滚）、Audit（证据链校验）。
- **Agent 智能层**：所有智能行为被限定在“只读探查 + 反思自修 + 故障提案”范围内，不直接接触凭据，不直接执行副作用。
- **安全与治理控制面**：全系统的确定性护栏——算子注册表防幻觉、静态门禁防非法配置、双维审批防越权、Ed25519 单次令牌防重放、哈希链账本防篡改。
- **异步调度与数据面**：Outbox 保证不丢、SQL 条件更新 + 租约 Fencing 保证不重不乱、影子表原子换表保证正式表零脏数据。

### 1.2 核心技术栈

| 层次 | 选型 | 关键职责 |
|---|---|---|
| **Web API 控制面** | FastAPI + Pydantic v2 + SQLAlchemy 2.0 + Alembic | 多租户 RBAC、业务状态机、事务一致性、REST 契约 |
| **Agent 编排** | LangGraph (`StateGraph` + `PostgresSaver`) + OpenAI 兼容 `tools` API | 断点续跑、受限 ReAct 工具循环、门禁反思修复、故障诊断 |
| **持久化与消息** | PostgreSQL + Redis + Celery (Worker & Beat) | 控制面事实库、事务性 Outbox、异步任务分发、定时维护与链巡检 |
| **凭据与密码学** | HashiCorp Vault KV v2（降级本地 Fernet）+ Ed25519 | 明文凭据不出服务端、单次能力令牌签发验签、审计链签名 |
| **数据面引擎** | Apache SeaTunnel 2.3.13 + MySQL / PostgreSQL / Doris | 异构数据搬运、质量分流、影子表原子换表 |
| **前端** | Vue 3 + TypeScript + Vite + Vitest | Studio / Versions / Approvals / Runs / Audit 全流程工作台 |

---

## 2. 端到端完整业务链路（按执行顺序与数据流）

整条链路分为 **执行前（智能生成与治理冻结）**、**授权提交（审批与安全内核）**、**执行期（异步调度与数据面发布）** 和 **执行后（故障诊断恢复与审计验证）** 四个阶段。

### 2.0 完整端到端执行链路图（拆分为三张大字号视图）

#### 图 A：五阶段全局总览

```mermaid
flowchart LR
    P1["1. 接入与探查\n凭据托管 + 敏感分级"] --> P2["2. Agent 生成与自修\nReAct 探查 + 门禁反思"]
    P2 --> P3["3. 冻结与双维审批\nSHA256 冻结 + SoD"]
    P3 --> P4["4. 安全异步执行\nOutbox + ToolBroker + 原子换表"]
    P4 --> P5["5. 故障恢复与审计\nAI 只读诊断 + 哈希链"]
```

#### 图 B：执行前链路（探查 → 生成 → 反思自修 → 审批）

```mermaid
flowchart TD
    S1["M13 凭据托管 + M2 只读探查\n装配无样本 EndpointContext"] --> S2["parse_requirement（Tier 1 ReAct）\n缺参数则 interrupt / resume 澄清"]
    S2 --> S3["match_operators（M4 注册表防幻觉）\n-> generate_plan + 渲染 HOCON"]
    S3 --> S4["verify_plan_and_config（M5 门禁）\n不通过则 reflect_and_repair（<=2 轮）"]
    S4 --> S5["落草稿 -> 声明质量规则 -> M5 冻结\n-> M6 Prepare & 双维独立审批"]
```

#### 图 C：执行期与恢复链路（Commit → Worker → SeaTunnel → 诊断/审计）

```mermaid
flowchart TD
    E1["Commit：PDP 判定 + Ed25519 单次令牌\n同事务写 ExecutionRun + Outbox"] --> E2["Beat 投递 Redis -> Worker 原子认领\n租约心跳 + Fencing 守卫"]
    E2 --> E3["ToolBroker.execute 唯一出口\n验签 / 防重放 / 写入 M11 账本"]
    E3 --> E4["SeaTunnel 写 Doris 影子表\n实时质量分流 + 五维预算监督"]
    E4 -- "通过" --> E5S["Doris 影子表原子换表发布"]
    E4 -- "越界 / 报错" --> E5F["协作式停止（正式表零污染）\n可选受管回滚 / AI 故障诊断生成新草稿"]
```

### 阶段一：数据源接入、只读探查与敏感分级（M13 + M2）

1. **凭据托管（[`api/app/services/credentials.py`](../api/app/services/credentials.py)）**：
   - `CredentialService` 封装 `VaultSecretProvider` / `LocalSecretProvider`（Fernet）。
   - 数据库表 `datasources` 只存非敏感 `config` 和 `credential_ref` 句柄，明文口令绝不落业务库、绝不进 Prompt、绝不进配置模板。
2. **只读探查与敏感分级（[`api/app/services/datasource.py`](../api/app/services/datasource.py)、[`api/app/services/sensitivity.py`](../api/app/services/sensitivity.py)）**：
   - `assess_column()` 采用「字段名关键词 + 样本值正则」双路匹配定级（L1–L4），`aggregate_level()` 按越级规则取整表最高级，样本值经 `mask_value()` 脱敏后落库为 `MetadataProfile`。
3. **上下文装配（[`api/app/services/endpoint_context.py`](../api/app/services/endpoint_context.py)、[`api/app/api/routes/pipelines.py`](../api/app/api/routes/pipelines.py)）**：
   - `build_endpoint()` 将 `Datasource + 最新 MetadataProfile` 装配为不可变 `@dataclass(frozen=True)` 的 `EndpointContext`：
     - **刻意剥离样本值与凭据**，防止 PII 泄露进大模型；
     - 携带 `profile_id` 供后续版本冻结时精确还原同一份 Schema 快照；
     - 初始 `to_prompt_text()` 限制 20 表 × 40 字段以防 Prompt 爆炸，超出截断的表由 v2.0 只读探查工具按需检索。

---

### 阶段二：受管闭环 Agent 需求生成（M3 + M4 + v2.0 P0/P1）

入口：`POST /api/v1/pipelines/generate` / `POST /api/v1/pipelines/{run_id}/resume`（[`api/app/api/routes/pipelines.py`](../api/app/api/routes/pipelines.py)），状态机定义在 [`api/app/services/orchestrator.py`](../api/app/services/orchestrator.py)。

```mermaid
flowchart TD
    START(("START")) --> Parse["1. parse_requirement\nTier 1 只读 ReAct 探查（<=6 步）"]
    Parse -- "缺关键参数" --> Clarify["ask_clarification\nLangGraph interrupt 断点"]
    Clarify -- "Command resume" --> Parse
    Parse -- "信息充分" --> Match["2. match_operators\nM4 注册表精确防幻觉"]
    Match -- "不支持 / 幻觉拦截" --> END_U(("END: unsupported"))
    Match -- "supported=true" --> Plan["3. generate_plan\n结构化 EtlPlan + 白名单转换"]
    Plan --> Cfg["4. generate_config\n确定性渲染 SeaTunnel HOCON"]
    Cfg --> Verify["5. verify_plan_and_config\nM5 gate.run_gate 静态门禁预检"]
    Verify -- "FAILED 且轮次 < 2" --> Repair["6. reflect_and_repair\n消费门禁报错局部修正"]
    Repair --> Cfg
    Verify -- "PASSED 或达上限" --> END_OK(("END: 输出方案与草稿"))
```

**关键执行顺序与数据流**：
1. **`parse_requirement`（v2.0 P1 升级为受限 ReAct 循环）**：
   - 调用 `build_discovery_registry()` 装配 5 个 **Tier 1 只读工具**（[`api/app/services/agent_tools/schema_tools.py`](../api/app/services/agent_tools/schema_tools.py)）：`list_tables`、`describe_table`、`check_type_compatibility`、`lookup_operator_detail`、`query_dialect_skill`。
   - 由 `run_react_json_loop()`（[`api/app/services/agent_tools/registry.py`](../api/app/services/agent_tools/registry.py)）驱动 `LLMClient.complete_with_tools()`：
     - 简单场景 0 工具调用直接收敛（仅 1 次 LLM 调用）；
     - 遇到大库截断或类型/方言不确定时自主调用只读工具获取精确 Schema；
     - 内置步数上限（`DEFAULT_MAX_TOOL_CALLS = 6`）与重复调用签名去重，工具轨迹写入纯 JSON 的 `state["tool_trace"]`。
2. **`ask_clarification`（独立中断节点）**：
   - 刻意将 `interrupt()` 拆出 `parse_requirement`，恢复时由 `PostgresSaver` 从断点续跑，不重跑已完成阶段。
   - 若需求明确指向受管清单外的外部引擎（如 Kafka），提示词守卫禁止追问连接参数，直接放行到下游判 `unsupported`。
3. **`match_operators`（M4 算子注册表防幻觉）**：
   - 提示词动态注入 `render_registry_manifest()`，模型输出后服务端逐条用 `get_operator()` 精确校验，命中未注册算子直接阻断。
4. **`generate_plan` → `generate_config`（Plan / Config 两阶段解耦）**：
   - 模型只产出结构化 `EtlPlan`（含 `field_mappings` 白名单转换：`cast_date`、`cast_decimal(p,s)`、`trim` 等，且强制 `quality_rules = []`）；
   - `render_seatunnel_config()`（[`api/app/services/config_renderer.py`](../api/app/services/config_renderer.py)）确定性渲染 SeaTunnel 2.3.13 HOCON，凭据与端点全部占位化为 `${SOURCE_URL}` / `${TARGET_PASSWORD}`，Doris Sink 注入幂等 `sink.label-prefix = "etl-${RUN_LABEL}"`。
5. **`verify_plan_and_config` ↔ `reflect_and_repair`（v2.0 P0 反思自检闭环）**：
   - 确定性调用 `gate.run_gate()` 做五项静态门禁预检；若 `render_seatunnel_config` 抛出 `ModelOutputInvalid` 也捕获为 `render_error` 纳入检查项。
   - 存在失败项且 `repair_attempts < MAX_REPAIR_ATTEMPTS (2)` 时，将报错明细送入 `reflect_and_repair` 做最小局部修复（同样受 M4 注册表与不变量硬拦截），再回到 `generate_config` 重渲染重检。
   - 若耗尽轮次仍无法渲染配置，抛出 `ModelOutputInvalid` 强制失败（保证“Plan 成功但 Config 渲染失败必算失败”）。
6. **自动落草稿版本**：
   - 生成成功后，`_maybe_create_draft()` 调用 `create_draft()` 落一条 `VersionStatus.DRAFT` 的 `PipelineVersion`，并绑定 `source_profile_id` / `target_profile_id`。

---

### 阶段三：确定性静态门禁、版本冻结、双维审批与 Commit（M5 + M6 + M7）

1. **质量规则声明与门禁冻结（[`api/app/services/gate.py`](../api/app/services/gate.py)、[`api/app/services/versioning.py`](../api/app/services/versioning.py)）**：
   - 数据工程师通过 `PUT /versions/{id}/quality-rules` 显式声明质量契约（仅支持 `not_null` / `regex` 且 `action="reject"`）。
   - `POST /versions/{id}/freeze` 按绑定的 `profile_id` 还原 Schema，执行 `run_gate()` 五项确定性检查（HOCON 语法、方案结构、算子在册与属性类型/枚举、Schema 对齐与非空列覆盖、方案与配置一致）。
   - 全部通过后 `freeze_version()` 计算 `SHA256(plan + config + quality_rules)` 指纹，置为 `FROZEN`（应用层 `ensure_mutable()` 禁止二次修改）。
2. **Prepare 准备单与双维独立审批（[`api/app/services/approval.py`](../api/app/services/approval.py)）**：
   - `create_preparation()`（零副作用）执行确定性风险评级 `rate_risk()`，计算影子表名、五维预算上限、回滚计划（`discard-shadow`）与过期时间。
   - `decide()` 执行 **数据维度（`CHECKER_DATA`）+ 安全维度（`CHECKER_SECURITY`）双维独立审批**，硬拦截职责分离（SoD：发起人与审批人不得为同一人，数据审与安全审不得为同一人），被拒审批同样写入审计账本。
3. **Commit 收口与安全内核（[`api/app/services/commit.py`](../api/app/services/commit.py)、[`api/app/services/pdp.py`](../api/app/services/pdp.py)、[`api/app/services/capability.py`](../api/app/services/capability.py)）**：
   - `commit_preparation()` 依次完成：
     1. `assert_ledger_healthy()`（证据链被篡改时拒绝一切写操作）；
     2. 审批完备性与版本指纹双重复核；
     3. `PolicyDecisionPoint.evaluate()` 策略判定（白名单主体 + 高危工具环境约束）；
     4. `issue_capability()` 签发 **Ed25519 单次能力令牌**（四维绑定：`tool` / `subject` / `environment` / `artifact` + TTL）；
     5. **同事务写入** `ExecutionRun(status=PENDING)` 与 `OutboxEvent(idempotency_key=execution_run_key(run_id))`——能力令牌只放进 Outbox 载荷，不落长期运行事实表。

---

### 阶段四：异步调度、数据面受管执行与原子发布（M8 + M9 + M10）

1. **Outbox 分发与原子认领（[`api/app/services/outbox.py`](../api/app/services/outbox.py)、[`api/app/services/execution.py`](../api/app/services/execution.py)、[`api/app/worker/tasks.py`](../api/app/worker/tasks.py)）**：
   - Celery Beat 周期触发 `outbox.dispatch` 扫描待发事件，带指数退避投递到 Redis 队列。
   - Celery Worker 消费 `execution.run`，执行 `claim_run()`：条件更新 `UPDATE execution_runs SET status='running', worker_lease_owner=... WHERE id=:id AND status='pending'`，以 `rowcount == 1` 吸收 Outbox 重复投递，同时建立租约。
2. **租约 Fencing 与幂等台账（[`api/app/services/lease.py`](../api/app/services/lease.py)、[`api/app/services/execution.py`](../api/app/services/execution.py)）**：
   - 执行期间定期 `renew_lease()` 续租；终态写入必须走 `fenced_update()`（校验 `worker_lease_owner` 未被抢占），防止假死旧 Worker 覆盖新状态。
   - 副作用提交受 `run_operation()` 幂等台账保护；若 Worker 崩溃，Beat 任务 `maintenance.sweep` 按租约过期回收——已有副作用记录的一律收敛为 `FAILED`，不盲目重放。
3. **Tool Broker 准入与 SeaTunnel 执行（[`api/app/services/tool_broker.py`](../api/app/services/tool_broker.py)、[`api/app/services/seatunnel.py`](../api/app/services/seatunnel.py)）**：
   - `SeaTunnelDataPlane.submit()` 渲染运行时配置（动态注入凭据并硬校验 Doris Sink 目标必须指向批准的 `shadow_table`），通过 `compile_quality_config()` 编译质量分流规则。
   - 经 `ToolBroker.execute()` 依次完成：**Ed25519 验签 → 工具注册校验 → 四维绑定核对 → 原子消费防重放 → 执行作业 → `finally` 写入 `LedgerInvocationSink` 审计留痕**。
4. **五维预算监督与原子发布（[`api/app/services/budget.py`](../api/app/services/budget.py)、[`api/app/services/diagnosis.py`](../api/app/services/diagnosis.py)、[`api/app/services/quality.py`](../api/app/services/quality.py)）**：
   - 轮询期间 `_BudgetWatch.observe()` 实时判定行数、字节、时长、放大比、拒绝率五维预算；越界即触发协作式停止，并将确定性根因诊断（`diagnosis.diagnose()`）冻结进 `run.budget_exceeded` 事件快照，**绝不触碰正式表**。
   - 作业成功后，`DorisPublisher` 校验质量报告并执行 **Doris 影子表原子换表**；若未发布失败，操作员可通过 `POST /runs/{id}/rollback`（[`api/app/services/rollback.py`](../api/app/services/rollback.py)）幂等清理影子表残留（已发布换表后则拒绝清理，防止误删旧正式表）。

---

### 阶段五：执行故障诊断恢复 Agent 与证据账本审计（v2.0 P2 + M11）

1. **执行故障诊断与恢复闭环（[`api/app/services/recovery_agent.py`](../api/app/services/recovery_agent.py)、[`api/app/api/routes/runs.py`](../api/app/api/routes/runs.py)）**：
   - 当 `ExecutionRun` 终态为 `FAILED` / `CANCELLED` 时，`MAKER` 或 `OPERATOR` 可触发 `POST /api/v1/runs/{run_id}/diagnose`。
   - `diagnose_run()` 装配只读诊断工具（`get_run_failure_context`、`get_quality_reject_summary`、`inspect_version_plan` + 5 个 Schema/方言工具），其中 `run_id` 通过服务端闭包绑定而不暴露为工具参数，天然阻断跨项目/跨运行越权读取。
   - 模型经受限 ReAct 收集证据，输出结构化 `RecoveryProposal`：
     - 服务端强制剥离非可修补根因（如 `infra_transient`、`quality_rule_too_strict`、`budget_limit`）夹带的 `plan_patch`；
     - 对可修补根因（`type_mismatch`、`mapping_error`、`operator_config`）的补丁立刻执行 M4 注册表拦截 + M5 静态门禁预检；
     - 提案随 `run.diagnosed` 不可变事件落库。
   - 工程师（仅 `MAKER`，满足 PRD 操作员不可改 Pipeline 约束）审查后调用 `POST /runs/{run_id}/recovery-proposals/{proposal_id}/apply`：
     - 幂等生成**全新草稿 `PipelineVersion`**（保留原 `quality_rules` 与 `profile_id` 绑定，原冻结版本一字不动），重新走 **M5 冻结 → M6 双维审批 → M8 执行**。
2. **防篡改证据账本与离线验证（[`api/app/services/audit.py`](../api/app/services/audit.py)、[`api/app/services/audit_verifier.py`](../api/app/services/audit_verifier.py)）**：
   - 全链路关键事件（Prepare / Approve / Denied / Commit / Tool Invoked / Execution / Rollback）按 `seq` 递增写入哈希链（`prev_hash` + 规范化 JSON 的 SHA256），每 100 条或每 5 分钟由 Ed25519 私钥签名锚定检查点。
   - 启动时 + Celery Beat 每 5 分钟巡检 `verify_chain()`，篡改任意一条记录可精确定位首个损坏位置，且支持导出含公钥与复算配方的自包含离线审计报告。

---

## 3. 核心技术亮点总结（按工程维度）

| 维度 | 核心技术点 | 解决的实际工程问题 |
|---|---|---|
| **1. 受管 Agent 闭环架构** | **两层工具治理**（Tier 1 只读 `AgentToolRegistry` vs Tier 2 副作用 `ToolBroker`）+ **受限 ReAct**（步数上限、重复签名拦截）+ **确定性门禁驱动 Reflection** + **故障恢复提案闭环** | 既解决大库截断、模型属性幻觉、执行失败无人归因的智能短板，又确保 LLM 永远无法绕过安全边界直接改库或提交作业 |
| **2. 确定性与防幻觉体系** | M4 算子白名单精确校验 + Plan/Config 两阶段解耦 + M5 五项确定性静态门禁 + 白名单字段转换（禁止自由 SQL 拼接） | 把大模型的不确定性收口在“结构化提案”阶段，配置语法、凭据占位、Schema 对齐全部交由确定性程序兜底 |
| **3. 零信任安全内核** | Vault/Fernet 凭据隔离 + Ed25519 单次能力令牌（四维绑定 + 原子防重放消费）+ PDP 策略判定 + 职责分离（SoD）+ 哈希链证据账本 | 满足生产级数据集成审计要求：谁在何时凭什么审批授权执行了哪个 SHA256 指纹的作业，全链路可离线密码学核验 |
| **4. 分布式执行与数据一致性** | 事务性 Outbox（同事务落库 + 指数退避）+ SQL 条件更新原子认领 + 租约心跳 Fencing + 幂等台账 + 影子表原子换表 + 受管回滚 | 解决跨库无分布式事务、分批写入中途失败、Worker 崩溃脑裂与重复投递问题，确保正式表“要么完整切换、要么零污染” |
| **5. 可量化评测与工程可测性** | Benchmark v1/v2（离线 L0 + 真实模型 L2）覆盖算子/属性准确率、大库探查、自修复通过率、Prompt Injection 拒绝率、PDP 越权拦截率；全量单测零外部依赖 | 用确定性指标量化每次 Prompt 与 Agent 架构升级的真实收益，而非凭感觉调优 |

---

## 4. 关键源码地图（速查）

| 模块 | 文件路径 | 核心类 / 函数 |
|---|---|---|
| 模型适配与 Tool Calling | [`api/app/services/llm.py`](../api/app/services/llm.py) | `LLMClient`, `DeepSeekClient`, `FakeLLMClient`, `complete_with_tools()` |
| Tier 1 只读工具与 ReAct | [`api/app/services/agent_tools/registry.py`](../api/app/services/agent_tools/registry.py)<br>[`api/app/services/agent_tools/schema_tools.py`](../api/app/services/agent_tools/schema_tools.py) | `AgentToolRegistry`, `run_react_json_loop()`, `build_discovery_registry()` |
| 生成状态机与反思闭环 | [`api/app/services/orchestrator.py`](../api/app/services/orchestrator.py) | `GenerationState`, `build_generation_graph()`, `verify_plan_and_config()`, `reflect_and_repair()` |
| 确定性门禁与版本冻结 | [`api/app/services/gate.py`](../api/app/services/gate.py)<br>[`api/app/services/versioning.py`](../api/app/services/versioning.py) | `run_gate()`, `create_draft()`, `freeze_version()`, `diff_versions()` |
| 审批、Commit 与安全内核 | [`api/app/services/approval.py`](../api/app/services/approval.py)<br>[`api/app/services/commit.py`](../api/app/services/commit.py)<br>[`api/app/services/tool_broker.py`](../api/app/services/tool_broker.py) | `create_preparation()`, `decide()`, `commit_preparation()`, `ToolBroker.execute()` |
| 异步调度与数据面发布 | [`api/app/services/outbox.py`](../api/app/services/outbox.py)<br>[`api/app/services/execution.py`](../api/app/services/execution.py)<br>[`api/app/services/seatunnel.py`](../api/app/services/seatunnel.py) | `dispatch_pending()`, `claim_run()`, `run_execution()`, `SeaTunnelDataPlane.submit()` |
| 故障诊断与恢复 Agent | [`api/app/services/recovery_agent.py`](../api/app/services/recovery_agent.py) | `diagnose_run()`, `apply_recovery_proposal()`, `RecoveryProposal` |
| 评测与前端可视化 | [`api/app/services/benchmark.py`](../api/app/services/benchmark.py)<br>[`web/src/components/studio/PlanPreview.vue`](../web/src/components/studio/PlanPreview.vue)<br>[`web/src/components/runs/RunDetail.vue`](../web/src/components/runs/RunDetail.vue) | `run_benchmark()`, Studio「Agent 轨迹」Tab, Runs「AI 故障诊断」面板 |
