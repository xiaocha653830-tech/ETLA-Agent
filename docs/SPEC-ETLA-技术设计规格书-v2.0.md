# 生产级 ETLA-Agent 智能数据工程平台 技术设计规格说明书（SPEC v2.0）

> **基线说明**：本文档在 [`SPEC-ETLA-技术设计规格书-v1.0.md`](./SPEC-ETLA-技术设计规格书-v1.0.md) 基础上全面更新，与当前代码库真实实现（截至 `2026-12-12`，ETLA P0–P5 落地状态）严格对齐。

---

## 1. 架构设计概述

ETLA-Agent 采用**「确定性治理内核 + 受限闭环 Agent + 旁路语义增强 + 只读分析引擎」**的混合架构：

- **两层工具治理边界**：
  - **Tier 1 只读 Agent 工具**（`api/app/services/agent_tools/`）：`side_effect=False`，供 LLM 在受限 ReAct 循环内调用，受步数上限、重复调用拦截、服务端闭包租户绑定与脱敏约束；
  - **Tier 2 副作用执行工具**（`api/app/services/tool_broker.py`）：`side_effect=True`，仅允许控制面/Worker 持 Ed25519 单次能力令牌经 `ToolBroker.execute()` 调用，**对 LLM 物理不可见**。
- **四大核心引擎**：
  - **Extract**：凭据隔离（M13）+ 只读探查与敏感分级（M2）+ 统一语义知识底座（`app/services/semantic/`）；
  - **Transform**：LangGraph 状态机（ReAct 探查 + 澄清中断 + M4 注册表 + 四信号语义映射召回 + Plan/Config 分离 + M5 门禁反思自修）；
  - **Load**：不可变冻结（M5）+ 双维审批与 SoD（M6）+ 安全内核（M7）+ Outbox/Celery 租约 Fencing（M8）+ SeaTunnel/Doris 影子表原子换表（M9/M10）+ 故障诊断恢复 Agent；
  - **Analysis**：NL2SQL + 6 层确定性只读 SQL 安全网关 + L3/L4 动态脱敏执行 + 确定性统计与 ChartSpec + 标准 SSE 流式输出。

---

## 2. 技术栈与真实依赖

| 层次 | 真实依赖（核对自 `api/pyproject.toml` & `web/package.json`） | 说明 |
|---|---|---|
| **后端框架** | FastAPI `>=0.115`、Uvicorn、Pydantic v2、SQLAlchemy `>=2.0`、Alembic | 控制面 REST/SSE API 与 ORM |
| **数据库与队列** | PostgreSQL（`psycopg`）、MySQL/Doris（`pymysql`）、Redis、Celery `>=5.4` | 事实库、Outbox 分发、异步 Worker 与 Beat 巡检 |
| **Agent 与模型** | `openai >=1.30`、`langgraph >=1.0`、`langgraph-checkpoint-postgres >=3.0` | OpenAI 兼容 `tools` 协议 + `PostgresSaver` 断点持久化 |
| **安全与解析** | `PyJWT`、`bcrypt`、`cryptography`（Ed25519 / Fernet）、`hvac`（Vault）、`pyhocon`、`PyYAML` | 凭据托管、能力令牌、HOCON 门禁、YAML Overlay |
| **语义存储协议** | 标准库 `urllib.request` 对接 Qdrant REST & Elasticsearch REST | 零额外重型 SDK 强绑定，内置超时、熔断与内存替身 |
| **前端** | Vue 3、TypeScript、Vite 8、Vue Router、Vitest、`lucide-vue-next` | ETLA Studio 双模式与声明式 SVG/CSS 图表渲染 |

---

## 3. 模块 / 服务划分

| 模块 | 代码路径 | 核心类与入口函数 |
|---|---|---|
| **M1 身份与 RBAC** | `api/app/api/deps.py`、`models/identity.py` | `require_project_member()`、`ensure_role()` |
| **M2/M13 凭据与探查** | `api/app/services/credentials.py`、`datasource.py`、`sensitivity.py`、`endpoint_context.py` | `CredentialService`、`profile_datasource()`（含 DB 列 `comment`）、`assess_column()`、`mask_value()`、`EndpointContext` |
| **M3/M4 生成状态机与反思** | `api/app/services/orchestrator.py`、`llm.py`、`prompts.py`、`registry/catalog.py` | `LLMClient.complete_with_tools()`、`build_generation_graph()`、`verify_plan_and_config()`、`reflect_and_repair()` |
| **M14 Tier 1 只读工具层** | `api/app/services/agent_tools/{registry.py, schema_tools.py}` | `AgentToolRegistry`、`run_react_json_loop()`、`build_discovery_registry()`（5 个只读工具） |
| **M5/M6/M7 门禁审批与安全内核** | `api/app/services/{gate.py, versioning.py, approval.py, commit.py, pdp.py, capability.py, tool_broker.py}` | `run_gate()`、`freeze_version()`、`decide()`、`commit_preparation()`、`ToolBroker.execute()` |
| **M8/M9/M10 调度与数据面** | `api/app/services/{outbox.py, execution.py, lease.py, seatunnel.py, quality.py, budget.py, diagnosis.py, rollback.py}` | `dispatch_pending()`、`claim_run()`、`fenced_update()`、`SeaTunnelDataPlane.submit()`、`DorisPublisher`、`rollback_run()` |
| **M11 证据账本** | `api/app/services/{audit.py, audit_verifier.py, audit_report.py}` | `record_audit()`、`LedgerInvocationSink`、`verify_chain()`、`assert_ledger_healthy()` |
| **M15 故障诊断与恢复 Agent** | `api/app/services/recovery_agent.py`、`api/app/schemas/recovery.py` | `diagnose_run()`、`apply_recovery_proposal()`、`RecoveryProposal` |
| **M16 统一语义知识底座** | `api/app/services/semantic/{models.py, overlay.py, embedding.py, stores.py, http_stores.py, retriever.py, feedback.py}` | `merge_profile_with_overlay()`、`QdrantColumnStore`、`ESValueStore`、`MappingCandidateRetriever`、`extract_approved_aliases()` |
| **M17 Analysis 智能分析引擎** | `api/app/services/analysis/{sql_guard.py, executor.py, analyzer.py, engine.py}`、`api/app/api/routes/analysis.py` | `validate_readonly_sql()`、`execute_readonly_query()`、`mask_result_rows()`、`compute_deterministic_stats()`、`build_chart_spec()`、`run_analysis_query()` |
| **M18 ETLA 路由与前端** | `api/app/services/etla_orchestrator.py`、`web/src/components/{studio, analysis, runs}/` | `classify_etla_intent()`、`AnalysisWorkspace.vue`、`ChartRenderer.vue`、`PlanPreview.vue` |

---

## 4. 部署拓扑与环境差异

| 环境 | 控制面 DB | 队列与数据面 | 模型与语义存储 | 说明 |
|---|---|---|---|---|
| **单元测试（pytest）** | 内存 SQLite | 无（纯单测） | `FakeLLMClient` + `FakeEmbeddingClient` + `InMemory*Store` | 100% 离线确定性运行，不消耗额度 |
| **本地开发 / 联调** | Docker Compose PostgreSQL | Redis + Celery Worker/Beat（单实例）+ 本地 SeaTunnel/Doris（可选） | DeepSeek / 百炼（OpenAI 兼容）；`SEMANTIC_KNOWLEDGE_ENABLED` 可按需开关 | 启动前须执行 `alembic upgrade head` |
| **生产形态** | PostgreSQL（高可用）+ Vault KV v2 | Redis + 多 Worker + 单 Beat + SeaTunnel 集群 + Doris | 真实 LLM + Qdrant（四维 Payload Index）+ ES（四维 `keyword` Index） | Qdrant/ES 故障自动熔断降级 |

---

## 5. 数据模型与 Alembic 迁移链

完整迁移链（截至 `2026-12-12`）：

```text
04175090a9b1 (identity)
 -> b7c3e91f0d24 (datasource & metadata_profiles)
 -> 96e30b1eb964 (pipeline_runs)
 -> 9c1e94ab5942 (pipeline_versions)
 -> 3b8f1c07d5a2 (bind_version_profiles)
 -> 39305a87081d (preparations & approvals)
 -> 5d2f8a4c1b90 (capabilities)
 -> 3db6422a2dbd (execution_runs & outbox_events)
 -> 6cf5b19989b8 (run_events)
 -> 630e9c2d3ace (run_operations)
 -> a1c7f2e4d905 (publication & rollback)
 -> b7f2a4c91e5d (quality_reports)
 -> c3e8b1a47f92 (audit_ledger / heads / verifications)
 -> d4f09c2a716b (benchmark_runs)
 -> e5a1f3b8c204 (analysis_sessions & analysis_queries)  [ETLA P2 新增]
```

**新增核心表设计**：
- `analysis_sessions`：`id`, `project_id`, `datasource_id`, `created_by`, `title`, `created_at`, `updated_at`，复合索引 `(project_id, created_by, created_at)`。
- `analysis_queries`：`id`, `session_id`, `project_id`, `datasource_id`, `profile_id`, `created_by`, `question`, `status`（`running`/`succeeded`/`blocked`/`failed`）, `generated_sql`, `sql_sha256`, `repair_attempts`, `row_count`, `duration_ms`, `guard_report`, `masked_columns`, `stats`, `chart_spec`, `insight_summary`, `result_columns`, `result_preview`（仅存脱敏后限幅预览）, `error`, `created_at`。

---

## 6. 关键接口定义（v2.0 新增接口）

> API-01 ~ API-13 延续 v1.0（数据源、生成/恢复、版本冻结/Diff、Prepare/审批、Commit、运行查询/取消/回滚、审计账本、Benchmark）。

| 编号 | 方法与路径 | 角色要求 | 核心行为 |
|---|---|---|---|
| **API-14** | `POST /api/v1/runs/{run_id}/diagnose` | `maker` / `operator` | 对失败/取消运行执行只读 ReAct 故障诊断，落 `run.diagnosed` 事件并返回 `DiagnosisOut` |
| **API-15** | `POST /api/v1/runs/{run_id}/recovery-proposals/{proposal_id}/apply` | 仅 `maker` | 校验补丁过 M5 门禁后，幂等生成全新草稿 `PipelineVersion`（原冻结版本不动） |
| **API-16** | `POST /api/v1/analysis/sessions` | 项目成员 | 创建绑定 `(project_id, datasource_id)` 的只读分析会话 |
| **API-17** | `GET /api/v1/analysis/sessions?project_id=...` | 项目成员 | 列出当前项目最近 50 个分析会话 |
| **API-18** | `GET /api/v1/analysis/sessions/{session_id}/queries` | 项目成员 | 查询会话内的历史问数记录 |
| **API-19** | `POST /api/v1/analysis/sessions/{session_id}/query` | 项目成员 | 同步执行一次 NL2SQL → 6 层只读安全校验 → 脱敏执行 → 统计/ChartSpec，返回 `AnalysisQueryOut` |
| **API-20** | `POST /api/v1/analysis/sessions/{session_id}/query/stream` | 项目成员 | 标准 SSE（`\n\n` 分隔帧）推送各阶段进度与最终 `event: result` |
| **API-21** | `GET /api/v1/analysis/queries/{query_id}` | 项目成员 | 查询单条分析结果详情 |

---

## 7. 关键流程时序图

### 7.1 语义增强生成与门禁反思自修

```mermaid
sequenceDiagram
    participant U as Maker
    participant G as Orchestrator (LangGraph)
    participant T1 as Tier 1 只读工具
    participant Sem as MappingCandidateRetriever
    participant Gate as M5 确定性门禁

    U->>G: POST /pipelines/generate
    G->>T1: ReAct 按需探查大库 / 类型 / 方言（<=6 步）
    T1-->>G: 只读 Observation（无样本无凭据）
    G->>G: match_operators（M4 注册表硬拦截）
    G->>Sem: retrieve(source_docs, target_docs, 4D scope)
    Sem-->>G: MappingCandidateMatrix（故障时自动降级为空）
    G->>G: generate_plan + render_seatunnel_config
    G->>Gate: verify_plan_and_config (run_gate Dry-Run)
    alt 门禁未通过且轮次 < 2
        Gate-->>G: failed_checks 明细
        G->>G: reflect_and_repair 局部修正 -> 重渲染重检
    end
    G-->>U: GenerationResult（含 plan / config / tool_trace / repair_history）+ 自动落草稿
```

### 7.2 受管只读问数与 6 层安全网关

```mermaid
sequenceDiagram
    participant U as 项目成员
    participant API as Analysis API
    participant LLM as LLMClient
    participant Guard as 6 层只读 SQL 网关
    participant DW as 目标数据源（只读会话）
    participant Audit as M11 证据账本

    U->>API: POST /analysis/sessions/{id}/query(/stream)
    API->>LLM: NL2SQL（绑定方言与 Schema）
    LLM-->>API: {sql, chart_hint}
    API->>Guard: validate_readonly_sql (L1~L4: 多语句/写操作/表白名单/LIMIT)
    alt 安全违规
        Guard-->>API: allowed=false
        API->>Audit: record_audit(analysis.blocked)
        API-->>U: status=blocked（零重试）
    else 通过 L1~L4
        API->>DW: 只读会话 + EXPLAIN + 限时执行
        alt 语法/列名错误且 < 2 轮
            DW-->>API: SQLAlchemyError
            API->>LLM: correct_sql(db_error) -> 重试
        end
        DW-->>API: 原始结果行（<= max_rows）
        API->>API: mask_result_rows (L3/L4 动态脱敏) + 确定性统计 + ChartSpec
        API->>Audit: record_audit(analysis.executed)
        API-->>U: AnalysisQueryOut（脱敏预览 + 图表 Spec + 洞察）
    end
```

---

## 8. 非功能与安全设计要点

1. **6 层只读 SQL 网关（`sql_guard.py` + `executor.py`）**：词法级剥离注释与字符串字面量，防止 `/*DROP*/` 与 `'DROP;TABLE'` 绕过或误报；强制单语句、仅允许 `SELECT`/`WITH ... SELECT`、禁用 38 个写/DDL/文件/DoS 关键字、禁用 7 个系统元数据 Schema、CTE 感知的表白名单、自动注入/收紧 `LIMIT`、`EXPLAIN` 预检、数据库只读事务/PRAGMA 与超时保护。
2. **双层 PII 拦截**：物理分级 L3/L4 禁止入 ES/Qdrant 值域索引；L1/L2 候选值入库前再过一次无列名 `assess_column("", values)` 值域正则复核；Analysis 查询结果出库前再按 `MetadataProfile` 与值域兜底执行 `mask_value()`。
3. **四维隔离与零删库增量**：Qdrant 与 ES 均禁用 `delete_collection`/`indices.delete`，采用确定性 UUIDv5/SHA256 ID 幂等 `upsert` 与按 `profile_id` 定向 Filter 删除。
4. **熔断与平滑降级**：`MappingCandidateRetriever` 内置连续失败计数器与冷却窗口，外部向量/检索故障时自动降级，绝不影响核心 ETL 链路。

---

## 9. 新增设计决策记录（ADR-08 ~ ADR-11）

- **ADR-08（两层工具治理）**：将只读 Agent 工具（Tier 1）与副作用执行工具（Tier 2 `ToolBroker`）物理隔离，避免为了给 Agent 赋权而削弱 Ed25519 单次能力令牌边界。
- **ADR-09（确定性门禁驱动反思）**：反思循环的裁判永远是确定性 `gate.run_gate()`，而非另一个 LLM；修复轮次硬封顶为 2 轮，渲染持续失败必须收敛为 `FAILED`。
- **ADR-10（物理真值 + 语义 Overlay）**：拒绝 Data-Agent 的静态 YAML 主导模式，坚持动态 `MetadataProfile` 为权威真值、Overlay 为可选增强，从根源消除幽灵字段。
- **ADR-11（零重型依赖的只读网关与确定性统计）**：优先使用自研词法/语法只读守卫与标准库 REST 适配器，保持核心包轻量、零外网离线可测；统计数值 100% 由 Python 计算，禁止大模型心算编数。

---

## 10. 实施进度与验证记录（截至 2026-12-12）

| 阶段 | Git Commit | 验证证据（实跑） |
|---|---|---|
| **v2.0 P0（门禁反思闭环）** | `de11a87` | 171 个相关用例通过、Benchmark v1 L0 8/8 通过、`ruff` 干净 |
| **v2.0 P1（Tool Calling + Tier 1 ReAct）** | `46a637c` | 77 个相关用例通过、`ruff` 干净 |
| **v2.0 P2（故障诊断恢复 Agent）** | `f7aaa96` | 31/31 通过、`ruff` 干净 |
| **v2.0 P3（Benchmark v2 + 前端轨迹/诊断）** | `575f39d` | 60/60 通过、Benchmark v2 L0 12/12 通过、前端构建 & 28/28 单测通过 |
| **ETLA P0（统一元数据 + 语义检索骨架）** | `fcca6f7` | 17/17 通过、`ruff` 干净 |
| **ETLA P1（6 层只读 SQL 网关与脱敏执行）** | `da397b0` | 44/44 通过（含 26 条对抗用例 100% 拦截、哈希链 `verified`）、`ruff` 干净 |
| **ETLA P2（Analysis 问数引擎与 SSE）** | `44a9ad2` | 34/34 通过（含 EXPLAIN 自修与 `\n\n` SSE）、`ruff` 干净 |
| **ETLA P3（Qdrant/ES 适配器 + 映射注入 + 飞轮）** | `eefdfd7` | 23/23 通过、`ruff` 干净 |
| **ETLA P4/P5（ETLA 路由 + 前端 Studio + v3 验收）** | `a61c983` | 42/42 通过、前端 `vue-tsc && vite build`（1.02s）& `vitest` 28/28 通过 |

---

## 11. 待推进与后续事项

1. **数据库迁移应用**：在真实 PostgreSQL 环境执行 `cd api && alembic upgrade head` 落库 `e5a1f3b8c204`（`analysis_sessions` / `analysis_queries`）。
2. **真实模型与集群验收**：配置 `DEEPSEEK_API_KEY` 运行 `python -m app.scripts.run_benchmark --dataset v2 --backend deepseek`，并在真实浏览器联调 `/studio` 与 `/analysis`。
3. **语义 Overlay 持久化评估**：若需将项目级 YAML Overlay 从内存/配置升格为数据库持久化表（`semantic_overlays`），需经 DBA 评审表结构与清理策略后再新增迁移。
