# ETLA v2.0 实现状态与审计追踪表

> 更新日期：2026-12-14
> 状态定义：
> 1. **已实现且生产链路已接通**
> 2. **已实现但未接入生产链路**
> 3. **部分实现**
> 4. **尚未实现**

---

## 一、改造前真实代码审计摘要（Audit Baseline）

| 能力域 | 改造前状态 | 原有问题与代码位置 |
| --- | --- | --- |
| Analysis SQL 安全网关 | 3. 部分实现 | `api/app/services/analysis/sql_guard.py` 使用手写词法扫描，仅匹配 `FROM`/`JOIN` 后单表，漏检逗号多表、子查询、CTE 遮蔽、`UNION` 及未知语法；`engine.py:137` 写为 `allowed_tables = {...} or None`，空白名单被当成无限制放行。 |
| Analysis 会话与只读隔离 | 3. 部分实现 | `api/app/api/routes/analysis.py` 创建 Session 不校验 `MetadataProfile`；`open_readonly_engine()` 复用主写账号 `credential_ref`；`executor.py:98-105` 对 MySQL/Doris 只读和超时设置失败用 `except Exception: logger.debug(...)` 静默跳过。 |
| Data Intelligence 语义链路 | 2. 已实现但未接入生产链路 | `QdrantColumnStore`、`ESValueStore`、`MappingCandidateRetriever`、`SemanticOverlay`、`extract_approved_aliases` 均未在 `datasources.py` 或 `pipelines.py` 装配调用；仅有 `FakeEmbeddingClient`；`generate_plan` 未传入 `raw_enum_by_column` 导致值域信号空转。 |
| Unified Orchestrator | 4. 尚未实现 | `api/app/services/etla_orchestrator.py` 仅有 78 行关键词函数 `classify_etla_intent()`，未挂载任何路由，无任务状态持久化、无 Hybrid 跨引擎编排与对账。 |
| 前端 Analysis → ETL 闭环 | 3. 部分实现 | `AnalysisWorkspace.vue:113` 仅用 `<RouterLink to="/studio">` 裸跳转丢失上下文；前端未消费后端 SSE 接口（且后端 SSE 为先攒批后一次性 yield）；`ChartRenderer.vue:21` 将 `line` 与 `bar` 合并按横向条形图渲染。 |

---

## 二、P0 / P1 / P2 实施后状态矩阵

| 模块 | 当前状态 | 关键实现文件 | 自动化验证 |
| --- | --- | --- | --- |
| P0：sqlglot AST 只读 SQL 网关 | 1. 已实现且生产链路已接通 | `api/app/services/analysis/sql_guard.py` | `tests/test_sql_guard.py`（53 用例全通过） |
| P0：分方言只读/超时 fail-closed + 事务强制回滚 | 1. 已实现且生产链路已接通 | `api/app/services/analysis/executor.py` | `tests/test_analysis_executor.py`（13 用例全通过） |
| P0：独立只读凭据 + Profile 绑定与重校验 | 1. 已实现且生产链路已接通 | `api/app/api/routes/analysis.py`、`api/app/api/routes/datasources.py`、`api/app/models/datasource.py`、`api/app/models/analysis.py`、`api/alembic/versions/f6b2c4d9e315_analysis_security_hardening.py` | `tests/test_analysis_api.py`（6 用例全通过） |
| P1-A：Data Intelligence 生产装配与值域证据 | 1. 已实现且生产链路已接通 | `api/app/services/semantic/embedding.py`、`api/app/services/semantic/runtime.py`、`api/app/services/semantic/overlay.py`、`api/app/api/routes/datasources.py`、`api/app/api/routes/pipelines.py`、`api/app/services/orchestrator.py` | `tests/test_data_intelligence_e2e.py` + `tests/test_semantic_*.py` 全通过 |
| P1-B：Unified Orchestrator（analysis/migration/hybrid） | 1. 已实现且生产链路已接通 | `api/app/models/etla_task.py`、`api/app/schemas/orchestrator.py`、`api/app/services/etla_orchestrator.py`、`api/app/api/routes/orchestrator.py`、`api/alembic/versions/a7c3d5e1f426_etla_unified_tasks.py` | `tests/test_unified_orchestrator.py`（全生命周期 + 对账 + 审计通过） |
| P1-C：前端 SSE、SVG 折线图与 Analysis→ETL 闭环 | 1. 已实现且生产链路已接通 | `web/src/api/client.ts`、`web/src/api/index.ts`、`web/src/composables/useAnalysisHandoff.ts`、`web/src/components/analysis/AnalysisWorkspace.vue`、`web/src/components/analysis/ChartRenderer.vue`、`web/src/components/studio/StudioWorkspace.vue`、`web/src/components/studio/GenerationForm.vue` | `web/tests/unit/analysis_handoff.spec.ts` + `vitest run`（31/31）+ `vue-tsc` + `vite build` 通过 |
| P2：审计全事件、迁移与文档 | 1. 已实现且生产链路已接通 | `api/app/services/audit.py`、`docs/ETLA-ARCHITECTURE.md`、`docs/ETLA-IMPLEMENTATION-STATUS.md` | M11 哈希链校验 `verified`；全量后端测试通过 |

---

## 三、尚未解决的问题与外部环境验证声明（Verification Debt）

1. **真实外部集群集成验证**：当前本地 CI/离线测试环境未启动真实的 MySQL、Doris FE、PostgreSQL、Qdrant、Elasticsearch、Embedding 模型与 DeepSeek LLM 服务，上述外部系统的集成通过协议级传输测试、内存 SQLite/同构仓储和确定性替身完成验证；在接入真实环境部署前，需针对真实 MySQL/Doris/PostgreSQL 只读账号权限、真实 Qdrant/ES 网络连通与真实 `EMBEDDING_BASE_URL` 跑一轮冒烟验证。
2. **SemanticOverlay 持久化**：当前 `SemanticRuntime` 将上传的 `SemanticOverlay` 保存在进程内映射表；多 Worker 水平扩展部署时建议后续增加 `semantic_overlays` 数据库表以实现跨进程共享。
3. **审批通过后自动别名回流**：`SemanticRuntime.record_approved_plan_feedback()` 已封装就绪，后续可在审批通过终态钩子中按需开启自动回流。
