# ETLA-Agent v2.0 实现状态与验收清单

> 更新日期：2026-12-15（最后一轮功能收口完成，进入系统学习阶段）

---

## 一、核心能力实现状态矩阵

| 模块 | 实现状态 | 自动化测试验证 | 真实外部环境验证 |
| --- | --- | --- | --- |
| ETL Engine（LangGraph / Gate / 版本冻结 / 双维审批 / Capability / Outbox / 回滚） | 已实现且接通 | 离线全量 pytest 通过 | 此前已验证 MySQL → SeaTunnel → Doris 演示链路；本轮改动未触及数据面执行 |
| Analysis Engine（sqlglot AST / 独立只读账号 / 分方言 fail-closed / 脱敏 / SSE） | 已实现且接通 | `test_sql_guard.py`、`test_analysis_executor.py`、`test_analysis_api.py` 全通过 | 已在本地真实 PostgreSQL (`etla_demo_dw`) + 只读账号 `etla_ro` + 阿里云百炼 `qwen3.7-plus` 完成 5 轮端到端实测 |
| Data Intelligence（MetadataProfile → Overlay → Embedding → Qdrant/ES → Retriever） | 已实现且接通 | `test_data_intelligence_e2e.py`、`test_semantic_*.py` 全通过 | 真实 Qdrant / Elasticsearch / 独立 Embedding 服务待按需在外部集群冒烟 |
| Unified Orchestrator（analysis / migration / hybrid / from-analysis / 全表聚合对账） | 已实现且接通 | `test_unified_orchestrator.py`（5 用例全生命周期、门禁、复用与差异明细全通过） | 离线 SQLite 源/目标双库全表聚合已实测；真实跨库（MySQL → Doris）全表对账待外部集群环境复验 |
| 前端控制台（Analysis SSE + SVG 折线图 + Studio 统一 Hybrid 编排与对账面板） | 已实现且接通 | Vitest 31/31 + `vue-tsc --noEmit` + `vite build` 通过 | 本地 `127.0.0.1:5173` 可直接启动联调 |
| 基础 CI（`.github/workflows/ci.yml`） | 已实现 | 离线覆盖 pytest、ruff、alembic 单头检查、vitest、vue-tsc、vite build | 推送到 GitHub 后由 GitHub Actions 自动运行（不含真实外部集群） |

---

## 二、本轮最终收口（2026-12-15）关键改动

1. **P0 业务流程统一收口**：新增 `POST /api/v1/orchestrator/tasks/from-analysis` 复用已有成功 `AnalysisQuery` 创建 Hybrid 任务（服务端强校验归属与成功状态，不重跑分析）；前端 `AnalysisWorkspace.vue` 与 `StudioWorkspace.vue` 统一收口到 Hybrid 编排面板，支持 URL `?task_id=...` 刷新恢复与全流程展示。
2. **P1 SSE 线程安全修复**：`api/app/services/analysis/runtime.py` 提供独立后台线程 Session 工厂，`execute_query_stream` 不再跨线程共享请求 Session，并在正常结束、异常与客户端断开时确保 Session 与只读引擎释放。
3. **P1 Hybrid 全表聚合对账完善**：`_run_full_table_reconciliation()` 基于已执行 `PipelineVersion` 的 `EtlPlan` 对源/目标表执行明确只读聚合 SQL，比较 `COUNT`、`NULL COUNT`、`SUM`，无法比较项标记 `unavailable`，不一致时逐条列出 `discrepancies`，严格区分 `status=succeeded` 与 `consistent`。
4. **P2 后端分层与基础 CI**：核心 Analysis 运行时校验下沉至 `api/app/services/analysis/runtime.py`，新增 `.github/workflows/ci.yml`。
5. **前期安全与正确性收口**：非开发环境禁止内置默认 JWT 密钥、AST 敏感列投影别名脱敏、业务维度名防误脱敏、数据库权限不足 0 轮快速失败、Hybrid 前置 Analysis 与真实 `ExecutionRun` 双重门禁。

---

## 三、待在真实外部环境按需验证的项目（不伪称 CI 已覆盖）

1. 真实 MySQL 8.0 / Apache Doris 2.1.7 只读账号与 `SET SESSION TRANSACTION READ ONLY` / `query_timeout` 会话参数实测；
2. 真实 Qdrant (`SEMANTIC_STORE_BACKEND=http`) + Elasticsearch + 真实 `OpenAICompatibleEmbeddingClient` 端到端检索冒烟；
3. 真实 MySQL → SeaTunnel → Doris 受管迁移执行完成后的跨库 Hybrid 全表聚合对账联调。
