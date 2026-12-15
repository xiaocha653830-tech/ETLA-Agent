# ETLA-Agent v2.0 最终架构设计文档

> **ETLA = Extract、Transform、Load、Analysis**
> 更新日期：2026-12-15（功能开发收口基线）

## 1. 最终系统架构（双引擎并列 + Data Intelligence + Unified Orchestrator）

```text
                       ┌──────────────────────────────────────────┐
                       │         Vue 3 + TS 前端控制台            │
                       │  AnalysisWorkspace ──► StudioWorkspace   │
                       │  (实时 SSE + SVG 折线)   (统一 Hybrid 面板) │
                       └────────────────────┬─────────────────────┘
                                            │ REST / SSE (/api/v1)
                       ┌────────────────────▼─────────────────────┐
                       │         Unified Orchestrator             │
                       │       (/api/v1/orchestrator/*)           │
                       │  analysis | migration | hybrid           │
                       │  from-analysis 复用 · 门禁 · 全表聚合对账 │
                       └──────────┬───────────────────┬───────────┘
                                  │                   │
            ┌─────────────────────▼──┐             ┌──▼──────────────────────┐
            │    Analysis Engine     │             │       ETL Engine        │
            │ (/api/v1/analysis/*)   │             │ (/api/v1/pipelines/*)   │
            │  - sqlglot AST 网关    │             │  - LangGraph 状态机      │
            │  - 独立只读账号(fail-  │             │  - Plan → Gate → Render │
            │    closed)             │             │  - Freeze → 双维 Approval│
            │  - 分方言只读/超时保护  │             │  - Capability/ToolBroker│
            │  - AST 敏感列投影脱敏  │             │  - Celery/Outbox/Worker │
            │  - 线程隔离 SSE 推流   │             │  - SeaTunnel + 原子发布  │
            └────────────┬───────────┘             └────────────┬────────────┘
                         │                                      │
                         └──────────────────┬───────────────────┘
                                            ▼
                       ┌──────────────────────────────────────────┐
                       │           Data Intelligence              │
                       │  MetadataProfile + SemanticOverlay       │
                       │  → OpenAI-Compat / Fake Embedding        │
                       │  → Qdrant (向量) + ES (L1/L2 安全值域)   │
                       │  → MappingCandidateRetriever (四信号)    │
                       └────────────────────┬─────────────────────┘
                                            ▼
                       ┌──────────────────────────────────────────┐
                       │        M11 不可篡改审计证据账本          │
                       │    SHA-256 哈希链 + Ed25519 签名检查点   │
                       └──────────────────────────────────────────┘
```

---

## 2. 统一业务流程与职责边界

系统收口为三条清晰、互不重复的用户主路径：

1. **独立分析（Analysis）**：
   - 在 `AnalysisWorkspace` 选定已探查数据源 → 发起实时 SSE 问数（`POST /api/v1/analysis/sessions/{id}/query/stream`）→ 输出只读 SQL、脱敏预览、确定性统计与声明式图表（KPI / 柱状 / SVG 折线 / 饼图）。
2. **独立迁移（Migration）**：
   - 在 `StudioWorkspace`（未关联 Hybrid 任务）直接输入自然语言需求 → `POST /api/v1/pipelines/generate` → LangGraph 生成 Plan + Gate + SeaTunnel 配置 → 版本冻结 → 双维审批 → Commit / Capability → 受管执行。
3. **跨引擎闭环（Hybrid Orchestrator）**：
   - 入口 A：在 `AnalysisWorkspace` 对任意已成功的分析结果点击「进入 Hybrid 迁移编排」→ `POST /api/v1/orchestrator/tasks/from-analysis`（服务端校验项目/数据源归属与 `status=succeeded`，**直接复用已有分析结果，不重跑分析**）→ 跳转 `/studio?task_id=<id>`；
   - 入口 B：直接调用 `POST /api/v1/orchestrator/tasks`（`mode=hybrid` 或 `auto`）先执行源端只读分析 → 暂停在 `awaiting_confirmation`；
   - **用户确认规划**：在 `StudioWorkspace` 查看前置 Analysis 证据、审阅/修改迁移需求 → `POST /api/v1/orchestrator/tasks/{id}/confirm-migration`（校验前置 Analysis 成功 + `MAKER` 角色 → 委托 ETL Engine 生成 Plan & 草稿版本）；
   - **受管执行**：严格走原有冻结 → Gate → 双维 Approval → Capability / ToolBroker → Celery/Outbox/Worker → SeaTunnel 执行，绝不绕过；
   - **迁移后全表聚合对账**：在 `StudioWorkspace` 选择归属本迁移流程且状态为 `succeeded` 的真实 `ExecutionRun` → `POST /api/v1/orchestrator/tasks/{id}/reconcile` → 对源表与目标表执行只读全表聚合查询，输出 `COUNT`、`NULL COUNT`、`SUM`、`unavailable` 指标与 `discrepancies` 差异明细。

---

## 3. 关键安全与工程边界

1. **非开发环境密钥硬校验**（`api/app/core/config.py`）：
   - 通过绝对路径定位 `api/.env`；非 `dev` 环境拒绝空密钥、拒绝内置占位密钥 `DEV_DEFAULT_SECRET_KEY` 且要求长度 ≥ 32 字节。
2. **Analysis 纵深只读边界**（`api/app/services/analysis/`）：
   - `sqlglot` AST 解析（拒绝多语句、条件注释、未知语法 `exp.Command`、写/DDL/锁/INTO/危险函数、逗号多表/子查询/UNION/CTE 遮蔽绕过、空白名单 fail-closed）；
   - 独立只读账号凭据（与主写账号指纹隔离）；PostgreSQL / MySQL / Doris / SQLite 分方言只读与超时 fail-closed；显式事务强制 `rollback`；数据库权限错误 0 轮快速失败；
   - `mask_result_rows()` 优先沿 `sqlglot` AST 投影血缘将 L3/L4 敏感级传递到结果别名与表达式，对来源不明字符串表达式保守脱敏，同时放行非自然人业务维度名（如 `region_name`、`product_name`）与日期格式化函数，并做全量结果行兜底识别。
3. **SSE 线程安全与资源释放**（`api/app/api/routes/analysis.py`、`api/app/services/analysis/runtime.py`）：
   - 主请求线程仅向后台线程传递纯值 ID，后台线程独立创建并关闭自己的 SQLAlchemy Session（绝不跨线程共享请求 Session），并在 `finally` 中释放 Session 与只读数据库引擎。
4. **全表聚合对账语义边界**（`api/app/services/etla_orchestrator.py`）：
   - 严格区分 `task.status == "succeeded"`（对账流程完成）与 `reconciliation_report.consistent`（数据指标是否一致）；
   - 无法比较的指标（如非数值列做 SUM、字段在 Profile 中缺失）明确标记 `unavailable`，绝不伪造一致，也不把限量预览当作全表统计。

---

## 4. 未来扩展方向（本轮有意暂不实施）

- `SemanticOverlay` 独立数据库表持久化（当前为进程内缓存，单进程学习环境完全够用）；
- 审批通过后的自动语义别名回流钩子（核心函数 `record_approved_plan_feedback` 已就绪）；
- Unified Orchestrator 全链路 Celery 异步化与多 Agent 协作。
