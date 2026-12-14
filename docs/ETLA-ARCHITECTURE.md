# ETLA v2.0 双引擎架构设计文档

> **ETLA = Extract、Transform、Load、Analysis**
> 本文档描述经过架构修复与双引擎闭环升级后的 ETLA-Agent v2.0 生产架构、安全边界与跨引擎契约。

## 1. 总体架构（双引擎并列 + 共享 Data Intelligence + Unified Orchestrator）

```text
                        ┌────────────────────────────────────┐
                        │        Unified Orchestrator        │
                        │  (/api/v1/orchestrator/*)          │
                        │  analysis | migration | hybrid     │
                        │  状态持久化(etla_tasks) · 恢复 · 审计 │
                        └─────────┬────────────────┬─────────┘
                                  │                │
            ┌─────────────────────▼──┐          ┌──▼──────────────────────┐
            │    Analysis Engine     │          │       ETL Engine        │
            │ (/api/v1/analysis/*)   │          │ (/api/v1/pipelines/*)   │
            │  - 独立分析 Source/Tgt  │          │  - LangGraph 状态机      │
            │  - sqlglot AST 网关    │          │  - Plan → Gate → Render │
            │  - 独立只读账号(fail-  │          │  - Freeze → 双维 Approval│
            │    closed)             │          │  - Capability/ToolBroker│
            │  - 分方言只读/超时保护  │          │  - SeaTunnel 受管执行    │
            │  - 实时 SSE + ChartSpec│          └────────────┬────────────┘
            └────────────┬───────────┘                       │
                         │                                   │
                         └──────────────┬────────────────────┘
                                        ▼
                        ┌────────────────────────────────────┐
                        │         Data Intelligence          │
                        │  MetadataProfile → Overlay 合并    │
                        │  → OpenAI-Compat / Fake Embedding  │
                        │  → Qdrant (向量) + ES (L1/L2 值域) │
                        │  → MappingCandidateRetriever       │
                        └────────────────────────────────────┘
```

### 核心职责边界
- **ETL Engine**：负责数据提取、转换、加载和受管迁移治理；所有写入操作必须经过版本冻结、确定性 Gate、双维人工 Approval、Capability / ToolBroker 和 SeaTunnel 受管执行。
- **Analysis Engine**：与 ETL 并列运行，负责对 Source、Target 或任意授权数据源进行只读自然语言问数、统计计算与声明式可视化；**绝不执行任何数据写入**。
- **Data Intelligence**：以 `MetadataProfile` 为唯一物理真值，叠加可选 `SemanticOverlay`，提供四维隔离（`tenant_id / project_id / datasource_id / profile_id`）的语义检索与安全值域重合证据。
- **Unified Orchestrator**：统一业务调度入口，不复制两个引擎的内部逻辑，通过结构化 `AnalysisEvidenceContext` 在 Analysis 与 ETL 之间传递只读证据，保留任务状态机、失败恢复与 M11 审计记录。

---

## 2. Analysis 安全边界（P0 纵深防御）

1. **L1–L4 SQL AST 安全网关**（`api/app/services/analysis/sql_guard.py`）：
   - 使用 `sqlglot` 按方言解析 SQL AST，彻底取代手写词法扫描；
   - 拦截空 SQL、多语句、MySQL 可执行条件注释（`/*!...*/`）、任何解析失败与未知语法（`exp.Command`）；
   - 顶层仅允许 `SELECT` 及集合运算（`UNION` / `INTERSECT` / `EXCEPT`），整棵 AST 严禁写/DDL/DCL/锁（`FOR UPDATE`）/`SELECT INTO`/危险函数（`SLEEP`、`PG_SLEEP`、`LOAD_FILE` 等）；
   - 完整提取 `FROM`、`JOIN`、逗号多表、CTE、子查询、标量子查询、`UNION`、Schema 前缀表引用；仅无前缀且命中 CTE 声明名时视为临时表，防止 `WITH secret AS (...) SELECT * FROM other_db.secret` 遮蔽绕过；
   - **空白名单一律 fail-closed 拒绝**；
   - 在 AST 层强制注入/收紧 `LIMIT` 并通过 AST 重新序列化 SQL（天然剥离注释）。
2. **Profile 与权限强绑定**（`api/app/api/routes/analysis.py`）：
   - 创建 `AnalysisSession` 必须要求数据源存在至少包含 1 张授权表的有效 `MetadataProfile`，并将 `profile_id` 持久化绑定到会话；
   - 每次执行查询前重新验证项目成员身份、数据源项目归属、绑定 `profile_id` 仍为最新有效版本以及授权表非空。
3. **独立只读数据库账号与分方言 fail-closed**（`api/app/api/routes/analysis.py`、`api/app/services/analysis/executor.py`）：
   - `Datasource` 新增 `readonly_credential_ref` / `readonly_credential_fingerprint`（提供登记时配置及 `PUT /api/v1/datasources/{id}/readonly-credential` 轮转接口）；
   - `open_readonly_engine()` 强制要求配置独立只读账号且指纹不得与主写账号相同，否则 fail-closed 拒绝；
   - 分方言数据库级只读与超时保护：
     - **PostgreSQL**：`SET LOCAL TRANSACTION READ ONLY` + `SET LOCAL statement_timeout` + `SET LOCAL lock_timeout`
     - **MySQL**：`SET SESSION TRANSACTION READ ONLY` + `SET SESSION MAX_EXECUTION_TIME`
     - **Doris**：`SET SESSION TRANSACTION READ ONLY` + `SET SESSION query_timeout`
     - **SQLite（离线测试）**：`PRAGMA query_only = ON`
   - 任何只读/超时保护语句失败或未知方言，一律立即抛出 `PermissionDenied`（fail-closed）并写入 `analysis.blocked` 审计；查询在显式事务中执行且结束后强制 `rollback`。
4. **L3/L4 动态脱敏与全事件审计**：
   - 结果集在返回与落库预览前经 `mask_result_rows()` 脱敏；
   - 成功（`analysis.executed`）、拦截（`analysis.blocked`）、失败（`analysis.failed`）、超时（`analysis.timeout`）全部记入 M11 哈希链审计账本。

---

## 3. Data Intelligence 生产链路（P1-A）

```text
POST /api/v1/datasources/{id}/profile
  └─► MetadataProfile 落库
  └─► SemanticRuntime.index_profile()
        ├─ merge_profile_with_overlay(..., auto_sync_safe_enums=True)
        │    ├─ L3/L4 敏感列硬拦截（绝不写入向量/ES 值域）
        │    └─ L1/L2 低基数样本二次 PII 复核后写入 safe_enum_values
        ├─ EmbeddingClient (OpenAICompatibleEmbeddingClient / FakeEmbeddingClient)
        ├─ QdrantColumnStore / InMemoryColumnSemanticStore (四维隔离)
        └─ ESValueStore / InMemoryValueCatalogStore (四维隔离)

POST /api/v1/pipelines/generate
  └─► pipelines._invoke_graph() 自动装配：
        semantic_retriever + source_overlay + target_overlay + tenant_id + project_id
  └─► orchestrator.generate_plan()
        └─ MappingCandidateRetriever.retrieve()（四信号：确定性 + 词法 + 向量 + 值域重合）
        └─ 候选矩阵注入 Plan Prompt → LLM 决策 → 确定性 Gate → Config Renderer
```

### 生产配置项（`api/app/core/config.py`）
| 环境变量 | 默认值 | 说明 |
| --- | --- | --- |
| `SEMANTIC_KNOWLEDGE_ENABLED` | `true` | 是否在生产 API 启用 Data Intelligence |
| `SEMANTIC_STORE_BACKEND` | `memory` | `memory`（离线同构）或 `http`（真实 Qdrant + ES） |
| `QDRANT_URL` / `QDRANT_COLLECTION` | `http://127.0.0.1:6333` / `etl_columns_v1` | Qdrant REST 地址与集合名 |
| `ES_URL` / `ES_VALUE_INDEX` | `http://127.0.0.1:9200` / `etl_value_catalog_v1` | ES REST 地址与值域索引名 |
| `EMBEDDING_BACKEND` | `fake` | `fake`（离线确定性）或 `openai_compat`（真实 OpenAI 兼容 Embeddings） |
| `EMBEDDING_BASE_URL` / `EMBEDDING_API_KEY` | `""` | 真实 Embedding 服务地址与密钥 |
| `EMBEDDING_MODEL` / `EMBEDDING_DIM` | `bge-m3` / `1024` | 模型名与向量维度 |

---

## 4. Unified Orchestrator 状态机与 Hybrid 闭环（P1-B / P1-C）

### API 入口
- `POST /api/v1/orchestrator/classify`：意图判定（`analysis` / `migration` / `hybrid`）
- `POST /api/v1/orchestrator/tasks`：统一创建并调度任务（支持 `auto` / `analysis` / `migration` / `hybrid`）
- `POST /api/v1/orchestrator/tasks/{task_id}/confirm-migration`：Hybrid 阶段 2（用户确认/修改需求 → 注入 `AnalysisEvidenceContext` → ETL Engine 生成 Plan）
- `POST /api/v1/orchestrator/tasks/{task_id}/reconcile`：Hybrid 阶段 3（受管执行完成后用 Analysis Engine 分析 Target → 输出迁移前后行数与指标对账）
- `POST /api/v1/orchestrator/tasks/{task_id}/retry`：从失败断点恢复，复用已完成前置产物

### 前端 Analysis → ETL 交互闭环
- `AnalysisWorkspace.vue` 通过 `streamSse()` 真正消费后端实时 SSE 流（`/analysis/sessions/{id}/query/stream`），实时呈现各阶段进度；
- `ChartRenderer.vue` 为 `line` 图表提供独立 SVG 折线图渲染（多序列折线、坐标轴、网格与数据点）；
- 点击“携带分析证据发起 ETL 迁移”将完整 `AnalysisEvidenceContext` 写入 `useAnalysisHandoff()` 并携带 `from_session` / `from_query` 跳转到 `/studio`；`StudioWorkspace.vue` 支持展示证据、URL 深链刷新恢复，并由用户审阅/修改需求后携带 `analysis_context` 发起 `POST /api/v1/pipelines/generate`。

---

## 5. 数据库迁移清单
1. `api/alembic/versions/f6b2c4d9e315_analysis_security_hardening.py`：`datasources` 增加 `readonly_credential_ref` / `readonly_credential_fingerprint`，`analysis_sessions` 增加 `profile_id` 外键。
2. `api/alembic/versions/a7c3d5e1f426_etla_unified_tasks.py`：新增 `etla_tasks` 表及索引。
