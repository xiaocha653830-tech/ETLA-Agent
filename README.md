# ETLA-Agent v2.0 — 双引擎数据集成与智能分析平台

> **ETLA = Extract、Transform、Load、Analysis**

自然语言驱动 + 安全内核治理的双引擎数据平台：
- **ETL Engine**：自然语言需求生成结构化迁移方案，经确定性门禁、不可变版本冻结、双维度独立审批、单次能力令牌授权与预算监督，经质量分流后原子发布。
- **Analysis Engine**：与 ETL 并列运行，可独立对 Source、Target 或任意授权数据源执行受控只读 NL2SQL 分析、确定性统计、声明式图表（KPI / 柱状 / SVG 折线 / 饼图）与实时 SSE 推流。
- **Data Intelligence**：以动态 `MetadataProfile` 为唯一物理真值，叠加可选 `SemanticOverlay`，经 Embedding + Qdrant/ES（或离线同构仓储）四维隔离索引，在正常生产 API 中为字段映射提供语义与 L1/L2 安全值域重合证据。
- **Unified Orchestrator**：统一业务调度入口，支持独立 `analysis`、独立 `migration` 与 `hybrid`（源端分析 → 用户确认 → 受管迁移规划 → 迁移后目标端对账）三种模式，不绕过任何既有 RBAC、Gate、Approval 与 ToolBroker。

---

## 文档导航

| 文档 | 说明 |
|------|------|
| [`docs/ETLA-ARCHITECTURE.md`](docs/ETLA-ARCHITECTURE.md) | **ETLA v2.0 架构设计**：双引擎架构、Analysis 安全边界、Data Intelligence 生产链路、Unified Orchestrator 状态机与配置 |
| [`docs/ETLA-IMPLEMENTATION-STATUS.md`](docs/ETLA-IMPLEMENTATION-STATUS.md) | **实现状态与审计追踪表**：代码审计基线、P0/P1/P2 实现矩阵、测试覆盖与外部集群验证声明 |
| [`docs/PRD-ETLA-Agent-v2.0.md`](docs/PRD-ETLA-Agent-v2.0.md) | ETLA-Agent v2.0 需求规格说明书 |
| [`docs/SPEC-ETLA-Agent-v2.0.md`](docs/SPEC-ETLA-Agent-v2.0.md) | ETLA-Agent v2.0 技术设计规格说明书 |
| [`docs/DEV-GUIDE-ETL-Agent-v1.0.md`](docs/DEV-GUIDE-ETL-Agent-v1.0.md) | 开发与运维手册（环境端口、启动步骤、故障排查表） |
| [`deploy/README.md`](deploy/README.md) | 数据面环境部署说明（Doris / MySQL / SeaTunnel） |

---

## 核心架构

```text
                        ┌────────────────────────────────────┐
                        │        Unified Orchestrator        │
                        │    (/api/v1/orchestrator/*)        │
                        │    analysis | migration | hybrid   │
                        │  状态持久化(etla_tasks) · 恢复 · 审计 │
                        └─────────┬────────────────┬─────────┘
                                  │                │
            ┌─────────────────────▼──┐          ┌──▼──────────────────────┐
            │    Analysis Engine     │          │       ETL Engine        │
            │  (/api/v1/analysis/*)  │          │  (/api/v1/pipelines/*)  │
            │  - sqlglot AST 网关    │          │  - LangGraph 生成状态机  │
            │  - 独立只读账号(fail-  │          │  - 确定性 Gate + 渲染    │
            │    closed)             │          │  - 版本冻结 + 双维审批   │
            │  - 分方言只读/超时保护  │          │  - Capability/ToolBroker │
            │  - 实时 SSE + ChartSpec│          │  - SeaTunnel + 原子发布  │
            └────────────┬───────────┘          └────────────┬────────────┘
                         │                                   │
                         └──────────────┬────────────────────┘
                                        ▼
                        ┌────────────────────────────────────┐
                        │         Data Intelligence          │
                        │  MetadataProfile + SemanticOverlay │
                        │  → Embedding → Qdrant + ES(L1/L2)  │
                        │  → MappingCandidateRetriever       │
                        └────────────────────────────────────┘
                                        │
                                        ▼
                        ┌────────────────────────────────────┐
                        │     M11 不可篡改审计证据账本        │
                        │  SHA-256 哈希链 + Ed25519 签名检查点 │
                        └────────────────────────────────────┘
```

---

## 目录结构

```text
ETLA-Agent/
├── docs/                         # 架构设计、PRD/SPEC、实现状态与运维手册
├── api/                          # 控制面后端（FastAPI + SQLAlchemy 2.0 + LangGraph）
│   ├── app/
│   │   ├── api/routes/           # REST & SSE 路由（analysis / orchestrator / pipelines / datasources / approvals / runs / audit）
│   │   ├── core/                 # 配置、JWT/Ed25519 安全、统一错误码
│   │   ├── db/                   # 数据库引擎、会话、跨方言类型
│   │   ├── models/               # ORM 模型（identity / datasource / analysis / etla_task / pipeline / version / approval / execution / audit）
│   │   ├── schemas/              # Pydantic v2 请求/响应契约
│   │   ├── services/
│   │   │   ├── analysis/         # sqlglot AST 安全网关、分方言只读执行器、NL2SQL 引擎、统计与 ChartSpec
│   │   │   ├── semantic/         # Data Intelligence 运行时、OpenAI 兼容 Embedding、Qdrant/ES 四维隔离仓储、四信号检索器
│   │   │   ├── etla_orchestrator.py  # Unified Orchestrator 跨引擎调度与对账
│   │   │   └── ...               # 凭据托管、元数据探查、敏感分级、门禁、审批、预算、回滚、审计账本
│   │   ├── registry/             # M4 受管算子能力注册表
│   │   ├── worker/               # Celery Worker / Beat（Outbox 分发、租约心跳、维护巡检）
│   │   └── scripts/              # 种子数据、受管链路演示、Benchmark CLI、审计校验脚本
│   ├── alembic/                  # Alembic 数据库迁移脚本
│   └── tests/                    # pytest 自动化测试套件
├── web/                          # Vue 3 + TypeScript + Vite 前端控制台
│   ├── src/
│   │   ├── api/                  # 带鉴权 REST 客户端 + 实时 SSE 流式解析器
│   │   ├── components/analysis/  # 智能分析工作台（实时 SSE 进度 + SVG 折线/柱状/饼图/KPI）
│   │   ├── components/studio/    # ETL Studio（承接 Analysis 证据上下文、需求确认与方案预览）
│   │   ├── composables/          # 会话、加载状态、Analysis → ETL 跨页证据交接
│   │   └── views/                # 总览、数据源、Studio、分析、版本、审批、运行、治理、审计页
│   └── tests/                    # Vitest 单元测试
├── deploy/                       # 数据面本地环境（Doris / MySQL / SeaTunnel）
└── docker-compose.yml            # 控制面基础设施（PostgreSQL / Redis / Vault）
```

---

## 快速开始

### 1. 启动基础设施

```bash
docker compose up -d          # PostgreSQL / Redis / Vault
```

### 2. 启动后端控制面 API

```bash
cd api
cp .env.example .env          # 按需配置数据库、LLM、Embedding、Qdrant/ES 等环境变量
uv sync --extra dev           # 或 python -m venv .venv && pip install -e ".[dev]"
alembic upgrade head          # 应用全部迁移（含 Analysis 安全加固与 etla_tasks）
python -m app.scripts.seed    # 幂等创建「演示项目」与五角色账号（口令 Demo@12345）
uvicorn app.main:app --reload --port 8000
```

- 接口文档：<http://127.0.0.1:8000/docs>
- 演示五角色账号：`maker@example.com` / `checker.data@example.com` / `checker.security@example.com` / `operator@example.com` / `auditor@example.com`

### 3. 启动异步执行层（可选，用于受管作业分发）

```bash
cd api
celery -A app.worker.celery_app:celery_app worker -l info
celery -A app.worker.celery_app:celery_app beat -l info   # 单实例，避免重复投递
```

### 4. 启动前端控制台

```bash
cd web
npm install
npm run dev                   # 默认 http://127.0.0.1:5173
```

---

## 关键配置说明

| 环境变量 | 默认值 | 说明 |
| --- | --- | --- |
| `LLM_BACKEND` | `fake` | `fake`（离线确定性替身）或 `deepseek`（真实大模型） |
| `DATA_PLANE_BACKEND` | `unavailable` | `unavailable` 或 `seatunnel`（显式启用真实数据面） |
| `SEMANTIC_KNOWLEDGE_ENABLED` | `true` | 是否启用 Data Intelligence 语义索引与候选检索 |
| `SEMANTIC_STORE_BACKEND` | `memory` | `memory`（离线同构）或 `http`（对接真实 Qdrant + Elasticsearch） |
| `EMBEDDING_BACKEND` | `fake` | `fake`（离线确定性）或 `openai_compat`（真实 OpenAI 兼容 Embeddings） |
| `EMBEDDING_BASE_URL` / `EMBEDDING_API_KEY` | `""` | 真实 Embedding 服务地址与密钥（`EMBEDDING_MODEL=bge-m3`） |
| `ANALYSIS_MAX_ROWS` / `ANALYSIS_TIMEOUT_SECONDS` | `500` / `15` | Analysis 只读查询默认行数上限与数据库超时秒数 |

> **Analysis 只读账号要求**：在创建数据源时需配置独立 `readonly_credential`（或通过 `PUT /api/v1/datasources/{id}/readonly-credential` 单独配置），且指纹不得与主写凭据一致，否则 Analysis 引擎将按 fail-closed 拒绝打开查询连接。

---

## 测试与检查

### 后端测试与静态检查

```bash
cd api
# Windows
.\.venv\Scripts\pytest.exe -q
.\.venv\Scripts\ruff.exe check app tests

# Linux / macOS
./.venv/bin/pytest -q
./.venv/bin/ruff check app tests
```

### 前端测试、类型检查与构建

```bash
cd web
npm run test          # Vitest 单元测试
npm run build         # vue-tsc --noEmit && vite build
```

---

## 当前实现状态与验证边界

截至 **2026-12-15**（已完成功能收口，进入系统学习阶段）：
- **P0 Analysis 安全边界与线程安全**：`sqlglot` AST 只读网关、空白名单 fail-closed、Session 绑定与重校验 `MetadataProfile`、独立只读账号约束、PostgreSQL/MySQL/Doris/SQLite 分方言只读与超时 fail-closed、AST 敏感列投影别名脱敏、权限错误快速失败，以及 SSE 后台线程独立 SQLAlchemy Session 隔离与资源释放均已落地并测试通过。
- **P1 Data Intelligence 生产链路**：`POST /datasources/{id}/profile` 自动触发语义与安全值域索引（L3/L4 严格拦截），`POST /pipelines/generate` 自动装配 `MappingCandidateRetriever` 与安全值域证据并注入 Plan Prompt，支持 `OpenAICompatibleEmbeddingClient`、Overlay 维护与按 Profile 版本清理。
- **P1 Unified Orchestrator 与前端统一闭环**：
  - 独立分析（Analysis）、独立迁移（Studio）与跨引擎 Hybrid 编排（`POST /orchestrator/tasks/from-analysis` 复用已有成功分析结果 → Studio 确认需求生成受管 Plan → 原有冻结/审批/执行 → 基于真实 `ExecutionRun` 的 `COUNT / NULL COUNT / SUM` 全表聚合对账）三条路径清晰统一，支持 URL `?task_id=...` 刷新恢复。
  - 前端实现真实 SSE 阶段推流消费、SVG 折线图渲染及完整的 Hybrid 状态与对账差异明细展示。
- **P2 基础 CI**：已提供 [`.github/workflows/ci.yml`](.github/workflows/ci.yml)，自动执行离线 `pytest`、`ruff`、Alembic 单头检查、前端 `vitest`、`vue-tsc` 与 `vite build`。
- **验证声明**：离线自动化套件与本地 PostgreSQL (`etla_demo_dw`) + 真实大模型 5 轮问数已实测通过；真实外部集群（MySQL / Doris / SeaTunnel / Qdrant / Elasticsearch / Embedding 服务）需按 [`docs/ETLA-IMPLEMENTATION-STATUS.md`](docs/ETLA-IMPLEMENTATION-STATUS.md) 在具备外部环境时单独冒烟，CI 不伪称已覆盖外部集群。
