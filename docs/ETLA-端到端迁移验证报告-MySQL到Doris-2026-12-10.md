# ETL-Agent 真实数据端到端迁移验证全链路报告（MySQL → Doris）

- **验证日期**：2026-12-10
- **验证结论**：**全部通过（PASSED）**
- **验证目标**：将本机 MySQL `etl_agent` 库中的 `demo_customers`（4 行）、`demo_products`（4 行）、`demo_orders`（5 行），总计 13 行真实数据，完整通过 ETL-Agent 公开业务流程迁移至 Doris `etl_agent_target`，并完成表结构、字段映射、全量数据内容、外键完整性及审计证据链核验。
- **安全合规说明**：本报告严格脱敏，不包含任何数据库密码、API Key、JWT 或能力令牌明文；全程未删除或覆盖已有 MySQL/Doris 数据库、容器、数据卷及原有数据源配置。

---

## 1. 完整架构与真实调用链

```mermaid
flowchart TD
    A["1. 数据源登记与只读探查<br/>(MAKER: /datasources, /test, /profile)"] --> B["2. 自然语言方案生成<br/>(MAKER: /pipelines/generate → DeepSeek LLM + LangGraph)"]
    B --> C["3. 确定性 5 项门禁与版本冻结<br/>(MAKER: /versions/{id}/freeze → sha256)"]
    C --> D["4. 生成准备单与风险评级<br/>(MAKER: /preparations → P0-P3 + Shadow Table)"]
    D --> E["5. 双维职责分离审批<br/>(CHECKER_DATA & CHECKER_SECURITY: /approvals/{id}/decide)"]
    E --> F["6. Commit 事务收口<br/>(OPERATOR: /commits → 账本检查 + 审批/指纹复核 + PDP + Ed25519 单次令牌 + Outbox)"]
    F --> G["7. Celery Beat 周期投递<br/>(outbox.dispatch → Redis)"]
    G --> H["8. Celery Worker (-P solo) 消费<br/>(execution.run → run_execution() 原子认领 + 幂等台账)"]
    H --> I["9. SeaTunnelDataPlane + ToolBroker<br/>(验签 + 原子消费单次令牌 + 运行时 HOCON 注入)"]
    I --> J["10. DorisPublisher.prepare()<br/>(CREATE TABLE shadow LIKE formal)"]
    J --> K["11. SeaTunnel Zeta 2.3.13<br/>(POST /submit-job → GET /job-info/{jobId} 轮询 + 预算监控)"]
    K --> L["12. DorisPublisher.report() & publish()<br/>(行数/Schema 校验 → ALTER TABLE REPLACE WITH shadow swap=true)"]
    L --> M["13. 终态落库与证据链归档<br/>(ExecutionRun=succeeded, QualityReport, AuditLedger)"]
```

### 核心代码实现路径

| 环节 | 核心文件 | 关键函数 / 类 |
|---|---|---|
| 数据源连接与探查 | `api/app/services/datasource.py` | `build_engine()`, `test_connection()`, `profile_datasource()` |
| 方案生成与 HOCON 渲染 | `api/app/services/orchestrator.py`, `api/app/services/config_renderer.py` | `build_generation_graph()`, `render_seatunnel_config()` |
| 确定性门禁与版本冻结 | `api/app/services/gate.py`, `api/app/services/versioning.py` | `run_gate()`, `freeze_version()`, `compute_fingerprint()` |
| 准备单与双维审批 | `api/app/services/approval.py` | `rate_risk()`, `create_preparation()`, `decide()` |
| Commit 与能力令牌签发 | `api/app/services/commit.py`, `api/app/services/capability.py`, `api/app/services/pdp.py` | `commit_preparation()`, `issue_capability()`, `get_pdp().decide()` |
| Outbox 与 Celery 编排 | `api/app/services/outbox.py`, `api/app/worker/celery_app.py`, `api/app/worker/tasks.py` | `enqueue()`, `dispatch_pending()`, `execute_run()` |
| 原子认领、幂等与租约 | `api/app/services/execution.py`, `api/app/services/lease.py` | `claim_run()`, `submit_job_once()`, `run_execution()`, `fenced_update()` |
| 副作用唯一出口 | `api/app/services/tool_broker.py` | `ToolBroker.execute()`, `verify_capability(..., consume=True)` |
| SeaTunnel 数据面适配器 | `api/app/services/seatunnel.py` | `render_runtime_config()`, `SeaTunnelDataPlane.submit()`, `_execute_job()` |
| Doris 影子表、校验与发布 | `api/app/services/quality.py` | `DorisPublisher.prepare()`, `report()`, `publish()` |
| 维护扫描与证据链巡检 | `api/app/services/maintenance.py`, `api/app/services/audit_verifier.py` | `sweep()`, `verify_chain()` |

---

## 2. 实际运行的服务与进程清单

所有 Python 控制面服务均统一在 `cwd=C:\Users\zzx\Desktop\11\ETL-Agent\api` 目录、附带 `NO_PROXY=127.0.0.1,localhost` 环境变量下启动，加载同一份 `api/.env` 与本地凭据库（`LOCAL_SECRET_FILE=C:/Users/zzx/Desktop/11/ETL-Agent/.secrets.enc`），共享同一套 PostgreSQL、Redis 与 Ed25519 能力令牌签名密钥。

| 服务 | 运行方式 / 容器名 | 实例数 | 进程 PID / 端口 | 健康与运行验证结果 |
|---|---|---|---|---|
| **FastAPI** | `uvicorn app.main:app --host 127.0.0.1 --port 8000` | 1 | PID `36624` / `36636`，端口 `8000` | `GET /health` → `{"status":"ok"}`；`GET /health/ready` → `{"status":"ready","database":"up"}` |
| **Celery Worker** | `celery -A app.worker.celery_app worker -P solo -l info` | 1 | PID `2864` / `8584` | 已注册 `outbox.dispatch`、`execution.run`、`maintenance.sweep`、`audit.verify`；成功消费全部 3 次 `execution.run` |
| **Celery Beat** | `celery -A app.worker.celery_app beat -l info` | 1（唯一单实例） | PID `39296` / `39308` | 按周期调度 `dispatch-outbox`（15s）、`maintenance-sweep`（60s）、`audit-verify`（300s） |
| **SeaTunnel Zeta** | Docker `etl-seatunnel-zeta` | 1 | `127.0.0.1:8080` | `GET /overview` → v2.3.13, `workers=1`, `finishedJobs=3`, `failedJobs=0` |
| **Doris FE / BE** | Docker `etl-doris-fe` / `etl-doris-be` | 1 FE + 1 BE | FE `8030` / `8050->9030`，BE `8040` | FE `healthy`，`SHOW BACKENDS` 显示 `Alive=true` |
| **PostgreSQL** | Docker `etl-postgres` | 1 | `127.0.0.1:5432` (`etl_agent`) | `healthy`，`SELECT 1` 通过 |
| **Redis** | Docker `etl-redis` | 1 | `127.0.0.1:6379/0` | `healthy`，`PING -> True` |
| **MySQL（源库）** | 宿主机现有服务 | 1 | `127.0.0.1:3306` (`etl_agent`) | 容器内 `host.docker.internal:3306` 可达；源表 4/4/5 行完好 |

---

## 3. 数据源双地址配置与元数据探查结果

- **项目**：`演示项目`（`project_id = aae93954-03f3-409b-9408-0f8139c641f1`），具备完整 5 角色成员（`maker`、`checker_data`、`checker_security`、`operator`、`auditor`）。
- **双地址隔离配置**（通过公开 API 新建，未修改用户原有数据源）：

| 数据源名称 | 数据源 ID | 类型 | 宿主机（API 探查 / DorisPublisher） | 容器内（SeaTunnel Zeta） | 探查 Profile ID | 连通性测试 |
|---|---|---|---|---|---|---|
| `MySQL源-etl_agent(容器双地址)` | `60be1d43-e10f-407d-9a32-5778467906b6` | `mysql` | `host=127.0.0.1, port=3306, database=etl_agent` | `url=jdbc:mysql://host.docker.internal:3306/etl_agent` | `767b5b9b-d375-481b-bcc0-de428ec7e163` | 通过（73 ms） |
| `Doris目标-etl_agent_target` | `22db219b-6a79-44c2-87a1-1cd37e1fb757` | `doris` | `host=127.0.0.1, port=8050, sql_host=127.0.0.1, sql_port=8050, database=etl_agent_target` | `fenodes=etl-doris-fe:8030` | `cd121c7c-5028-4021-b1dc-31be69bc761d` | 通过（159 ms） |

---

## 4. 本次迁移任务、审批、执行与 SeaTunnel 标识汇总

### 4.1 方案生成、冻结与双维审批（阶段五）

| 目标表 | 生成任务 ID (`pipeline_run_id`) | 冻结版本 (`version_id` / 版本号) | 制品指纹 (`sha256` 前 12 位) | 准备单 ID (`preparation_id`) | 风险等级 | 数据审批 (`checker.data`) | 安全审批 (`checker.security`) | 影子表名 | 只读预检 |
|---|---|---|---|---|---|---|---|---|---|
| `demo_customers` | `28b52b4d-df01-423a-bc9a-6379044b6f93` | `40a372be-d10f-427c-81b0-03149ad82aee` (`v6`) | `b3618a591ec6` | `20e8b209-904f-4800-837d-159dfae635ff` | `P0` | `310b4154-452c-4ffd-9319-2f1c680381db` (`approved`) | `8f8b0d31-a283-4be2-919d-3c045193a30b` (`approved`) | `demo_customers__shadow_v6` | 通过 |
| `demo_products` | `3e4da476-97f6-4333-8308-67ababda63d7` | `dfd81e9b-0c65-4391-98f7-625b7081ada3` (`v7`) | `ed132837fa5e` | `02e43502-1535-4590-b96f-d0ac243058e3` | `P0` | `56227923-0084-4b4a-a7e6-e05e5c529aeb` (`approved`) | `5753d3f0-e37a-40e0-a37f-dd912854118e` (`approved`) | `demo_products__shadow_v7` | 通过 |
| `demo_orders` | `0c0d4cc3-917f-458d-b929-dff570cde744` | `9b632e6c-6001-4171-aee9-1c6b9f159caa` (`v8`) | `5a22eacbc03a` | `9bdab470-b7ef-4739-a969-a1d5d3846333` | `P1` | `b0af0758-8090-4696-b291-740f7294e85d` (`approved`) | `139fdd97-6ef7-4a6e-a880-2adfa4684aaa` (`approved`) | `demo_orders__shadow_v8` | 通过 |

> 全部 3 个冻结版本均通过确定性门禁 5/5 检查：`配置语法`、`方案结构`、`算子在册与属性齐备`、`Schema 对齐`、`方案与配置一致`。

### 4.2 Commit、Outbox、Celery 与 SeaTunnel 执行证据（阶段六）

| 目标表 | 执行运行 ID (`run_id`) | 能力令牌 ID (`capability_id`) | Outbox 状态 | 令牌消费 | 幂等台账 (`data-plane.submit-job`) | SeaTunnel Job ID | 读取行 / 写入字节 | 发布时间 (`published_at`) | 终态 |
|---|---|---|---|---|---|---|---|---|---|
| `demo_customers` | `6d3d2dad-35a2-40d2-83a9-4495677b5112` | `ebc55c3a-15de-44f8-84ff-4459745ffd9c` | `dispatched` (1 次) | `True` | `succeeded` | `1183239830646030337` | `4` / `313 B` | `2026-12-10T02:52:46Z` | `succeeded` |
| `demo_products` | `39c4dbf5-cb0c-464a-a44a-57d49976e53f` | `f52b3cd4-9100-4248-acc9-6a67753254ac` | `dispatched` (1 次) | `True` | `succeeded` | `1183239830646292481` | `4` / `198 B` | `2026-12-10T02:52:58Z` | `succeeded` |
| `demo_orders` | `0eb2d57b-7cf4-4834-ada9-f4871967714f` | `37e00adb-8250-4987-9337-75d41f8e7d7b` | `dispatched` (1 次) | `True` | `succeeded` | `1183239830646554625` | `5` / `582 B` | `2026-12-10T02:53:13Z` | `succeeded` |

---

## 5. 字段映射验证结果

三张表共 16 个字段均采用确定性 1:1 同名映射，经门禁 `Schema 对齐` 与 `方案与配置一致` 校验通过，并与 Doris 落库结果一致：

| 表名 | 字段映射（源 → 目标） | 敏感分级（最高） |
|---|---|---|
| `demo_customers` | `id -> id`, `username -> username`, `email -> email`, `city -> city`, `created_at -> created_at` | `L3` (`username`, `email`) |
| `demo_products` | `id -> id`, `product_name -> product_name`, `price -> price`, `category -> category` | `L3` (`product_name`) |
| `demo_orders` | `id -> id`, `customer_id -> customer_id`, `product_id -> product_id`, `quantity -> quantity`, `total_amount -> total_amount`, `status -> status`, `created_at -> created_at` | `L2` |

---

## 6. 三张 Doris 目标表结构与全量数据核对结果

Doris `etl_agent_target` 现有表：`demo_customers`、`demo_products`、`demo_orders` 及原子换表（`swap=true`）保留的 3 张旧空影子表（`demo_customers__shadow_v6`、`demo_products__shadow_v7`、`demo_orders__shadow_v8`）。

### 6.1 表结构、主键与行数汇总

| 表名 | Doris 主键模型 | MySQL 行数 | Doris 行数 | Doris 去重主键数 | 逐行逐字段全量比对 |
|---|---|---|---|---|---|
| `demo_customers` | `UNIQUE KEY(id)` | 4 | 4 | 4 | **100% 一致** |
| `demo_products` | `UNIQUE KEY(id)` | 4 | 4 | 4 | **100% 一致** |
| `demo_orders` | `UNIQUE KEY(id)` | 5 | 5 | 5 | **100% 一致** |
| **合计** | — | **13** | **13** | **13** | **100% 一致** |

### 6.2 全量数据内容核对（全部 13 行）

**`demo_customers`（4 行）**

| id | username | email | city | created_at |
|---:|---|---|---|---|
| 1 | 张三 | zhangsan@example.com | 北京 | 2026-12-03 16:38:52 |
| 2 | 李四 | lisi@example.com | 上海 | 2026-12-03 16:38:52 |
| 3 | 王五 | wangwu@example.com | 广州 | 2026-12-03 16:38:52 |
| 4 | 赵六 | zhaoliu@example.com | 深圳 | 2026-12-03 16:38:52 |

**`demo_products`（4 行）**

| id | product_name | price | category |
|---:|---|---:|---|
| 1 | 机械键盘 | 299.00 | 数码 |
| 2 | 无线鼠标 | 129.00 | 数码 |
| 3 | 显示器 | 1299.00 | 数码 |
| 4 | 办公椅 | 599.00 | 家具 |

**`demo_orders`（5 行）及外键关联验证**

- 孤立客户引用检查（`LEFT JOIN demo_customers WHERE c.id IS NULL`）：**0 行**
- 孤立商品引用检查（`LEFT JOIN demo_products WHERE p.id IS NULL`）：**0 行**
- 三表关联查询结果（全部 5 行均成功匹配）：

| order_id | customer_id (username) | product_id (product_name) | quantity | total_amount | status | created_at |
|---:|---|---|---:|---:|---|---|
| 1 | 1 (张三) | 1 (机械键盘) | 1 | 299.00 | paid | 2026-12-03 16:38:52 |
| 2 | 1 (张三) | 2 (无线鼠标) | 2 | 258.00 | paid | 2026-12-03 16:38:52 |
| 3 | 2 (李四) | 3 (显示器) | 1 | 1299.00 | paid | 2026-12-03 16:38:52 |
| 4 | 3 (王五) | 4 (办公椅) | 1 | 599.00 | unpaid | 2026-12-03 16:38:52 |
| 5 | 4 (赵六) | 1 (机械键盘) | 2 | 598.00 | paid | 2026-12-03 16:38:52 |

> 核查结论：无重复数据、无异常 NULL、无中文 UTF-8 截断、`DECIMAL(10,2)` 金额精度与 `DATETIME` 时间戳与 MySQL 源端完全一致。

---

## 7. 数据质量与审计证据链检查结果

### 7.1 数据质量报告（`quality_reports`）

| 表名 | `source_rows` | `valid_rows` | `rejected_rows` | `error_dist` | `error_table` |
|---|---:|---:|---:|---|---|
| `demo_customers` | 4 | 4 | 0 | `{}` | `None` |
| `demo_products` | 4 | 4 | 0 | `{}` | `None` |
| `demo_orders` | 5 | 5 | 0 | `{}` | `None` |

### 7.2 审计证据链校验（`verify_chain`）

- **状态**：`verified`
- **校验范围**：`seq 1..27`（共 27 条连续账本记录）
- **链头哈希**：`14d053535e50a1e9b9b7eec6e5eb834b900019085a41dc3f5c02d034e2c0fcee`
- **签名检查点**：`anchors_checked = 1`，`anchors_verified = 1`
- **失败记录**：`failures = []`

---

## 8. 发现的问题及修复记录

1. **本地凭据库路径与工作目录冲突**
   - **根因**：`api\.secrets.enc` 无法用当前 `APP_SECRET_KEY` 解密，而现有数据源凭据与 `capability-signing-key-v1` 存储在项目根目录 `.secrets.enc`。在 `cwd=api/` 启动时默认加载相对路径 `.secrets.enc` 会触发 `SecretBackendUnavailable`。
   - **修复**：备份 `api/.env` 至 `api/.env.bak.20261210`，在 `api/.env` 追加 `LOCAL_SECRET_FILE=C:/Users/zzx/Desktop/11/ETL-Agent/.secrets.enc`（未删除任何旧文件）。
2. **本机系统代理拦截回环地址**
   - **根因**：Windows 系统代理配置导致 `urllib`/`requests` 访问 `127.0.0.1:8000` 或 `127.0.0.1:8080` 时误走代理返回 502。
   - **修复**：启动 FastAPI、Celery Worker、Celery Beat 时注入 `NO_PROXY=127.0.0.1,localhost`。
3. **LLM 首次生成 `demo_customers`（`v5`）将布尔属性输出为字符串**
   - **现象**：LLM 输出 `"sink.enable-2pc": "true"`，确定性门禁按契约正确拦截（`409` 并置 `v5` 为 `rejected`）。
   - **处理**：在自然语言需求中明确布尔属性需为 JSON 原生 `true/false` 后重新生成，`v6`–`v8` 全部一次性通过 5/5 门禁。
4. **宿主机与容器双地址分离及 Doris 目标表前置要求**
   - **根因**：`DorisPublisher.prepare()` 要求目标正式表预先存在（执行 `CREATE TABLE shadow LIKE formal`）；且 SeaTunnel 容器内访问宿主机 MySQL 与 Doris FE 需分别使用 `host.docker.internal:3306` 与 `etl-doris-fe:8030`。
   - **处理**：在 Doris `etl_agent_target` 预建三张结构对齐的空正式表，并通过公开 API 新建双地址数据源（不覆盖用户原有数据源），使宿主机探查与容器执行同时无缝通过。

---

## 9. 尚未解决的问题与后续优化建议

1. **`api/.secrets.enc` 旧文件残留**：当前已通过 `LOCAL_SECRET_FILE` 显式指向根目录 `.secrets.enc` 隔离冲突，建议确认无历史用途后手动归档或清理 `api/.secrets.enc`。
2. **Doris 正式表前置依赖**：目前 `DorisPublisher.prepare()` 要求正式表已存在；后续如需支持“全新目标表自动建表”，建议在受管审批流内增加可控 DDL 预建步骤。
3. **LLM 算子属性类型提示增强**：建议在 `api/app/services/prompts.py` 中进一步强调注册表 `boolean` 类型属性必须输出 JSON 原生 `true/false`，降低门禁打回概率。
4. **生产环境密钥治理**：当前开发/演示环境使用 `SECRET_BACKEND=local`，上线生产前应切换为健康可用的 Vault KV v2 并配置 HTTPS 的 SeaTunnel REST 地址。
