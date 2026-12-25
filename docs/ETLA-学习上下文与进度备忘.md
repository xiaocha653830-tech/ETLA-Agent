# ETL-Agent 学习上下文与进度备忘

> 本文档整理自两段 ChatGPT 学习记录（《提高业务建模能力 (2)》与《提高业务建模能力 (3)》），用于在新的会话中快速恢复上下文、接续学习与模拟面试训练。
>
> - 记录 1（Part 2）：<https://chatgpt.com/share/6b166695-eba4-83ee-bdbd-fb0dd02ed99a>
> - 记录 2（Part 3）：<https://chatgpt.com/share/6b1666b2-1ea0-83ec-ae3f-9895996d61af>

---

## 1. 学习目标与互动约定

- **学习目标**：以 `ETL-Agent` 项目为载体，系统提升**业务建模能力**、**源码阅读能力**，以及**后端 / AI Agent 工程面试表达能力**。
- **偏好的学习节奏与风格**：
  1. **小步推进**：一次只推进一个步骤，先操作或提问，再看结果，最后结合项目真实源码讲解。
  2. **指向明确**：讲解代码时直接点出具体类名、函数名与文件路径，**避免指向不明的表述**（如“最后三个方法”）。
  3. **模拟面试模式**：出题 → 我先作答 → 按 10 分制打分并逐点点评（指出概念误区 + 给出面试参考话术）→ 追问或进入下一题。

---

## 2. 已完成的学习内容

### 阶段一：大模型接入与 `/api/v1/pipelines/generate` 跑通（Part 2）

- **模型后端配置**：了解项目通过 `LLM_BACKEND` 切换后端（`fake` / `deepseek`），底层走 **OpenAI 兼容接口**，可通过修改 `api/.env` 接入阿里云百炼（DashScope）的 `qwen-plus`（支持 JSON 结构化输出）。
- **排错与验证经验**：
  - 先做独立的模型连通性测试，把“模型连接问题”与“Generate 业务流程问题”解耦。
  - 启动服务时必须在 `api/` 目录下且激活项目 `.venv`，并确认 `.env` 已生效，避免误落回 `FakeLLMClient`。
- **关键理解**：需求解析（`parse_requirement`）、算子匹配（`match_operators`）、方案生成（`generate_plan`）各司其职；例如 `phone` 字段脱敏规则属于 `generate_plan` 阶段决定的内容。

### 阶段二：执行前（Generate）全链路源码追踪（Part 2 后半 + Part 3 前半）

沿着 `POST /api/v1/pipelines/generate` 追踪至作业提交 SeaTunnel 执行之前：

1. **API 入口与请求校验**：`GenerateRequest`（Pydantic `BaseModel` + `Field` 约束），仅负责入参格式校验，不负责业务权限。
2. **多租户隔离与权限校验**：
   - `require_project_member()` + `ensure_role()` 校验项目成员与角色。
   - `authorized_datasource()` 使用 `db.get()` 查数据源并校验 `datasource.project_id`，一次性返回 `(Datasource, Membership)` 避免重复查询。
3. **数据源上下文组装（`EndpointContext`）**：
   - `_latest_profile()` 取出最新一次元数据探查记录 → `_to_context()` 构造 `@dataclass(frozen=True)` 的 `EndpointContext`。
   - **设计要点**：不直接传 ORM 对象；刻意**不传样本值**（防数据泄露）；单独保存 `profile_id` 便于追溯；限制表/字段数量防止 Prompt 超长。
   - **核心方法**：`to_prompt_text()`（拼装给 LLM 的元数据文本）、`find_table()`、`known_fields()`。
4. **LangGraph 状态机与需求解析**：
   - `build_initial_state()` 初始化 State，配合 `PostgresSaver` 实现断点持久化与澄清恢复。
   - `parse_requirement()` 调用 `llm.complete_json()` 解析需求；`_normalize_questions()` 将模型返回的 `need_clarification` 清洗为稳定的澄清问题列表，决定是否中断等待用户补充。
5. **算子匹配与防幻觉（`match_operators()`）**：
   - 模型选择算子 → `_normalize_steps()` 清洗输出 → 在算子能力注册表中精确校验；遇到不存在的算子标记 `unknown` 并阻断流程，不直接信任模型输出。

### 阶段三：后端 & AI Agent 模拟面试记录（Part 3 后半，第 1–6 题）

| 题号 | 考察主题 | 得分 | 已掌握 / 亮点 | 待巩固 / 薄弱点 |
|---|---|---|---|---|
| 第 1 题 | 项目整体架构与执行前业务流程 | 5.5 / 10 | 抓住权限校验、元数据、Prompt、方案与配置主线 | 需区分 `clarifications` 状态与历史对话、区分 System/User Prompt，并串联完整控制面流程 |
| 第 2 题 | 为什么需要算子注册表 | 8.5 / 10 | 明确 LLM 存在幻觉，必须用注册表精确校验并阻断非法算子 | — |
| 第 3 题 | 为什么要拆分 Plan 与 Config 两阶段 | 7.0 → 7.5 / 10 | 理解先生成结构化 Plan 再由程序渲染 HOCON 可降低出错率；提出在渲染前由状态机填充固定必填属性 | 明确概念：**Plan 成功但 Config 渲染失败时，整次 Generate 必须算失败** |
| 第 4 题 | 数据库事务与跨库数据迁移一致性 | **4.5 / 10** | 意识到源库只读不存在跨库事务 | **重点薄弱项**：① 误以为大批量迁入靠单事务自动回滚（实际分批写入可能已落库 5 万条）；② 仅靠前端禁用按钮无法防重；需掌握服务端幂等、影子表/原子换表、分批与重试设计 |
| 第 5 题 | 异步任务设计、防丢、超时与防重（多轮追问） | 6.5 → 7.0 → 8.0 → 9.0 / 10 | 从零补齐同步 vs 异步概念；掌握任务持久化防丢失、超时机制、不同用户不共用 `PipelineRun`、同用户同配置 `RUNNING` 态拒绝重复提交 | 需进一步结合项目 Outbox + Celery + 租约心跳机制深化 |
| 第 6 题 | 数据库事务与并发控制（Race Condition） | 8.5 / 10 | 准确指出并发下两个请求检查时都未看到 `RUNNING` 任务导致双写 | 面试需准确说出术语 **并发竞争条件（Race Condition）**，以及普通 `SELECT` 无法锁住业务条件；已知三种思路：唯一约束 / 分布式锁 / 行级锁 |

---

## 3. 当前精确断点（下次从这里直接继续）

上一轮对话刚完成 **第六题** 点评，并抛出了 **第七题**，尚未作答：

### 待回答：第七题 — 数据库唯一约束

> 假设使用 PostgreSQL 作为 ETL-Agent 的平台数据库，希望实现：
> **同一个项目中，同一条迁移任务最多只能有一条 `RUNNING` 记录。**
>
> 示例数据：
>
> | `run_id` | `project_id` | `task_key` | `status` |
> |---|---|---|---|
> | 001 | P001 | orders-migration | `RUNNING` |
> | 002 | P001 | orders-migration | `FAILED` |
> | 003 | P001 | products-migration | `RUNNING` |
>
> 要求：允许 `FAILED` 任务重新执行，但不允许同一个 `task_key` 同时出现两条 `RUNNING`。
>
> **问题**：你认为应该在 Python 代码中判断，还是在 PostgreSQL 数据库中增加约束？为什么？
>
> **提示**：思考一下，如果两个请求同时插入，谁最有能力保证数据不会重复？

---

## 4. 后续建议学习路线

1. **立即接续**：回答第七题，深入理解 PostgreSQL **部分唯一索引（Partial Unique Index）**、冲突捕获与幂等返回。
2. **补强薄弱项**：重点复盘第 4 题（跨库迁移一致性、分批写入与幂等）与第 5–6 题（异步任务、Outbox 模式、并发控制）。
3. **继续源码追踪（执行后链路）**：
   - M5 确定性静态门禁与不可变版本冻结
   - M6 Prepare / 双维独立审批 / Commit
   - M7 安全内核与单次能力令牌
   - M8 Celery Worker + Outbox 分发 + 租约 Fencing
   - M9–M10 SeaTunnel 数据面执行、质量分流、预算监督与 Doris 影子表原子换表
   - M11 哈希链证据账本与离线审计验证
