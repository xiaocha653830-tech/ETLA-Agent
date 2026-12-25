# ETL-Agent v3.0 升级方案：融合 Data-Agent 语义知识库的多信号字段映射增强架构

> **文档定位**：在已落地的 **ETL-Agent v2.0**（受管安全内核 + ReAct 探查 + 门禁反思 + 故障恢复闭环）之上，规划 **v3.0** 的架构升级方案——复用 **Data-Agent** 的元数据知识库能力（Qdrant + Elasticsearch + Embedding），构建多租户隔离、版本化增量、PII 零泄露、可平滑降级的**语义知识增强与多信号字段映射决策引擎**。
>
> **源码核实说明**：本方案基于两个仓库的实际源码编制——`ETL-Agent`（`C:\Users\zzx\Desktop\11\ETL-Agent`）与 `Data-Agent` 完整实现（`C:\Users\zzx\Desktop\11\data-agent`；注：`data-agent_260713` 仅含初始化骨架）。
>
> **核心原则**：**不为了噱头增加多 Agent 或 LangGraph 节点；完整保留 ETL-Agent 现有的 Plan、M4 算子注册表、M5 确定性门禁、M6 双维审批、M7 安全内核、M8 Outbox/Celery 与 M9/M10 SeaTunnel 执行机制。**

---

## 1. 演进定位：v1.0 → v2.0 → v3.0

| 版本 | 核心定位 | 解决的核心问题 |
|---|---|---|
| **v1.0** | 受管 LLM 工作流 + 生产级安全执行底座 | 自然语言生成 HOCON、确定性静态门禁、双维审批、Ed25519 单次能力令牌、Outbox + Celery + SeaTunnel + Doris 影子表原子发布、哈希链审计 |
| **v2.0** | 闭环 Agent 控制系统 | Tier 1 只读 ReAct 探查（破除大库 20 表截断）、门禁驱动的 Reflection 局部自修、执行故障诊断与恢复提案闭环、Agentic Benchmark v2 |
| **v3.0（本方案）** | **语义知识增强的领域智能 ETL-Agent** | 解决异构命名（`cust_tel_no` ↔ `user_phone`）、历史缩写/暗码列（`f_area_cd` / `c_03`）、跨系统业务别名与同值域列对齐难题；建立「人类审批反馈 → 知识库沉淀」的领域数据飞轮 |

---

## 2. 现状源码核查与关键差距

### 2.1 Data-Agent 可借鉴能力与必须重构的缺陷

核查 `C:\Users\zzx\Desktop\11\data-agent` 核心链路（`build_meta_knowledge.py:start_build()` → `MetaKnowledgeService.build()` → `ColumnQdrantRepository` / `ValueESRepository` / `recall_column` / `recall_value`）：

- **高价值可复用思路**：
  1. **多 Facet 向量展开**（`meta_knowledge_service.py:_save_column_infos_to_qdrant()`）：将字段的 `name`、`description` 与每个 `alias` 分别向量化指向同一字段，显著提升语义召回率。
  2. **双引擎互补检索**：Qdrant 负责列名/业务描述/别名的语义匹配，Elasticsearch（`ik_max_word`）负责维度/枚举值域的字面与分词匹配。
  3. **结构化语义词典模型**（`conf/meta_config.py:MetaConfig`）：支持表/字段 `role`、`description`、`alias` 与业务指标 `MetricConfig`。
- **生产化必须重构的 4 个硬伤**：
  1. **破坏性重建**：`ColumnQdrantRepository._create_collection()` 与 `ValueESRepository.create_index()` 每次写入前都直接 `delete_collection` / `indices.delete`，导致全量删库与服务中断。
  2. **零隔离与过滤缺陷**：无 `tenant_id` / `project_id` / `datasource_id` / `profile_id` 字段；ES 的 `table_id` / `column_id` 甚至设了 `"index": False`，无法按条件过滤或删除。
  3. **严重 PII 泄露隐患**：`DWMysqlRepository.get_column_values(..., 10000)` 直接拉取 1 万条原始未脱敏值写入 ES，且 Qdrant `ColumnInfoQdrant.examples` 携带原始样本。
  4. **静态配置强耦合**：依赖单库直连 MySQL + 静态 `meta_config.yaml`，无法兼容 ETL-Agent 多租户动态探查与版本化 `MetadataProfile`。

### 2.2 ETL-Agent 现有探查与生成链路切入点

- **探查入库**：[`api/app/services/datasource.py`](../api/app/services/datasource.py) `profile_datasource()` 通过 `SqlInspector` 采集表/列结构，经 [`sensitivity.py`](../api/app/services/sensitivity.py) `assess_column()` / `mask_value()` 定级 L1–L4 并脱敏落库为不可变 `MetadataProfile`。
- **上下文与生成**：[`api/app/api/routes/pipelines.py`](../api/app/api/routes/pipelines.py) `build_endpoint()` 构造无样本无凭据的 [`EndpointContext`](../api/app/services/endpoint_context.py) → [`orchestrator.py`](../api/app/services/orchestrator.py) 执行 `parse_requirement` → `match_operators` → **`generate_plan`** → `generate_config` → `verify_plan_and_config` ↔ `reflect_and_repair`。
- **最佳切入点**：
  1. **离线/异步侧**：`profile_datasource()` 落库新 `MetadataProfile` 或更新项目语义词典（Overlay）后，异步触发 Celery 任务增量写入 Qdrant / ES。
  2. **在线侧**：在 **`generate_plan` 调用 LLM 之前** 插入纯服务层组件 `MappingCandidateRetriever`（不新增 Agent、不新增 LangGraph 节点），将多信号检索与确定性预检产出的 `MappingCandidateMatrix` 注入 `build_plan_messages()`；同时在现有 Tier 1 `agent_tools` 中补充一个只读工具 `search_semantic_columns` 供大库探查阶段按需调用。

---

## 3. v3.0 集成架构图

```mermaid
flowchart TD
    subgraph Ingest["离线 / 异步知识入库链路（增量、版本化、PII 零泄露）"]
        P1["ETL-Agent M2\nprofile_datasource() -> MetadataProfile\n含 DB 原生 comment + L1~L4 分级"]
        P2["可选语义 Overlay\nYAML 导入 / 项目词典 / 历史已审批映射回流"]
        P3["UnifiedMetadataBuilder\n物理真值 + 语义 Overlay 合并 + PII 硬过滤"]
        P4["Celery 异步任务\nsemantic.index_profile（UUIDv5 幂等增量）"]
        QD[("Qdrant: etl_column_semantics_v1\nPayload Index: tenant/project/ds/profile")]
        ES[("Elasticsearch: etl_value_catalog_v1\n仅 L1/L2 低基数安全枚举值")]

        P1 --> P3
        P2 --> P3
        P3 --> P4
        P4 --> QD
        P4 --> ES
    end

    subgraph Online["在线生成链路（复用现有 orchestrator，不增 Agent）"]
        O1["parse_requirement + match_operators\n（保留现有 Tier 1 ReAct 与 M4 注册表）"]
        O2["MappingCandidateRetriever\n确定性预匹配 + Qdrant/ES 批量召回 + 类型/敏感度预检"]
        O3["generate_plan (LLM)\n消费 Top-K 映射候选与证据，输出标准 EtlPlan"]
        O4["现有确定性闭环（零改动）\nconfig_renderer -> gate -> reflect -> 冻结/双维审批/Outbox/SeaTunnel"]

        O1 --> O2
        QD -. "多 Facet 语义向量召回" .-> O2
        ES -. "L1/L2 枚举值域重合召回" .-> O2
        O2 -- "MappingCandidateMatrix\n（不可用时自动降级为空）" --> O3
        O3 --> O4
    end

    O4 -. "M5/M6 冻结审批通过的异构映射\n沉淀回项目语义 Overlay（数据飞轮）" .-> P2
```

### 3.1 ETL-Agent v3.0 完整端到端链路图

> 采用单主轴纵向 `flowchart TD`（无嵌套 subgraph，控制横向宽度以保证清晰字号），完整呈现 ①→⑫ 主链路与四条核心闭环。

```mermaid
flowchart TD
    S1["1. 数据源接入与只读探查\nVault/Fernet 托管凭据 + MetadataProfile（L1~L4 分级）"]
    S1 --> S2["2. 装配 EndpointContext\n绑定 profile_id（无凭据、无样本）"]
    S1 -. "异步旁路增量入库" .-> KB[("语义知识库（四维隔离）\nQdrant 语义向量 + ES 仅 L1/L2 枚举")]

    S2 --> S3["3. parse_requirement\nTier 1 只读 ReAct 探查（<=6 步）"]
    S3 -- "缺关键参数" --> S3C["ask_clarification\nLangGraph interrupt / resume"]
    S3C --> S3

    S3 --> S4["4. match_operators\nM4 算子注册表精确防幻觉"]
    S4 -- "不支持" --> END_U(("END: unsupported"))

    S4 --> S5["5. MappingCandidateRetriever（v3.0，可降级）\n确定性预匹配 + Qdrant 语义 + ES 值域 + 类型预检"]
    KB -. "按 tenant/project/ds/profile 召回" .-> S5

    S5 --> S6["6. generate_plan & 渲染 HOCON\n基于 Top-K 证据产出 EtlPlan + 凭据占位配置"]
    S6 --> S7["7. verify_plan_and_config\nM5 确定性静态门禁 Dry-Run"]
    S7 -- "FAILED 且 <2 轮" --> S7R["reflect_and_repair\n消费报错局部自修"]
    S7R --> S6

    S7 -- "PASSED" --> S8["8. 落草稿 -> 质量规则 -> M5 门禁冻结\n生成不可变版本（SHA256 指纹）"]
    S8 --> S9["9. M6 Prepare & 双维独立审批（SoD）\n数据审批 + 安全审批"]
    S9 -. "已审批异构映射回流" .-> KB

    S9 --> S10["10. Commit 收口\nPDP + Ed25519 单次令牌 + 同事务写 Outbox"]
    S10 --> S11["11. Outbox -> Redis -> Celery Worker\n原子认领 + 租约 Fencing + ToolBroker 唯一出口"]
    S11 --> S12["12. SeaTunnel 写 Doris 影子表\n实时质量分流 + 五维预算监督"]

    S12 -- "校验通过" --> OK["Doris 影子表原子换表发布（SUCCEEDED）"]
    S12 -- "越界 / 报错" --> FAIL["协作式停止（正式表零污染 / 可选受管回滚）"]
    FAIL --> REC["AI 故障诊断 Agent（只读 ReAct）\n产出提案 -> 采纳生成新草稿"]
    REC -. "重走冻结与双维审批" .-> S8
```

*(注：M11 哈希链证据账本全程记录审批、Commit、`tool.invoked`、执行终态与回滚；Beat 定期执行 `audit.verify` 链校验与 `maintenance.sweep` 租约回收 / 过期 `profile_id` 索引 GC。)*

---

## 4. 核心架构与数据模型设计

### 4.1 统一元数据模型（Unified Metadata Model）

所有写入 Qdrant 与 Elasticsearch 的文档共享统一的隔离头 `MetadataScope`，由服务端从 `Project`、`Datasource`、`MetadataProfile` 强注入：

```python
class MetadataScope(BaseModel):
    tenant_id: str          # Project.tenant_id
    project_id: str         # Datasource.project_id
    datasource_id: str      # Datasource.id
    profile_id: str         # MetadataProfile.id（版本隔离键）
    engine: str             # mysql / postgresql / doris / clickhouse / ...

class UnifiedColumnDoc(BaseModel):
    scope: MetadataScope
    table_name: str
    column_name: str
    physical_type: str
    nullable: bool
    sensitivity_level: Literal["L1", "L2", "L3", "L4"]
    sensitivity_category: str | None = None
    # 语义增强字段（来源优先级：DB comment < YAML/API Overlay < 已审批历史映射）
    role: Literal["primary_key", "foreign_key", "dimension", "measure", "attribute"] | None = None
    description: str = ""
    aliases: list[str] = []
    # 仅 L1/L2 低基数枚举列允许填充；L3/L4 强制 []
    safe_enum_values: list[str] = []
    content_hash: str       # sha256(物理结构 + 语义增强)，用于增量跳过

class MappingCandidate(BaseModel):
    target_field: str
    target_type: str
    target_sensitivity: str
    score: float            # [0.0, 1.0] 融合置信度
    confidence_tier: Literal["high", "medium", "low"]
    recommended_transform: str | None = None  # 来自 field_mapping.py 确定性判定
    type_compatible: bool
    sensitivity_aligned: bool
    evidence: list[str]     # 例如：["向量命中别名'手机号'(0.89)", "枚举值重合 90%('华东','华南')"]
```

### 4.2 静态 YAML 与动态探查的兼容机制：「物理真值 + 语义 Overlay」

1. **物理真值优先**：动态 `MetadataProfile` 是唯一权威结构来源。在 [`datasource.py`](../api/app/services/datasource.py) `SqlInspector.list_columns()` 中顺带读取 `col.get("comment")`，使任意未配置 YAML 的数据库也能零配置获得基础字段描述。
2. **语义 Overlay 叠加**：兼容 Data-Agent 的 `meta_config.yaml` 结构（表/字段的 `description`、`alias`、`role`、`sync_enum`、`metrics`），按 `(project_id, datasource_id, table_name, column_name)` 叠加：
   - 命中物理字段 → 合并增强其描述、别名与角色；
   - 物理表/字段已删除或改名 → 标记 `orphaned` 并跳过索引，**绝不向模型暴露不存在的幽灵字段**。

### 4.3 租户、项目、数据源与元数据版本四维隔离

| 存储引擎 | Collection / Index 策略 | 强制索引字段 | 查询隔离约束 |
|---|---|---|---|
| **Qdrant** | 单一共享 Collection：`etl_column_semantics_{model}_{dim}` | 对 `tenant_id`、`project_id`、`datasource_id`、`profile_id`、`table_name` 建 **Keyword Payload Index** | 每次 `query_points` / `query_batch_points` 强制附带 `Filter(must=[tenant_id, project_id, datasource_id, profile_id])` |
| **Elasticsearch** | 单一共享 Index：`etl_value_catalog_v1` | `tenant_id`、`project_id`、`datasource_id`、`profile_id`、`table_name`、`column_name` 全部设为 `{"type": "keyword", "index": True}`；`value` 设为 `text(ik_max_word)` + `keyword` 子字段 | 每次检索必须走 `bool.filter` 精确过滤四维隔离键，禁止裸 `match` 扫描全库 |

### 4.4 零删库增量更新与生命周期 GC

1. **彻底移除全量删库**：禁止调用 `delete_collection()` / `indices.delete()`。
2. **确定性 Point/Doc ID**：
   - Qdrant 点位 ID：`uuid5(NAMESPACE_DNS, f"{tenant_id}:{project_id}:{datasource_id}:{profile_id}:{table}:{col}:{facet}:{idx}")`；
   - ES 文档 ID：`sha256(f"{tenant_id}:{project_id}:{datasource_id}:{profile_id}:{table}:{col}:{value}")[:32]`。
   - 重复执行索引天然幂等 `upsert`，不产生重复脏点位。
3. **版本并存与 Hash 增量**：
   - 新探查生成 `profile_v2` 时，比对上一版 `profile_v1` 的 `content_hash`：未变化的字段可直接复用旧向量写入 `profile_v2`（省 Embedding 成本），变化字段重新 Embedding。
   - `profile_v1` 在索引中继续保留，保障绑定 `profile_v1` 的在途版本冻结与回放不受影响。
4. **异步 GC**：由现有 Celery Beat 任务 `maintenance.sweep` 定期扫描已过期且不再被任何活跃 `PipelineVersion` 引用的旧 `profile_id`，通过 **Filter 条件删除**（Qdrant `delete(points_selector=Filter(...))` / ES `delete_by_query`）定向回收。

### 4.5 敏感样例零泄露防线（PII Hard Boundary）

1. **L3 / L4 物理禁入**：`sensitivity_level in ("L3", "L4")` 的字段**绝对禁止**写入 ES 值索引，也禁止在 Qdrant payload 中保存任何样本值（只索引字段名、描述、别名与分级标签）。
2. **L1 / L2 安全枚举准入**：仅当字段同时满足：
   - `sensitivity_level in ("L1", "L2")`；
   - 低基数约束（去重值 `<= 200`，单值长度 `<= 64`，或 Overlay 显式标记 `sync_enum=True`）；
   - 入库前再次通过 [`sensitivity.py`](../api/app/services/sensitivity.py) `assess_column()` 值域正则复核（防止命名无规律的列混入手机号/身份证）；
   才允许写入 ES `etl_value_catalog_v1`。

### 4.6 外部依赖不可用时的平滑降级

- 抽象 `SemanticKnowledgeProvider` 协议，配套全局开关 `SEMANTIC_KNOWLEDGE_ENABLED`（默认开发/单测关闭，生产按需开启）。
- 为 Embedding（2.5s）、Qdrant（1.5s）、ES（1.5s）设置严格超时与轻量熔断器（连续失败 3 次进入 60s 冷却直接短路）。
- 任一组件超时、连接失败或未配置时：`MappingCandidateRetriever` 返回空候选集并向 `GenerationState.warnings` 写入一条非致命提示，**`generate_plan` 无缝退化为现有 v2.0 纯 `EndpointContext` 流程**，绝不阻塞 ETL 生成与执行。

---

## 5. 如何真正增强字段映射决策（而非简单接入 Qdrant/ES）

为了避免“把一堆 RAG 文本碎片直接塞进 Prompt 制造噪音”的反模式，v3.0 将检索层设计为**「面向源→目标列对齐的四信号候选证据引擎」**：

1. **确定性预匹配先滤掉简单列**：对源表和目标表先做确定性归一化比对（同名且 `check_mapping_type_compatibility()` 通过且敏感级别一致），这类列直接作为强先验锁定，不浪费向量检索配额。
2. **仅对异构/未匹配列发起批量四信号检索**：
   - **信号 1（词法归一化）**：下划线/驼峰/缩写词干相似度（如 `cust_nm` ↔ `customer_name`）；
   - **信号 2（Qdrant 多 Facet 语义向量）**：用源字段的 `name + description + aliases` 批量查询目标表在 Qdrant 中的向量，精准命中跨命名体系同义列（如 `usr_tel` ↔ `contact_mobile`）；
   - **信号 3（ES 安全值域重合度，仅 L1/L2）**：用源列的安全枚举值去查目标表 ES 值索引，计算值域交集占比——**专治 `col_03`、`f_area_cd` 等列名完全无语义的遗留暗码列**（如源值 `["华东","华南"]` 直接命中目标 `dim_region.region_name`）；
   - **信号 4（ETL-Agent 确定性类型与敏感度校验）**：对每个召回候选调用 [`field_mapping.py`](../api/app/services/field_mapping.py) 预判是否兼容、是否需要白名单转换（如 `cast_date`、`cast_decimal(10,2)`），并标注 L3/L4 敏感度是否对齐。
3. **证据化呈现 + 置信度分层**：
   - 给 `generate_plan` 的不是原始向量列表，而是每个异构源字段的 **Top-3 目标候选 + 命中证据 + 推荐转换 + 冲突警示**；
   - 模型从“盲猜映射”升级为“**基于多源证据的结构化裁决者**”；若无高置信候选，明确放入 `unmapped_source_fields` 或触发澄清，绝不硬凑幻觉映射。
4. **审批反馈数据飞轮**：
   - 当一个 `PipelineVersion` 通过 M5 门禁冻结与 M6 双维人工审批后，其中经人类工程师确认的异构字段映射（`source_field != target_field`）自动沉淀为项目级高可信别名对，增量回流到语义 Overlay 与 Qdrant，越用越准。

---

## 6. 代码复用、重构与模块改造清单

### 6.1 复用 vs 重构对照

| 来源 | 处置 | 说明 |
|---|---|---|
| `data-agent/app/services/meta_knowledge_service.py`（多 Facet 展开逻辑） | **复用思路，重写** | 改用 `UnifiedColumnDoc` + UUIDv5 + 脱敏门禁，去除直连 MySQL |
| `data-agent/app/conf/meta_config.py` & `meta_config.yaml` | **复用格式作为 Overlay** | 转为 Pydantic Schema，支持项目级可选导入 |
| `data-agent/app/repositories/qdrant/*` & `es/*` | **彻底重构** | 去掉删库重建，增加四维隔离 Filter、Payload Index、ES `keyword` 索引与超时降级 |
| `data-agent/app/agent/nodes/recall_*.py` | **不复用** | 避免每路召回额外调 LLM 扩写关键词；ETL 已有明确源列，直接批量检索 |
| `ETL-Agent` 现有 M4–M11 全链路 | **100% 保留** | Plan 契约、门禁、渲染、审批、ToolBroker、Outbox、Celery、SeaTunnel、审计账本零破坏 |

### 6.2 ETL-Agent 新增与修改文件清单

- **新增包 `api/app/services/semantic/`**：
  - `models.py`：`MetadataScope`、`UnifiedColumnDoc`、`MappingCandidate`、`MappingCandidateMatrix`
  - `overlay.py`：YAML/JSON 业务词典解析与物理 `MetadataProfile` 合并器
  - `embedding.py`：`EmbeddingClient` 协议 + OpenAI/HF 兼容实现 + 离线 `FakeEmbeddingClient`
  - `stores.py`：`SemanticStore` 协议 + `InMemorySemanticStore`（离线单测）+ `QdrantColumnStore` + `ESValueStore`（带熔断与降级）
  - `indexer.py`：`index_profile_semantics()`（UUIDv5 增量写入 + PII 硬门禁 + 过期 `profile_id` 清理）
  - `retriever.py`：`MappingCandidateRetriever`（确定性预匹配 + 四信号融合打分 + 证据生成）
- **最小侵入改动**：
  - [`api/app/core/config.py`](../api/app/core/config.py)：新增 `SEMANTIC_KNOWLEDGE_ENABLED`、Qdrant/ES/Embedding 连接与超时配置。
  - [`api/app/services/datasource.py`](../api/app/services/datasource.py)：`SqlInspector.list_columns()` 补充采集 DB 列 `comment`。
  - [`api/app/services/orchestrator.py`](../api/app/services/orchestrator.py) & [`api/app/services/prompts.py`](../api/app/services/prompts.py)：在 `generate_plan` 前调用 `MappingCandidateRetriever` 并将候选矩阵注入 `build_plan_messages()`；在 Tier 1 `agent_tools` 中补充只读工具 `search_semantic_columns`。
  - [`api/app/worker/tasks.py`](../api/app/worker/tasks.py) & [`api/app/services/maintenance.py`](../api/app/services/maintenance.py)：新增异步索引任务 `semantic.index_profile` 与过期版本索引 GC。
  - *(注：如需将项目级 Overlay 持久化到数据库新表 `semantic_overlays`，进入实施前需先完成 DBA 表结构与索引评审，再编写 Alembic 迁移。)*

---

## 7. 分阶段实施路线（P0 → P3）与验收标准

### Phase 1（P0）：统一元数据模型 + 内存版检索骨架 + `generate_plan` 增强与降级
- **交付**：`semantic/models.py`、`overlay.py`、`embedding.py`（含 `FakeEmbeddingClient`）、`InMemorySemanticStore`、`retriever.py`；`datasource.py` 补充列 `comment`；`orchestrator.py` 在 `generate_plan` 前接入候选矩阵注入。
- **验收**：全量离线单测通过（零外部依赖）；覆盖异构别名匹配、L1/L2 枚举值域匹配、L3/L4 PII 禁入拦截、不可用时无感降级。

### Phase 2（P1）：Qdrant & Elasticsearch 生产级增量仓储 + Celery 异步构建
- **交付**：`QdrantColumnStore`（Payload Keyword Index + UUIDv5 增量 + `query_batch_points`）、`ESValueStore`（`keyword` 过滤 + `ik_max_word` + `delete_by_query`）、`semantic.index_profile` Celery 任务、熔断器与 `maintenance.sweep` 过期 `profile_id` GC。
- **验收**：多租户/多版本隔离测试、重复构建幂等且不删旧版本测试、Qdrant/ES 断开超时降级测试全通过。

### Phase 3（P2）：审批反馈飞轮 + 语义词典导入接口 + Tier 1 工具扩展
- **交付**：项目级语义 Overlay 导入接口（兼容 Data-Agent YAML）；版本冻结/审批通过后自动提取高可信异构映射回流沉淀；在现有 Tier 1 `agent_tools` 注册 `search_semantic_columns`。
- **验收**：验证“首次人工确认异构映射 → 沉淀别名 → 第二次类似迁移自动高置信命中”闭环。

### Phase 4（P3）：Benchmark v3 异构映射量化评测与前端证据展示
- **交付**：新建 `api/benchmarks/v3/`（聚焦异构命名、缩写、暗码列值域匹配、降级回退、PII 零泄露用例），新增指标 `heterogeneous_mapping_f1`、`hallucination_rate`、`degraded_fallback_pass_rate`、`retrieval_p95_ms`；前端 Studio 方案审查页展示每条字段映射的命中证据标签。
- **验收**：量化证明开启语义检索后，异构字段映射 F1 显著高于关闭基线，且不破坏现有 v1/v2 Benchmark。

---

## 8. 关键技术风险与防护

| 风险项 | 潜在失败场景 | v3.0 防护措施 |
|---|---|---|
| **Embedding 模型切换导致向量维度冲突** | 更换模型后写入同一 Qdrant Collection 报错或相似度失真 | Collection 名称绑定 `{model}_{dim}`；换模型走新建 Collection + 异步重算 + 切流，绝不原地覆盖 |
| **宽表逐列串行检索导致延迟爆炸** | 源表 80 列逐列调 Embedding + Qdrant 导致生成超时 | 先用确定性规则跳过同名兼容列；剩余列合并为**单次批量 Embedding + `query_batch_points()` 批量查询** |
| **语义近义词误导错误映射** | `create_time` 与 `update_time` 向量高度相似被误配 | 候选矩阵强制附带置信度、类型/敏感度冲突标记；提示词明确“低置信宁可留空或澄清，严禁硬凑” |
| **L1/L2 列中混入未识别 PII** | 列名无规律（如 `ext_col_1`）但实际存了手机号被误入 ES | 入 ES 前对采样值再执行一次 `sensitivity.assess_column()` 值域正则复核，命中即拦截 |
| **语义服务故障拖垮核心 ETL** | Qdrant / ES 宕机导致用户无法生成或执行作业 | 全链路旁路设计 + 1.5s~2.5s 短超时 + 熔断降级，故障时 100% 退化回 v2.0 稳定链路 |

---

## 9. 面试叙事跃迁（v1.0 → v2.0 → v3.0）

- **v1.0 讲工程与安全**：如何用确定性门禁、双维审批、Ed25519 单次能力令牌、Outbox + 租约 Fencing + 影子表原子换表构建生产级 ETL 控制面。
- **v2.0 讲 Agent 闭环**：如何用 Tier 1 只读 ReAct、门禁反思自修、故障恢复 Agent 把线性工作流升级为有观测、有纠偏、有安全红线的闭环 Agent。
- **v3.0 讲领域知识增强**：如何把 Data-Agent 的 Qdrant/ES 检索改造成**多租户、版本化、PII 零泄露的四信号候选证据引擎**，用值域重合 + 语义向量 + 确定性类型校验解决异构暗码列映射难题，并通过人工审批反馈形成越用越准的数据飞轮。
