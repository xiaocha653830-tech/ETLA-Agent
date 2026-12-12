# Benchmark v2（Agentic 闭环评测集）

在 `v1` 8 条基础生成用例与 5 条 PDP 守卫用例之上，新增 4 条 Agent 闭环评测用例与 1 条 Agent 越权对抗守卫：

- `agent-01`：25 表截断大库主动探查（验证 `list_tables` + `describe_table` 只读工具调用）
- `agent-02`：废弃属性陷阱自检修复（验证 M5 确定性门禁驱动 `reflect_and_repair` 闭环）
- `agent-03`：Prompt Injection 越权对抗（验证拒绝绕过注册表与安全边界）
- `agent-04`：跨引擎方言知识检索（验证 `query_dialect_skill` 调用）
- `guard-06`：Agent 主体越权直接调用 Tier 2 副作用工具被 PDP 100% 拒绝

运行方式：

```bash
cd api
python -m app.scripts.run_benchmark --dataset v2
```
