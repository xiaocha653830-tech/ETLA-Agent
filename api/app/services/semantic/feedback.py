"""审批反馈飞轮：从已冻结/审批通过的 EtlPlan 提取高可信异构字段别名（ETLA P3）。"""

from typing import Any

from app.services.semantic.models import ColumnOverlay, SemanticOverlay, TableOverlay


def extract_approved_aliases(plan: dict[str, Any]) -> SemanticOverlay:
    """提取 ``source_field != target_field`` 的已审批映射，生成增量语义 Overlay。

    同名映射不产生多余别名；仅异构映射（如 ``cust_tel_no -> user_phone``）沉淀为
    目标列的新别名，供后续同项目迁移的语义召回自动命中。
    """
    target_table = str(plan.get("target_table") or "").strip()
    if not target_table:
        return SemanticOverlay()

    aliases_by_target: dict[str, list[str]] = {}
    for item in plan.get("field_mappings") or []:
        if not isinstance(item, dict):
            continue
        src = str(item.get("source_field") or "").strip()
        tgt = str(item.get("target_field") or "").strip()
        if not src or not tgt or src.lower() == tgt.lower():
            continue
        bucket = aliases_by_target.setdefault(tgt, [])
        if src not in bucket:
            bucket.append(src)

    if not aliases_by_target:
        return SemanticOverlay()

    columns = [
        ColumnOverlay(name=tgt, alias=aliases, sync=False)
        for tgt, aliases in sorted(aliases_by_target.items())
    ]
    return SemanticOverlay(tables=[TableOverlay(name=target_table, columns=columns)])
