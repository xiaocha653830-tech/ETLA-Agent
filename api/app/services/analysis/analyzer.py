"""确定性结果统计与声明式可视化 ChartSpec 推导（ETLA P2）。

统计指标一律由 Python 确定性计算，绝不让大模型心算编数。
"""

from typing import Any


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _is_time_column(name: str) -> bool:
    lower = name.lower()
    return any(
        kw in lower for kw in ("date", "time", "day", "month", "year", "quarter", "dt", "ym")
    )


def compute_deterministic_stats(
    columns: list[str], rows: list[dict[str, Any]]
) -> dict[str, Any]:
    """计算行数、数值列极值/求和/均值与维度列基数。"""
    numeric_stats: dict[str, dict[str, float]] = {}
    categorical_stats: dict[str, dict[str, Any]] = {}

    for col in columns:
        vals = [row.get(col) for row in rows if row.get(col) is not None]
        if not vals:
            continue
        if all(_is_number(v) for v in vals):
            nums = [float(v) for v in vals]
            numeric_stats[col] = {
                "count": len(nums),
                "sum": round(sum(nums), 4),
                "avg": round(sum(nums) / len(nums), 4),
                "min": round(min(nums), 4),
                "max": round(max(nums), 4),
            }
        else:
            distinct = len({str(v) for v in vals})
            categorical_stats[col] = {"count": len(vals), "distinct": distinct}

    return {
        "row_count": len(rows),
        "column_count": len(columns),
        "numeric": numeric_stats,
        "categorical": categorical_stats,
    }


def build_chart_spec(
    columns: list[str],
    rows: list[dict[str, Any]],
    *,
    title: str = "查询结果",
    chart_hint: str | None = None,
) -> dict[str, Any]:
    """根据列类型与结果形态确定性生成前端可直接渲染的声明式 ChartSpec。"""
    if not rows or not columns:
        return {"chart_type": "table", "title": title, "series": []}

    numeric_cols = [
        c
        for c in columns
        if any(row.get(c) is not None for row in rows)
        and all(_is_number(row.get(c)) for row in rows if row.get(c) is not None)
    ]
    dim_cols = [c for c in columns if c not in numeric_cols]

    # 1) 单行单数值 -> KPI 指标卡
    if len(rows) == 1 and len(numeric_cols) == 1 and len(columns) <= 2:
        metric = numeric_cols[0]
        return {
            "chart_type": "kpi",
            "title": title,
            "metric": metric,
            "value": rows[0].get(metric),
            "label": str(rows[0].get(dim_cols[0])) if dim_cols else metric,
        }

    # 2) 至少 1 个维度列 + 1 个数值列 -> 折线 / 饼图 / 柱状图
    if dim_cols and numeric_cols and len(rows) <= 50:
        x_col = dim_cols[0]
        y_cols = numeric_cols[:3]
        hint = (chart_hint or "").strip().lower()
        if hint in ("line", "bar", "pie"):
            chart_type = hint
        elif _is_time_column(x_col):
            chart_type = "line"
        elif len(y_cols) == 1 and len(rows) <= 6 and all(
            float(row.get(y_cols[0]) or 0) >= 0 for row in rows
        ):
            chart_type = "pie"
        else:
            chart_type = "bar"

        categories = [str(row.get(x_col, "")) for row in rows]
        series = [
            {
                "name": y_col,
                "data": [
                    float(row[y_col]) if _is_number(row.get(y_col)) else 0.0 for row in rows
                ],
            }
            for y_col in y_cols
        ]
        return {
            "chart_type": chart_type,
            "title": title,
            "x_field": x_col,
            "y_fields": y_cols,
            "categories": categories,
            "series": series,
        }

    return {"chart_type": "table", "title": title, "series": []}


def build_insight_summary(
    question: str,
    stats: dict[str, Any],
    chart_spec: dict[str, Any],
    masked_columns: list[str],
) -> str:
    """基于确定性统计生成简明结论摘要（无额外 LLM 延迟，绝不编造数字）。"""
    row_count = int(stats.get("row_count") or 0)
    if row_count == 0:
        return f"针对问题「{question}」未查询到匹配记录，请核对筛选条件或时间范围。"

    parts = [f"共返回 {row_count} 行数据。"]
    numeric = stats.get("numeric") or {}
    for col, info in list(numeric.items())[:2]:
        parts.append(
            f"指标 {col} 合计 {info['sum']}，均值 {info['avg']}，"
            f"范围 [{info['min']}, {info['max']}]。"
        )
    chart_type = chart_spec.get("chart_type")
    if chart_type and chart_type != "table":
        parts.append(f"已自动推荐 {chart_type} 视图展示。")
    if masked_columns:
        parts.append(f"安全提示：敏感列 {', '.join(masked_columns)} 已自动脱敏。")
    return "".join(parts)
