import { shallowRef } from 'vue'
import type { AnalysisEvidenceContext, AnalysisQuery } from '../types'

const activeContext = shallowRef<AnalysisEvidenceContext | null>(null)

export function buildAnalysisHandoff(query: AnalysisQuery): AnalysisEvidenceContext {
  return {
    session_id: query.session_id,
    query_id: query.id,
    datasource_id: query.datasource_id,
    question: query.question,
    generated_sql: query.generated_sql,
    insight_summary: query.insight_summary,
    row_count: query.row_count,
    stats: query.stats,
    masked_columns: [...(query.masked_columns ?? [])],
  }
}

export function buildSuggestedRequirement(ctx: AnalysisEvidenceContext): string {
  const parts = [`基于前置只读分析口径「${ctx.question}」生成受管 ETL 迁移方案。`]
  if (ctx.insight_summary) parts.push(`分析结论：${ctx.insight_summary}`)
  if (ctx.masked_columns.length) {
    parts.push(`注意：分析命中敏感列（${ctx.masked_columns.join('、')}），请在映射与审批中核对脱敏与权限。`)
  }
  return parts.join('\n')
}

export function useAnalysisHandoff() {
  return {
    context: activeContext,
    setFromQuery(query: AnalysisQuery) {
      activeContext.value = buildAnalysisHandoff(query)
      return activeContext.value
    },
    clear() {
      activeContext.value = null
    },
  }
}
