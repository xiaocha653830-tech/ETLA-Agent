import { afterEach, describe, expect, it, vi } from 'vitest'
import { parseSseBuffer, streamSse } from '../../src/api/client'
import {
  buildAnalysisHandoff,
  buildSuggestedRequirement,
  useAnalysisHandoff,
} from '../../src/composables/useAnalysisHandoff'
import type { AnalysisQuery } from '../../src/types'

afterEach(() => {
  vi.restoreAllMocks()
  useAnalysisHandoff().clear()
})

describe('SSE real-time stream parser & consumer', () => {
  it('parses split SSE chunks cleanly with \\n\\n framing', () => {
    const chunk1 = 'event: generate_sql\ndata: {"message":"生成中"}\n\nevent: analyze\ndata: {"row_co'
    const first = parseSseBuffer(chunk1)
    expect(first.frames).toEqual([{ event: 'generate_sql', data: { message: '生成中' } }])
    expect(first.rest).toContain('event: analyze')

    const second = parseSseBuffer(first.rest + 'unt":2}\n\n')
    expect(second.frames).toEqual([{ event: 'analyze', data: { row_count: 2 } }])
    expect(second.rest).toBe('')
  })

  it('consumes fetch ReadableStream frames incrementally', async () => {
    const encoder = new TextEncoder()
    const stream = new ReadableStream({
      start(controller) {
        controller.enqueue(encoder.encode('event: generate_sql\ndata: {"step":1}\n\n'))
        controller.enqueue(encoder.encode('event: result\ndata: {"id":"q-1","status":"succeeded"}\n\n'))
        controller.close()
      },
    })

    vi.stubGlobal(
      'fetch',
      vi.fn().mockResolvedValue(
        new Response(stream, { status: 200, headers: { 'Content-Type': 'text/event-stream' } }),
      ),
    )

    const received: { event: string; data: unknown }[] = []
    await streamSse('/analysis/sessions/s-1/query/stream', { question: '总额' }, frame => {
      received.push(frame)
    })
    expect(received).toEqual([
      { event: 'generate_sql', data: { step: 1 } },
      { event: 'result', data: { id: 'q-1', status: 'succeeded' } },
    ])
  })
})

describe('Analysis -> ETL handoff context', () => {
  it('preserves session_id, query_id, datasource_id, SQL and stats without loss', () => {
    const sample: AnalysisQuery = {
      id: 'q-100',
      session_id: 's-200',
      project_id: 'p-300',
      datasource_id: 'ds-400',
      profile_id: 'prof-500',
      question: '统计各大区订单总金额',
      status: 'succeeded',
      generated_sql: 'SELECT region, SUM(amount) AS total FROM orders GROUP BY region LIMIT 500',
      sql_sha256: 'abc',
      repair_attempts: 0,
      row_count: 2,
      duration_ms: 15,
      guard_report: { allowed: true },
      masked_columns: ['user_phone'],
      stats: { row_count: 2, numeric: { total: { sum: 750 } } },
      chart_spec: {
        chart_type: 'line',
        title: '趋势',
        categories: ['2026-01', '2026-02'],
        series: [{ name: 'total', data: [300, 450] }],
      },
      insight_summary: '共返回 2 行数据。',
      result_columns: ['region', 'total'],
      result_preview: [{ region: '华东', total: 300 }],
      error: null,
      created_at: '2026-12-14T10:00:00Z',
    }

    const ctx = buildAnalysisHandoff(sample)
    expect(ctx.session_id).toBe('s-200')
    expect(ctx.query_id).toBe('q-100')
    expect(ctx.datasource_id).toBe('ds-400')
    expect(ctx.generated_sql).toContain('SELECT region')
    expect(ctx.masked_columns).toEqual(['user_phone'])

    const store = useAnalysisHandoff()
    store.setFromQuery(sample)
    expect(store.context.value?.query_id).toBe('q-100')

    const reqText = buildSuggestedRequirement(ctx)
    expect(reqText).toContain('统计各大区订单总金额')
    expect(reqText).toContain('user_phone')
  })
})
