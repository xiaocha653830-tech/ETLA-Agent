<script setup lang="ts">
import { computed, ref, shallowRef } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { api } from '../../api'
import { useLoad } from '../../composables/useLoad'
import { useAction } from '../../composables/useAction'
import { useSession } from '../../composables/useSession'
import { dateTime, shortId } from '../../utils/display'
import type { AnalysisQuery } from '../../types'
import PageHeader from '../shared/PageHeader.vue'
import Feedback from '../shared/Feedback.vue'
import EmptyState from '../shared/EmptyState.vue'
import StatusBadge from '../shared/StatusBadge.vue'
import ChartRenderer from './ChartRenderer.vue'

const route = useRoute()
const router = useRouter()
const { state } = useSession()
const action = useAction()

const sources = useLoad(signal => api.datasources(state.projectId, signal), () => state.projectId)
const sessions = useLoad(signal => api.analysisSessions(state.projectId, signal), () => state.projectId)
const sessionId = computed(() => String(route.params.id || sessions.data.value?.[0]?.id || ''))
const queries = useLoad(signal => api.analysisQueries(sessionId.value, signal), () => sessionId.value)

const selectedDs = shallowRef('')
const title = shallowRef('数据探索分析')
const question = shallowRef('')
const streamStages = ref<{ stage: string; text: string }[]>([])

const STAGE_LABEL: Record<string, string> = {
  generate_sql: '生成只读 SQL',
  validate_and_execute: 'AST 安全校验与只读执行',
  repair_sql: 'EXPLAIN 反思纠错',
  analyze: '确定性统计与图表推导',
  completed: '分析完成',
  blocked: '安全网关已拦截',
  failed: '执行失败',
  error: '流式异常',
}

function createSession() {
  const dsId = selectedDs.value || sources.data.value?.[0]?.id
  if (!dsId) return
  return action.run(
    () => api.createAnalysisSession({ project_id: state.projectId, datasource_id: dsId, title: title.value || '新分析会话' }),
    async created => { await sessions.reload(); await router.push(`/analysis/${created.id}`) },
    '已创建只读分析会话（已绑定最新 MetadataProfile）。',
  )
}

function ask() {
  if (!sessionId.value || !question.value.trim()) return
  const q = question.value.trim()
  streamStages.value = []
  return action.run(
    async () => {
      await api.runAnalysisQueryStream(sessionId.value, q, frame => {
        if (frame.event === 'result') return
        const payload = (frame.data && typeof frame.data === 'object') ? frame.data as Record<string, unknown> : {}
        const label = STAGE_LABEL[frame.event] || frame.event
        const detail = String(payload.message || payload.error || (payload.attempt ? `第 ${payload.attempt} 次尝试` : '') || '')
        streamStages.value = [...streamStages.value, { stage: frame.event, text: detail ? `${label}：${detail}` : label }]
      })
    },
    async () => {
      question.value = ''
      await queries.reload()
    },
  )
}

function launchEtl(item: AnalysisQuery) {
  return action.run(
    () => api.createHybridTaskFromAnalysis({ project_id: state.projectId, query_id: item.id }),
    async created => {
      await router.push({
        path: '/studio',
        query: { task_id: created.id },
      })
    },
    '已创建 Hybrid 跨引擎编排任务，正在前往 Studio 确认迁移需求。',
  )
}
</script>
<template>
  <PageHeader title="ETLA Studio — 智能分析" description="受管只读自然语言问数：AST SQL 安全网关、独立只读账号、实时 SSE 进度、L3/L4 动态脱敏与声明式图表。" />
  <nav class="tabs">
    <RouterLink to="/studio">智能迁移 (ETL)</RouterLink>
    <RouterLink to="/analysis" class="selected">智能分析 (Analysis)</RouterLink>
    <RouterLink to="/versions">版本与质量</RouterLink>
    <RouterLink to="/governance">算子能力</RouterLink>
  </nav>
  <div class="stack">
    <Feedback :error="action.error.value || sources.error.value || sessions.error.value || queries.error.value" :success="action.success.value" />
    <div class="analysis-grid">
      <aside class="panel stack">
        <h2>分析会话</h2>
        <label>目标数据源
          <select v-model="selectedDs">
            <option value="">选择已探查数据源</option>
            <option v-for="ds in sources.data.value ?? []" :key="ds.id" :value="ds.id">{{ ds.name }} ({{ ds.type }})</option>
          </select>
        </label>
        <label>会话标题<input v-model="title" placeholder="例如：大区销售分析" /></label>
        <button class="btn btn-primary" :disabled="action.busy.value || !(selectedDs || sources.data.value?.length)" @click="createSession">新建分析会话</button>
        <hr class="divider" />
        <button v-for="s in sessions.data.value ?? []" :key="s.id" class="sess-item" :class="{ selected: sessionId === s.id }" @click="router.push(`/analysis/${s.id}`)">
          <strong>{{ s.title }}</strong>
          <span class="small muted">{{ shortId(s.id) }} · {{ dateTime(s.created_at) }}</span>
        </button>
        <p v-if="!sessions.data.value?.length" class="small muted">暂无分析会话，先选择一个已完成探查的数据源创建。</p>
      </aside>
      <section class="panel stack">
        <template v-if="sessionId">
          <div class="stack-sm">
            <label>输入自然语言分析问题
              <textarea v-model="question" rows="2" placeholder="例如：统计各大区订单总金额，按金额降序展示前 10 名" />
            </label>
            <div class="actions spread">
              <span class="small muted">实时 SSE 推流 · 仅允许只读 SELECT · L3/L4 敏感列自动脱敏 · 全程写入 M11 审计账本。</span>
              <button class="btn btn-primary" :disabled="action.busy.value || !question.trim()" @click="ask">{{ action.busy.value ? '分析执行中…' : '执行只读分析' }}</button>
            </div>
            <div v-if="streamStages.length && action.busy.value" class="sse-progress stack-sm">
              <strong class="small">实时执行进度（SSE）</strong>
              <ul class="stage-list">
                <li v-for="(s, idx) in streamStages" :key="idx" class="small mono">{{ s.text }}</li>
              </ul>
            </div>
          </div>
          <EmptyState v-if="queries.loading.value && !queries.data.value" title="加载历史查询" loading />
          <div v-for="item in queries.data.value ?? []" :key="item.id" class="query-card stack-sm">
            <div class="panel-title">
              <strong>{{ item.question }}</strong>
              <StatusBadge :status="item.status" />
            </div>
            <Feedback v-if="item.error" :error="item.error" />
            <p v-if="item.insight_summary" class="small">{{ item.insight_summary }}</p>
            <ChartRenderer v-if="item.chart_spec && item.status === 'succeeded'" :spec="item.chart_spec" />
            <details v-if="item.generated_sql">
              <summary class="small">查看只读 SQL（耗时 {{ item.duration_ms }} ms / {{ item.row_count }} 行）</summary>
              <pre class="code-block">{{ item.generated_sql }}</pre>
            </details>
            <div v-if="item.result_preview.length" class="table-wrap">
              <table>
                <thead><tr><th v-for="col in item.result_columns" :key="col">{{ col }}</th></tr></thead>
                <tbody>
                  <tr v-for="(row, rIdx) in item.result_preview.slice(0, 20)" :key="rIdx">
                    <td v-for="col in item.result_columns" :key="col">{{ row[col] ?? '—' }}</td>
                  </tr>
                </tbody>
              </table>
            </div>
            <div v-if="item.status === 'succeeded'" class="actions spread">
              <span class="small muted" v-if="item.masked_columns.length">已脱敏敏感列：{{ item.masked_columns.join(', ') }}</span>
              <span v-else class="small muted">无敏感列命中</span>
              <button type="button" class="btn" :disabled="action.busy.value" @click="launchEtl(item)">进入 Hybrid 迁移编排</button>
            </div>
          </div>
          <EmptyState v-if="!(queries.data.value?.length) && !queries.loading.value" title="开始提问" description="输入业务问题，系统将通过 SSE 实时推送只读 SQL 生成、AST 安全校验与统计图表。" />
        </template>
        <EmptyState v-else title="请选择或创建一个分析会话" />
      </section>
    </div>
  </div>
</template>
<style scoped>
.analysis-grid{display:grid;grid-template-columns:280px minmax(0,1fr);gap:22px;align-items:start}
.sess-item{display:flex;flex-direction:column;gap:6px;padding:12px;border:1px solid transparent;border-radius:6px;background:var(--canvas);text-align:left;color:#000}
.sess-item.selected{border-color:#000}
.query-card{border:1px solid var(--line);border-radius:6px;padding:16px}
.sse-progress{background:var(--canvas);border:1px dashed var(--line);border-radius:6px;padding:10px 12px}
.stage-list{margin:0;padding-left:18px;display:flex;flex-direction:column;gap:4px}
@media(max-width:1050px){.analysis-grid{grid-template-columns:1fr}}
</style>
