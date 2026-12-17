<script setup lang="ts">
import { computed, onScopeDispose, shallowRef, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { api } from '../../api'
import { useSession } from '../../composables/useSession'
import { useLoad } from '../../composables/useLoad'
import { useAction } from '../../composables/useAction'
import { shortId, statusLabel } from '../../utils/display'
import PageHeader from '../shared/PageHeader.vue'
import Feedback from '../shared/Feedback.vue'
import EmptyState from '../shared/EmptyState.vue'
import StatusBadge from '../shared/StatusBadge.vue'
import GenerationForm from './GenerationForm.vue'
import ClarificationForm from './ClarificationForm.vue'
import PlanPreview from './PlanPreview.vue'

const route = useRoute()
const router = useRouter()
const { state, role } = useSession()
const id = computed(() => String(route.params.id || ''))
const taskId = computed(() => String(route.query.task_id || ''))

const sources = useLoad(signal => api.datasources(state.projectId, signal), () => state.projectId)
const history = useLoad(signal => api.generations(state.projectId, signal), () => state.projectId)
const tasks = useLoad(signal => api.orchestratorTasks(state.projectId, signal), () => state.projectId)
const activeTask = useLoad(signal => api.orchestratorTask(taskId.value, signal), () => taskId.value)
const runs = useLoad(signal => api.runs(state.projectId, signal, 'succeeded'), () => state.projectId)
const result = useLoad(signal => api.generation(id.value, signal), () => id.value)
const action = useAction()

const selectedExecRunId = shallowRef('')

watch(
  () => activeTask.data.value,
  task => {
    if (task?.execution_run_id) selectedExecRunId.value = task.execution_run_id
    else if (!selectedExecRunId.value && runs.data.value?.length) {
      selectedExecRunId.value = runs.data.value[0].id
    }
  },
  { immediate: true },
)

const hybridTasks = computed(() => (tasks.data.value ?? []).filter(t => t.resolved_intent === 'hybrid'))
const taskEvidence = computed(() => {
  const ev = activeTask.data.value?.analysis_evidence
  if (!ev || typeof ev !== 'object') return null
  return ev as {
    session_id?: string
    query_id?: string
    question?: string
    insight_summary?: string
    generated_sql?: string
    row_count?: number
    masked_columns?: string[]
  }
})
const suggestedRequirement = computed(() => {
  const task = activeTask.data.value
  if (!task) return ''
  if (task.confirmed_requirement) return task.confirmed_requirement
  const q = taskEvidence.value?.question || task.user_prompt
  const summary = taskEvidence.value?.insight_summary
  return summary ? `基于只读分析口径「${q}」生成受管迁移方案。\n分析结论：${summary}` : q
})

const isHybridConfirmStep = computed(() => {
  const t = activeTask.data.value
  return Boolean(
    t &&
      t.resolved_intent === 'hybrid' &&
      (t.status === 'awaiting_confirmation' ||
        (t.status === 'rejected' && !t.preparation_id) ||
        (t.status === 'failed' && !t.pipeline_run_id)),
  )
})

const isHybridLocked = computed(() => {
  const t = activeTask.data.value
  return Boolean(
    t &&
      t.resolved_intent === 'hybrid' &&
      ['planning_migration', 'awaiting_approval', 'executing_migration', 'reconciling_target', 'succeeded'].includes(
        t.status,
      ),
  )
})

const hybridStepIndex = computed(() => {
  const s = activeTask.data.value?.status
  if (!s) return 0
  if (s === 'succeeded') return 4
  if (s === 'reconciling_target') return 3
  if (s === 'executing_migration' || s === 'awaiting_execution') return 3
  if (s === 'awaiting_approval' || s === 'planning_migration') return 2
  return 1
})

function openHybridTask(task: { id: string; pipeline_run_id: string | null }) {
  void router.push({
    path: task.pipeline_run_id ? `/studio/${task.pipeline_run_id}` : '/studio',
    query: { task_id: task.id },
  })
}

const TASK_STATUS_LABEL: Record<string, string> = {
  created: '已创建',
  analyzing_source: '源端分析中',
  awaiting_confirmation: '待用户确认迁移需求',
  planning_migration: '迁移方案生成与门禁冻结中',
  awaiting_approval: '已冻结并创建准备单，等待双维人工审批',
  awaiting_execution: '待执行与对账',
  executing_migration: '双维审批通过，已自动 Commit 并执行迁移中',
  reconciling_target: '执行成功，全表聚合对账中',
  succeeded: 'Hybrid 全流程已完成',
  rejected: '门禁或人工审批已拒绝',
  failed: '失败',
}

let poll: ReturnType<typeof setTimeout> | undefined
watch(() => result.data.value, value => {
  clearTimeout(poll)
  if (value?.status === 'running') poll = setTimeout(() => void result.reload(), 5000)
})
let taskPoll: ReturnType<typeof setTimeout> | undefined
watch(
  () => activeTask.data.value,
  task => {
    clearTimeout(taskPoll)
    if (
      task &&
      ['planning_migration', 'awaiting_approval', 'executing_migration', 'reconciling_target'].includes(
        task.status,
      )
    ) {
      taskPoll = setTimeout(() => void activeTask.reload(), 4000)
    }
  },
  { immediate: true },
)
onScopeDispose(() => {
  clearTimeout(poll)
  clearTimeout(taskPoll)
})

function generate(body: { requirement: string; source_datasource_id: string; target_datasource_id: string }) {
  const task = activeTask.data.value
  if (isHybridConfirmStep.value && task) {
    return action.run(
      () => api.confirmHybridMigration(task.id, {
        requirement: body.requirement,
        target_datasource_id: body.target_datasource_id,
      }),
      async updated => {
        await Promise.all([activeTask.reload(), tasks.reload(), history.reload()])
        if (updated.pipeline_run_id) {
          await router.push({ path: `/studio/${updated.pipeline_run_id}`, query: { task_id: updated.id } })
        }
      },
      '已确认迁移需求：系统已自动完成方案生成、门禁冻结与准备单创建，请前往审批工作台完成双维人工审批。',
    )
  }
  return action.run(
    () => api.generate({ ...body, project_id: state.projectId }),
    async item => { await router.push(`/studio/${item.run_id}`) },
  )
}

function reconcile() {
  const task = activeTask.data.value
  if (!task) return
  const runId = task.execution_run_id || selectedExecRunId.value
  if (!runId) return
  return action.run(
    () => api.reconcileHybridTask(task.id, { execution_run_id: runId }),
    async () => { await Promise.all([activeTask.reload(), tasks.reload()]) },
    '全表聚合对账流程已完成，请查看下方对账指标与一致性结论。',
  )
}

function retryTask() {
  const task = activeTask.data.value
  if (!task) return
  return action.run(
    () => api.retryOrchestratorTask(task.id),
    async () => { await Promise.all([activeTask.reload(), tasks.reload()]) },
    '已触发 Hybrid 任务失败恢复。',
  )
}

async function resume(answers: Record<string, string>) {
  try {
    await action.run(() => api.resume(id.value, answers), async () => {
      await Promise.all([result.reload(), history.reload(), activeTask.reload(), tasks.reload()])
    })
  } finally {
    // 即使 resume 超时或失败，也要立即刷新 result 与 activeTask，避免界面停留在过期的补充问题表单
    await Promise.all([result.reload(), history.reload(), activeTask.reload(), tasks.reload()])
  }
}

function selectRun(event: Event) {
  const value = (event.target as HTMLSelectElement).value
  void router.push({
    path: value ? `/studio/${value}` : '/studio',
    query: taskId.value ? { task_id: taskId.value } : {},
  })
}

function selectTask(event: Event) {
  const value = (event.target as HTMLSelectElement).value
  if (!value) {
    void router.push(id.value ? `/studio/${id.value}` : '/studio')
    return
  }
  const picked = hybridTasks.value.find(t => t.id === value)
  void router.push({
    path: picked?.pipeline_run_id ? `/studio/${picked.pipeline_run_id}` : '/studio',
    query: { task_id: value },
  })
}
</script>
<template>
  <PageHeader :title="result.data.value?.status === 'interrupted' ? '还需要补充一些信息' : '迁移编排'" description="支持独立 ETL 迁移方案生成，以及承接智能分析的 Hybrid 跨引擎编排与全表对账。">
    <RouterLink v-if="id || taskId" to="/studio" class="btn">新建独立迁移</RouterLink>
  </PageHeader>
  <nav class="tabs">
    <RouterLink to="/studio" class="selected">迁移方案与编排</RouterLink>
    <RouterLink to="/versions">版本与质量</RouterLink>
  </nav>
  <div class="stack">
    <Feedback :error="action.error.value || result.error.value || sources.error.value || history.error.value || activeTask.error.value" :success="action.success.value" />
    <div class="toolbar-row">
      <label class="history-select">Hybrid 编排任务
        <select :value="taskId" @change="selectTask">
          <option value="">独立迁移模式（未关联 Hybrid 任务）</option>
          <option v-for="t in hybridTasks" :key="t.id" :value="t.id">
            {{ shortId(t.id) }} · {{ TASK_STATUS_LABEL[t.status] || t.status }} · {{ t.user_prompt.slice(0, 28) }}
          </option>
        </select>
      </label>
      <label class="history-select">ETL 生成历史
        <select :value="id" @change="selectRun">
          <option value="">新建需求</option>
          <option v-for="item in history.data.value ?? []" :key="item.run_id" :value="item.run_id">
            {{ item.plan?.name || shortId(item.run_id) }} / {{ statusLabel(item.status) }}
          </option>
        </select>
      </label>
    </div>

    <section v-if="!activeTask.data.value && hybridTasks.length" class="panel stack-sm">
      <div class="panel-title">
        <strong>最近 Hybrid 跨引擎编排任务</strong>
        <span class="small muted">点击任务直接查看 4 步进度、审批入口与全表对账报告</span>
      </div>
      <div class="hybrid-list">
        <article v-for="t in hybridTasks.slice(0, 5)" :key="t.id" class="hybrid-card">
          <div class="hybrid-card-main">
            <div class="inline">
              <span class="mono small">{{ shortId(t.id) }}</span>
              <StatusBadge :status="t.status" />
              <span
                v-if="t.reconciliation_report"
                class="badge"
                :class="t.reconciliation_report.consistent ? 'ok' : 'warn'"
              >
                {{ t.reconciliation_report.consistent ? '对账一致' : '存在差异' }}
              </span>
            </div>
            <p class="small">{{ t.user_prompt.slice(0, 72) }}{{ t.user_prompt.length > 72 ? '…' : '' }}</p>
            <p class="small muted">{{ TASK_STATUS_LABEL[t.status] || t.status }}</p>
          </div>
          <button type="button" class="btn btn-primary btn-small" @click="openHybridTask(t)">
            {{ t.status === 'succeeded' ? '查看对账报告' : '打开编排进度' }}
          </button>
        </article>
      </div>
    </section>

    <section v-if="activeTask.data.value" class="panel stack-sm hybrid-panel">
      <div class="panel-title">
        <strong>Hybrid 跨引擎任务 {{ shortId(activeTask.data.value.id) }}</strong>
        <StatusBadge :status="activeTask.data.value.status" />
      </div>
      <ol class="hybrid-steps">
        <li :class="{ done: hybridStepIndex >= 1 }"><span class="mono">{{ hybridStepIndex >= 1 ? '✓' : '01' }}</span> 分析证据已就绪</li>
        <li :class="{ done: hybridStepIndex >= 3 || activeTask.data.value.status === 'succeeded', current: activeTask.data.value.status === 'awaiting_approval' || activeTask.data.value.status === 'planning_migration', err: activeTask.data.value.status === 'rejected' }">
          <span class="mono">{{ hybridStepIndex >= 3 ? '✓' : '02' }}</span> 自动冻结与双维审批
        </li>
        <li :class="{ done: activeTask.data.value.status === 'succeeded' || activeTask.data.value.status === 'reconciling_target', current: activeTask.data.value.status === 'executing_migration', err: activeTask.data.value.status === 'failed' && !!activeTask.data.value.execution_run_id }">
          <span class="mono">{{ activeTask.data.value.status === 'succeeded' || activeTask.data.value.status === 'reconciling_target' ? '✓' : '03' }}</span> 自动 Commit 与执行
        </li>
        <li :class="{ done: activeTask.data.value.status === 'succeeded', current: activeTask.data.value.status === 'reconciling_target' }">
          <span class="mono">{{ activeTask.data.value.status === 'succeeded' ? '✓' : '04' }}</span> 全表聚合对账
        </li>
      </ol>
      <p class="small">
        当前阶段：<strong>{{ TASK_STATUS_LABEL[activeTask.data.value.status] || activeTask.data.value.status }}</strong>
        <span v-if="activeTask.data.value.pipeline_version_id"> · 冻结版本 <RouterLink :to="`/versions/${activeTask.data.value.pipeline_version_id}`" class="mono">{{ shortId(activeTask.data.value.pipeline_version_id) }}</RouterLink></span>
        <span v-if="activeTask.data.value.preparation_id"> · 准备单 <RouterLink :to="`/approvals/${activeTask.data.value.preparation_id}`" class="mono">{{ shortId(activeTask.data.value.preparation_id) }}</RouterLink></span>
        <span v-if="activeTask.data.value.execution_run_id"> · 执行记录 <RouterLink :to="`/runs/${activeTask.data.value.execution_run_id}`" class="mono">{{ shortId(activeTask.data.value.execution_run_id) }}</RouterLink></span>
      </p>
      <Feedback v-if="activeTask.data.value.error" :error="activeTask.data.value.error" />

      <div v-if="taskEvidence" class="sub-card stack-sm">
        <strong class="small">1. 前置 Analysis 只读证据（复用已验证结果，不重跑分析）</strong>
        <p class="small"><strong>问题：</strong>{{ taskEvidence.question }}</p>
        <p v-if="taskEvidence.insight_summary" class="small"><strong>结论：</strong>{{ taskEvidence.insight_summary }}</p>
        <details v-if="taskEvidence.generated_sql">
          <summary class="small">查看已验证只读 SQL（查询 {{ shortId(taskEvidence.query_id || '') }}）</summary>
          <pre class="code-block">{{ taskEvidence.generated_sql }}</pre>
        </details>
      </div>

      <div v-if="activeTask.data.value.status === 'awaiting_approval'" class="sub-card stack-sm">
        <strong class="small">2. 等待人工双维审批（数据审批 + 安全审批）</strong>
        <p class="small muted">系统已自动完成 Gate 门禁校验、不可变版本冻结与准备单创建。两项人工审批全部通过后，编排器将自动 Commit、触发受管执行并在成功后自动执行全表聚合对账。</p>
        <div class="actions">
          <RouterLink v-if="activeTask.data.value.preparation_id" :to="`/approvals/${activeTask.data.value.preparation_id}`" class="btn btn-primary">前往审批工作台</RouterLink>
          <RouterLink v-if="activeTask.data.value.pipeline_version_id" :to="`/versions/${activeTask.data.value.pipeline_version_id}`" class="btn">查看冻结版本</RouterLink>
        </div>
      </div>

      <div v-else-if="activeTask.data.value.status === 'executing_migration' || activeTask.data.value.status === 'reconciling_target'" class="sub-card stack-sm">
        <strong class="small">{{ activeTask.data.value.status === 'reconciling_target' ? '4. 正在自动执行全表聚合对账…' : '3. 已自动 Commit，受管迁移执行中…' }}</strong>
        <p class="small muted">页面会自动刷新任务进度。ExecutionRun 成功后系统将自动触发源/目标全表 COUNT / NULL COUNT / SUM 对账，无需手动选择执行记录。</p>
        <div class="actions">
          <RouterLink v-if="activeTask.data.value.execution_run_id" :to="`/runs/${activeTask.data.value.execution_run_id}`" class="btn">查看运行详情</RouterLink>
          <button type="button" class="btn" :disabled="activeTask.loading.value" @click="activeTask.reload()">立即刷新状态</button>
        </div>
      </div>

      <div v-else-if="activeTask.data.value.status === 'failed' && (activeTask.data.value.execution_run_id || activeTask.data.value.preparation_id)" class="sub-card stack-sm">
        <strong class="small">任务异常恢复</strong>
        <p class="small muted">若底层执行或对账临时异常，可在排查后点击下方按钮按原状态门禁恢复推进。</p>
        <div class="actions">
          <button type="button" class="btn btn-primary" :disabled="action.busy.value" @click="retryTask">恢复推进 Hybrid 任务</button>
          <RouterLink v-if="activeTask.data.value.execution_run_id" :to="`/runs/${activeTask.data.value.execution_run_id}`" class="btn">查看执行记录</RouterLink>
        </div>
      </div>

      <div v-else-if="activeTask.data.value.status === 'awaiting_execution'" class="sub-card stack-sm">
        <strong class="small">3. 迁移后全表聚合对账</strong>
        <p class="small muted">当前任务已进入待对账阶段。若已自动绑定 ExecutionRun 可直接触发对账。</p>
        <div class="actions">
          <select v-if="!activeTask.data.value.execution_run_id" v-model="selectedExecRunId">
            <option value="">选择已成功的 ExecutionRun</option>
            <option v-for="r in runs.data.value ?? []" :key="r.id" :value="r.id">
              {{ shortId(r.id) }} · {{ r.environment }} · {{ r.read_rows }} 行
            </option>
          </select>
          <button type="button" class="btn btn-primary" :disabled="action.busy.value || !(activeTask.data.value.execution_run_id || selectedExecRunId)" @click="reconcile">
            {{ action.busy.value ? '正在对账…' : '执行全表数据对账' }}
          </button>
        </div>
      </div>

      <div v-if="activeTask.data.value.reconciliation_report" class="sub-card stack-sm">
        <div class="panel-title">
          <strong class="small">对账结果（{{ activeTask.data.value.reconciliation_report.source_table }} → {{ activeTask.data.value.reconciliation_report.target_table }}）</strong>
          <span class="badge" :class="activeTask.data.value.reconciliation_report.consistent ? 'ok' : 'warn'">
            流程状态：{{ activeTask.data.value.status }} · 数据一致性：{{ activeTask.data.value.reconciliation_report.consistent ? '一致' : '存在差异' }}
          </span>
        </div>
        <div v-if="activeTask.data.value.reconciliation_report.discrepancies?.length" class="discrepancy-box">
          <strong class="small">检出差异明细：</strong>
          <ul class="small">
            <li v-for="(d, idx) in activeTask.data.value.reconciliation_report.discrepancies" :key="idx">{{ d }}</li>
          </ul>
        </div>
        <div class="table-wrap">
          <table>
            <thead>
              <tr><th>指标类型</th><th>源字段</th><th>目标字段</th><th>源端值</th><th>目标端值</th><th>差值</th><th>状态</th></tr>
            </thead>
            <tbody>
              <tr v-if="activeTask.data.value.reconciliation_report.count">
                <td>COUNT</td>
                <td>*</td>
                <td>*</td>
                <td class="mono">{{ activeTask.data.value.reconciliation_report.count.source ?? '—' }}</td>
                <td class="mono">{{ activeTask.data.value.reconciliation_report.count.target ?? '—' }}</td>
                <td class="mono">{{ activeTask.data.value.reconciliation_report.count.delta ?? '—' }}</td>
                <td>{{ activeTask.data.value.reconciliation_report.count.status === 'unavailable' ? `unavailable (${activeTask.data.value.reconciliation_report.count.reason})` : (activeTask.data.value.reconciliation_report.count.matched ? '一致' : '不一致') }}</td>
              </tr>
              <tr v-for="nc in activeTask.data.value.reconciliation_report.null_counts ?? []" :key="'n-' + nc.source_field + nc.target_field">
                <td>NULL COUNT</td>
                <td class="mono">{{ nc.source_field }}</td>
                <td class="mono">{{ nc.target_field }}</td>
                <td class="mono">{{ nc.source_nulls }}</td>
                <td class="mono">{{ nc.target_nulls }}</td>
                <td class="mono">{{ nc.delta }}</td>
                <td>{{ nc.matched ? '一致' : '不一致' }}</td>
              </tr>
              <tr v-for="sm in activeTask.data.value.reconciliation_report.sums ?? []" :key="'s-' + sm.source_field + sm.target_field">
                <td>SUM</td>
                <td class="mono">{{ sm.source_field }}</td>
                <td class="mono">{{ sm.target_field }}</td>
                <td class="mono">{{ sm.source_sum ?? '—' }}</td>
                <td class="mono">{{ sm.target_sum ?? '—' }}</td>
                <td class="mono">{{ sm.delta ?? '—' }}</td>
                <td>{{ sm.status === 'unavailable' ? `unavailable (${sm.reason || '不可比较'})` : (sm.matched ? '一致' : '不一致') }}</td>
              </tr>
            </tbody>
          </table>
        </div>
      </div>
    </section>

    <div :class="isHybridLocked ? 'stack' : 'two-col two-col-left'">
      <GenerationForm
        v-if="!isHybridLocked"
        :sources="sources.data.value ?? []"
        :busy="action.busy.value"
        :editable="role === 'maker'"
        :initial-source-id="activeTask.data.value?.source_datasource_id || undefined"
        :initial-requirement="suggestedRequirement"
        :heading="isHybridConfirmStep ? '确认或修改 Hybrid 迁移需求' : '描述你的迁移需求'"
        :submit-label="isHybridConfirmStep ? '确认需求并生成 Hybrid 方案' : '生成迁移方案'"
        @submit="generate"
      />
      <div class="stack">
        <EmptyState v-if="result.loading.value && !result.data.value || action.busy.value" title="正在处理请求" description="方案生成或对账可能需要一些时间，请勿重复提交。" loading />
        <template v-else-if="result.data.value">
          <ClarificationForm v-if="result.data.value.status === 'interrupted'" :key="JSON.stringify(result.data.value.questions)" :questions="result.data.value.questions" :busy="action.busy.value" :editable="role === 'maker'" @submit="resume" />
          <Feedback v-else-if="result.data.value.status === 'unsupported'" :note="result.data.value.unsupported_reason || '当前受管算子无法完成此需求，请调整需求范围。'" />
          <Feedback v-else-if="result.data.value.status === 'failed'" :error="result.data.value.error || '生成失败，请查看需求和数据源配置。'" />
          <PlanPreview v-else :generation="result.data.value" />
        </template>
        <EmptyState v-else title="从一句需求或 Hybrid 任务开始" description="选择已探查的来源和目标，或从 Analysis 页面发起 Hybrid 编排任务。" />
      </div>
    </div>
    <Feedback note="生成不等于执行。所有写入操作必须继续经过版本冻结、门禁校验、双维审批与 Capability 授权执行。" />
  </div>
</template>
<style scoped>
.toolbar-row{display:flex;flex-wrap:wrap;gap:16px}
.history-select{min-width:260px;max-width:470px;flex:1}
.hybrid-list{display:flex;flex-direction:column;gap:10px}
.hybrid-card{display:flex;align-items:center;justify-content:space-between;gap:14px;padding:12px 14px;border:1px solid var(--line);border-radius:8px;background:var(--canvas);flex-wrap:wrap}
.hybrid-card-main{display:flex;flex-direction:column;gap:4px;min-width:240px;flex:1}
.hybrid-panel{border-left:3px solid #111827}
.hybrid-steps{list-style:none;margin:0;padding:0;display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:10px}
.hybrid-steps li{display:flex;align-items:center;gap:8px;padding:9px 12px;border:1px solid var(--line);border-radius:6px;background:var(--canvas);font-size:12px;color:var(--muted)}
.hybrid-steps li.current{border-color:#111827;color:#fff;background:#111827;font-weight:600}
.hybrid-steps li.done{border-color:#16a34a;color:#166534;background:#f0fdf4;font-weight:600}
.hybrid-steps li.err{border-color:#dc2626;color:#991b1b;background:#fef2f2;font-weight:600}
@media(max-width:760px){.hybrid-steps{grid-template-columns:1fr}}
.sub-card{background:var(--canvas);border:1px solid var(--line);border-radius:6px;padding:12px}
.badge{font-size:12px;padding:3px 8px;border-radius:4px;font-weight:600}
.badge.ok{background:#dcfce7;color:#166534}
.badge.warn{background:#fef3c7;color:#92400e}
.discrepancy-box{background:#fef2f2;border:1px solid #fecaca;border-radius:6px;padding:10px 12px;color:#991b1b}
.discrepancy-box ul{margin:6px 0 0;padding-left:18px}
</style>
