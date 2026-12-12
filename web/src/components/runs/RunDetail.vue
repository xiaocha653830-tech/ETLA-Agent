<script setup lang="ts">
import type { Run, Role, Preparation, RollbackResult, DiagnosisResult, ApplyRecoveryResult } from '../../types'
import { dateTime, shortId } from '../../utils/display'
import StatusBadge from '../shared/StatusBadge.vue'
import BudgetSummary from '../shared/BudgetSummary.vue'
import Feedback from '../shared/Feedback.vue'
import RunMetrics from './RunMetrics.vue'
import RunActions from './RunActions.vue'
defineProps<{ run: Run; role?: Role; busy: boolean; preparation: Preparation | null; rollbackResult: RollbackResult | null; diagnosis: DiagnosisResult | null; applyResult: ApplyRecoveryResult | null }>()
const emit = defineEmits<{ cancel: []; rollback: []; diagnose: []; applyRecovery: [proposalId: string] }>()
</script>
<template>
  <section class="panel stack">
    <div class="panel-title"><h2>运行 {{ shortId(run.id) }}</h2><StatusBadge :status="run.status" :stopping="run.cancel_requested" /></div>
    <p class="small muted">环境：{{ run.environment }} / 版本指纹 {{ shortId(run.artifact) }}</p>
    <Feedback v-if="run.error" :error="run.error" />
    <RunMetrics :run="run" />
    <hr class="divider" />
    <dl class="kv-list">
      <div class="kv"><dt>正式表发布</dt><dd>{{ run.published_at ? `已发布 / ${dateTime(run.published_at)}` : run.published_at === undefined ? '当前接口未提供' : '尚未发布' }}</dd></div>
      <div class="kv"><dt>残留清理</dt><dd>{{ run.rolled_back_at ? `已清理 / ${dateTime(run.rolled_back_at)}` : run.rolled_back_at === undefined ? '当前接口未提供' : '尚未清理' }}</dd></div>
      <div class="kv"><dt>开始时间</dt><dd>{{ dateTime(run.started_at) }}</dd></div>
      <div class="kv"><dt>最近心跳</dt><dd>{{ dateTime(run.heartbeat_at) }}</dd></div>
      <div class="kv"><dt>结束时间</dt><dd>{{ dateTime(run.finished_at) }}</dd></div>
    </dl>
    <details v-if="preparation" class="budget-details"><summary>批准的执行预算</summary><BudgetSummary :budget="preparation.budget" /></details>
    <div v-if="run.status === 'failed' || run.status === 'cancelled'" class="stack-sm">
      <div class="actions spread">
        <h3>AI 故障诊断与恢复提案</h3>
        <button v-if="role === 'maker' || role === 'operator'" class="btn" :disabled="busy" @click="emit('diagnose')">运行 AI 故障诊断</button>
      </div>
      <div v-if="diagnosis" class="notice stack-sm">
        <p><strong>根因分类：</strong><span class="mono">{{ diagnosis.proposal.root_cause_category }}</span> / <strong>建议动作：</strong><span class="mono">{{ diagnosis.proposal.recommended_action }}</span></p>
        <p>{{ diagnosis.proposal.summary }}</p>
        <ul v-if="diagnosis.proposal.evidence.length"><li v-for="(ev, idx) in diagnosis.proposal.evidence" :key="idx">{{ ev }}</li></ul>
        <p v-if="diagnosis.proposal.risk_note" class="small muted">风险提示：{{ diagnosis.proposal.risk_note }}</p>
        <p v-if="diagnosis.patch_gate_report" class="small">修复补丁门禁预检：<strong>{{ diagnosis.patch_gate_report.passed ? '通过' : '未通过' }}</strong></p>
        <div v-if="diagnosis.proposal.plan_patch && diagnosis.patch_gate_report?.passed && role === 'maker'" class="actions">
          <button class="btn btn-primary" :disabled="busy" @click="emit('applyRecovery', diagnosis.proposal_id)">采纳为新草稿版本</button>
        </div>
        <div v-if="applyResult" class="actions spread">
          <span class="small">已生成草稿版本 v{{ applyResult.version_no }}（需冻结与双维审批）。</span>
          <RouterLink to="/versions" class="btn">前往版本管理</RouterLink>
        </div>
      </div>
      <p v-else class="small muted">点击「运行 AI 故障诊断」通过只读工具归因失败事件、质量报告与两端 Schema，并生成可审批的修复提案。</p>
    </div>
    <RunActions :run="run" :role="role" :busy="busy" :preparation="preparation" :result="rollbackResult" @cancel="emit('cancel')" @rollback="emit('rollback')" />
  </section>
</template>
<style scoped>.budget-details{background:var(--canvas);padding:18px;border-radius:6px}.budget-details summary{cursor:pointer;font-weight:500;margin-bottom:14px}</style>
