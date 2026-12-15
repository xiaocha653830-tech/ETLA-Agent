<script setup lang="ts">
import { ArrowUpRight, Database, BarChart3, Workflow, CheckCheck } from 'lucide-vue-next'
import { useDashboard } from '../../composables/useDashboard'
import { dateTime, shortId } from '../../utils/display'
import StatusBadge from '../shared/StatusBadge.vue'
import Feedback from '../shared/Feedback.vue'
import EmptyState from '../shared/EmptyState.vue'

const { data, error, loading, reload, frozen, pending, latestRuns, rate, versionLabel } = useDashboard()

const workflowSteps = [
  { step: '01', title: '连接与探查', desc: '登记数据源与只读账号，自动脱敏采样', to: '/datasources', icon: Database },
  { step: '02', title: '智能分析', desc: '自然语言只读问数、统计与图表洞察', to: '/analysis', icon: BarChart3 },
  { step: '03', title: '迁移与编排', desc: '生成方案、Hybrid 确认与版本质量门禁', to: '/studio', icon: Workflow },
  { step: '04', title: '审批与发布', desc: '双维独立审批、受管执行与对账验证', to: '/approvals', icon: CheckCheck },
]
</script>
<template>
  <Feedback :error="error" />
  <EmptyState v-if="loading && !data" title="加载项目总览" loading />
  <div v-if="data" class="stack">
    <section class="panel metric-row">
      <div class="metric">
        <span class="metric-label">数据源</span>
        <strong class="metric-value">{{ data.sources.length.toString().padStart(2, '0') }}</strong>
        <span class="metric-caption">当前项目连接</span>
      </div>
      <div class="metric">
        <span class="metric-label">冻结版本</span>
        <strong class="metric-value">{{ frozen }}</strong>
        <span class="metric-caption">共 {{ data.versions.length }} 个版本</span>
      </div>
      <div class="metric">
        <span class="metric-label">待审批</span>
        <strong class="metric-value">{{ pending.length }}</strong>
        <span class="metric-caption">仍有审批维度待完成</span>
      </div>
      <div class="metric">
        <span class="metric-label">近期成功率</span>
        <strong class="metric-value">{{ rate }}</strong>
        <span class="metric-caption">最近 {{ data.runs.length }} 次运行，最多 100 次</span>
      </div>
    </section>

    <section class="panel stack-sm">
      <div class="panel-title">
        <h2>ETLA 双引擎工作流</h2>
        <span class="small muted">分析与迁移并列运行，支持 Hybrid 跨引擎编排</span>
      </div>
      <div class="delivery-flow">
        <RouterLink v-for="item in workflowSteps" :key="item.to" :to="item.to" class="flow-card">
          <div class="flow-head">
            <span class="flow-step mono">{{ item.step }}</span>
            <ArrowUpRight :size="16" class="muted" />
          </div>
          <div class="flow-body">
            <component :is="item.icon" :size="20" />
            <div>
              <h3>{{ item.title }}</h3>
              <p>{{ item.desc }}</p>
            </div>
          </div>
        </RouterLink>
      </div>
    </section>

    <div class="two-col two-col-left">
      <section class="panel stack">
        <h2>待审批跟进</h2>
        <EmptyState v-if="!pending.length" title="暂无待审批准备单" description="冻结版本后可在此跟进双维审批。" />
        <article v-for="item in pending.slice(0, 3)" :key="item.id" class="task-item">
          <div class="inline spread">
            <h3>{{ versionLabel(item.version_id) }}</h3>
            <StatusBadge :status="item.status" />
          </div>
          <p class="small muted">有效期至 {{ dateTime(item.expires_at) }}</p>
          <RouterLink :to="`/approvals/${item.id}`" class="btn btn-small">查看准备单</RouterLink>
        </article>
      </section>
      <section class="panel">
        <div class="panel-title">
          <h2>最近运行</h2>
          <button class="icon-button" aria-label="刷新项目数据" @click="reload">
            <ArrowUpRight :size="18" />
          </button>
        </div>
        <EmptyState v-if="!latestRuns.length" title="尚无执行记录" description="完成双维审批并提交后，运行会出现在这里。" />
        <div v-else class="table-wrap">
          <table>
            <thead>
              <tr><th>版本 / 运行</th><th>执行状态</th><th>正式表</th><th>开始时间</th></tr>
            </thead>
            <tbody>
              <tr v-for="run in latestRuns" :key="run.id">
                <td>
                  <RouterLink :to="`/runs/${run.id}`">
                    {{ versionLabel(run.version_id) }}
                    <span class="sub mono">{{ shortId(run.id) }}</span>
                  </RouterLink>
                </td>
                <td><StatusBadge :status="run.status" :stopping="run.cancel_requested" /></td>
                <td>{{ run.published_at ? '已发布' : '未发布' }}</td>
                <td>{{ dateTime(run.started_at) }}</td>
              </tr>
            </tbody>
          </table>
        </div>
      </section>
    </div>
  </div>
  <button v-else-if="error" class="btn" @click="reload">重试加载</button>
</template>
<style scoped>
.delivery-flow{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:16px}
.flow-card{display:flex;flex-direction:column;gap:12px;padding:16px;border:1px solid var(--line);border-radius:8px;background:var(--canvas);transition:border-color .15s,background .15s}
.flow-card:hover{border-color:#000;background:#fff}
.flow-head{display:flex;align-items:center;justify-content:space-between}
.flow-step{font-size:11px;font-weight:600;color:var(--muted)}
.flow-body{display:flex;align-items:flex-start;gap:12px}
.flow-body svg{flex-shrink:0;margin-top:2px}
.flow-body p{font-size:12px;color:var(--muted);margin-top:4px}
.task-item{display:flex;flex-direction:column;align-items:flex-start;gap:12px;border-bottom:1px solid var(--line);padding-bottom:18px}
.task-item:last-child{border-bottom:0;padding-bottom:0}
.task-item>.inline{width:100%}
@media(max-width:1150px){.delivery-flow{grid-template-columns:repeat(2,minmax(0,1fr))}}
@media(max-width:640px){.delivery-flow{grid-template-columns:1fr}}
</style>
