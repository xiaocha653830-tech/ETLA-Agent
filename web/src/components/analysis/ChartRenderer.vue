<script setup lang="ts">
import { computed } from 'vue'
import type { ChartSpec } from '../../types'

const props = defineProps<{ spec: ChartSpec }>()

const primarySeries = computed(() => props.spec.series?.[0]?.data ?? [])
const maxValue = computed(() => Math.max(1, ...primarySeries.value.map(v => Math.abs(v))))
const totalValue = computed(() => primarySeries.value.reduce((acc, v) => acc + Math.max(0, v), 0) || 1)
</script>
<template>
  <div class="chart-card">
    <div class="panel-title">
      <strong>{{ spec.title }}</strong>
      <span class="small muted mono">{{ spec.chart_type }}</span>
    </div>
    <div v-if="spec.chart_type === 'kpi'" class="kpi-box">
      <span class="small muted">{{ spec.label || spec.metric }}</span>
      <strong class="kpi-value">{{ spec.value ?? '—' }}</strong>
    </div>
    <div v-else-if="spec.chart_type === 'bar' || spec.chart_type === 'line'" class="bar-list">
      <div v-for="(cat, idx) in spec.categories ?? []" :key="cat + idx" class="bar-row">
        <span class="bar-label">{{ cat }}</span>
        <div class="bar-track">
          <div class="bar-fill" :style="{ width: `${Math.max(4, Math.round((Math.abs(primarySeries[idx] ?? 0) / maxValue) * 100))}%` }" />
        </div>
        <span class="bar-val mono">{{ primarySeries[idx] ?? 0 }}</span>
      </div>
    </div>
    <div v-else-if="spec.chart_type === 'pie'" class="bar-list">
      <div v-for="(cat, idx) in spec.categories ?? []" :key="cat + idx" class="bar-row">
        <span class="bar-label">{{ cat }}</span>
        <div class="bar-track">
          <div class="bar-fill" :style="{ width: `${Math.max(4, Math.round((Math.max(0, primarySeries[idx] ?? 0) / totalValue) * 100))}%` }" />
        </div>
        <span class="bar-val mono">{{ primarySeries[idx] ?? 0 }} ({{ Math.round((Math.max(0, primarySeries[idx] ?? 0) / totalValue) * 100) }}%)</span>
      </div>
    </div>
    <p v-else class="small muted">当前结果适合以表格形式查看。</p>
  </div>
</template>
<style scoped>
.chart-card{background:var(--canvas);border:1px solid var(--line);border-radius:6px;padding:16px;display:flex;flex-direction:column;gap:12px}
.kpi-box{display:flex;flex-direction:column;gap:6px;padding:8px 0}
.kpi-value{font-size:28px;line-height:1.1}
.bar-list{display:flex;flex-direction:column;gap:8px}
.bar-row{display:grid;grid-template-columns:120px minmax(0,1fr) 110px;align-items:center;gap:10px;font-size:13px}
.bar-label{overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.bar-track{height:12px;background:#e5e7eb;border-radius:4px;overflow:hidden}
.bar-fill{height:100%;background:#111827;border-radius:4px}
.bar-val{text-align:right;font-size:12px}
</style>
