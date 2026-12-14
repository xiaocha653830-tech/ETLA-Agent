<script setup lang="ts">
import { computed } from 'vue'
import type { ChartSpec } from '../../types'

const props = defineProps<{ spec: ChartSpec }>()

const primarySeries = computed(() => props.spec.series?.[0]?.data ?? [])
const maxValue = computed(() => Math.max(1, ...primarySeries.value.map(v => Math.abs(v))))
const totalValue = computed(() => primarySeries.value.reduce((acc, v) => acc + Math.max(0, v), 0) || 1)

// 折线图 SVG 坐标系（支持多序列）
const SVG_W = 560
const SVG_H = 210
const PAD_L = 48
const PAD_R = 18
const PAD_T = 16
const PAD_B = 34
const LINE_COLORS = ['#111827', '#2563eb', '#059669', '#d97706']

const allLineValues = computed(() =>
  (props.spec.series ?? []).flatMap(s => s.data).filter(v => Number.isFinite(v)),
)
const lineMin = computed(() => Math.min(0, ...(allLineValues.value.length ? allLineValues.value : [0])))
const lineMax = computed(() => {
  const m = Math.max(1, ...(allLineValues.value.length ? allLineValues.value : [1]))
  return m === lineMin.value ? m + 1 : m
})

const lineCategories = computed(() => props.spec.categories ?? [])
const plotW = SVG_W - PAD_L - PAD_R
const plotH = SVG_H - PAD_T - PAD_B

function xPos(idx: number, count: number): number {
  if (count <= 1) return PAD_L + plotW / 2
  return PAD_L + (idx / (count - 1)) * plotW
}

function yPos(val: number): number {
  const ratio = (val - lineMin.value) / (lineMax.value - lineMin.value)
  return PAD_T + plotH - ratio * plotH
}

const lineSeriesPolylines = computed(() =>
  (props.spec.series ?? []).map((s, sIdx) => {
    const count = Math.max(lineCategories.value.length, s.data.length)
    const points = s.data.map((val, idx) => ({
      x: Number(xPos(idx, count).toFixed(1)),
      y: Number(yPos(val).toFixed(1)),
      value: val,
      label: lineCategories.value[idx] ?? String(idx + 1),
    }))
    return {
      name: s.name,
      color: LINE_COLORS[sIdx % LINE_COLORS.length],
      points,
      polyline: points.map(p => `${p.x},${p.y}`).join(' '),
    }
  }),
)

const yTicks = computed(() => {
  const min = lineMin.value
  const max = lineMax.value
  return [0, 0.5, 1].map(r => {
    const value = min + (max - min) * r
    return { value: Number(value.toFixed(2)), y: Number(yPos(value).toFixed(1)) }
  })
})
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
    <div v-else-if="spec.chart_type === 'line'" class="line-wrap" data-chart="line">
      <svg :viewBox="`0 0 ${SVG_W} ${SVG_H}`" class="line-svg" role="img" :aria-label="spec.title">
        <g v-for="tick in yTicks" :key="tick.y">
          <line :x1="PAD_L" :x2="SVG_W - PAD_R" :y1="tick.y" :y2="tick.y" class="grid-line" />
          <text :x="PAD_L - 6" :y="tick.y + 4" text-anchor="end" class="axis-text">{{ tick.value }}</text>
        </g>
        <g v-for="series in lineSeriesPolylines" :key="series.name">
          <polyline
            fill="none"
            :stroke="series.color"
            stroke-width="2.2"
            stroke-linejoin="round"
            stroke-linecap="round"
            :points="series.polyline"
          />
          <circle
            v-for="(pt, idx) in series.points"
            :key="series.name + idx"
            :cx="pt.x"
            :cy="pt.y"
            r="3.5"
            :fill="series.color"
          >
            <title>{{ series.name }} · {{ pt.label }}: {{ pt.value }}</title>
          </circle>
        </g>
        <text
          v-for="(cat, idx) in lineCategories"
          :key="cat + idx"
          :x="xPos(idx, lineCategories.length)"
          :y="SVG_H - 10"
          text-anchor="middle"
          class="axis-text"
        >
          {{ cat.length > 10 ? `${cat.slice(0, 10)}…` : cat }}
        </text>
      </svg>
      <div v-if="lineSeriesPolylines.length > 1" class="line-legend">
        <span v-for="series in lineSeriesPolylines" :key="series.name" class="legend-item small">
          <i class="legend-dot" :style="{ background: series.color }" />{{ series.name }}
        </span>
      </div>
    </div>
    <div v-else-if="spec.chart_type === 'bar'" class="bar-list" data-chart="bar">
      <div v-for="(cat, idx) in spec.categories ?? []" :key="cat + idx" class="bar-row">
        <span class="bar-label">{{ cat }}</span>
        <div class="bar-track">
          <div class="bar-fill" :style="{ width: `${Math.max(4, Math.round((Math.abs(primarySeries[idx] ?? 0) / maxValue) * 100))}%` }" />
        </div>
        <span class="bar-val mono">{{ primarySeries[idx] ?? 0 }}</span>
      </div>
    </div>
    <div v-else-if="spec.chart_type === 'pie'" class="bar-list" data-chart="pie">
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
.line-wrap{display:flex;flex-direction:column;gap:8px}
.line-svg{width:100%;height:auto;max-height:240px;display:block}
.grid-line{stroke:#e5e7eb;stroke-width:1}
.axis-text{font-size:10px;fill:#6b7280;font-family:monospace}
.line-legend{display:flex;flex-wrap:wrap;gap:12px}
.legend-item{display:inline-flex;align-items:center;gap:6px}
.legend-dot{width:8px;height:8px;border-radius:50%;display:inline-block}
.bar-list{display:flex;flex-direction:column;gap:8px}
.bar-row{display:grid;grid-template-columns:120px minmax(0,1fr) 110px;align-items:center;gap:10px;font-size:13px}
.bar-label{overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.bar-track{height:12px;background:#e5e7eb;border-radius:4px;overflow:hidden}
.bar-fill{height:100%;background:#111827;border-radius:4px}
.bar-val{text-align:right;font-size:12px}
</style>
