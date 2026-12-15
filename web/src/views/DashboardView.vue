<script setup lang="ts">
import { BarChart3, Workflow } from 'lucide-vue-next'
import PageHeader from '../components/shared/PageHeader.vue'
import DashboardOverview from '../components/dashboard/DashboardOverview.vue'
import { useSession } from '../composables/useSession'

const { role } = useSession()
</script>
<template>
  <PageHeader
    title="项目总览"
    description="统一掌握数据源探查、智能分析、受管迁移与审批发布状态。"
  >
    <RouterLink to="/analysis" class="btn">
      <BarChart3 :size="16" />开始智能分析
    </RouterLink>
    <RouterLink v-if="role === 'maker'" to="/studio" class="btn btn-primary">
      <Workflow :size="16" />新建迁移任务
    </RouterLink>
  </PageHeader>
  <DashboardOverview />
</template>
