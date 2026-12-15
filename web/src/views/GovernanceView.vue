<script setup lang="ts">
import { computed } from 'vue'
import { useRoute } from 'vue-router'
import { ShieldCheck } from 'lucide-vue-next'
import PageHeader from '../components/shared/PageHeader.vue'
import OperatorsPanel from '../components/governance/OperatorsPanel.vue'
import MembersPanel from '../components/governance/MembersPanel.vue'

const route = useRoute()
const members = computed(() => route.query.tab === 'members')
</script>
<template>
  <PageHeader
    title="权限与算子"
    description="管理项目成员角色边界，查阅受管 SeaTunnel 算子能力清单。"
  >
    <RouterLink to="/audit" class="btn">查看审计证据</RouterLink>
  </PageHeader>
  <nav class="tabs">
    <RouterLink to="/governance" :class="{ selected: !members }">算子能力</RouterLink>
    <RouterLink to="/governance?tab=members" :class="{ selected: members }">成员与角色</RouterLink>
  </nav>
  <div class="two-col">
    <MembersPanel v-if="members" />
    <OperatorsPanel v-else />
    <aside class="panel stack">
      <ShieldCheck :size="24" />
      <h2>职责分离与受管边界</h2>
      <p class="small muted">工程师生成并冻结方案；数据与安全两位审批人独立批准；操作员单独提交执行；审计员只读核验。</p>
      <hr class="divider" />
      <h3>防篡改审计证据链</h3>
      <p class="small muted">审批、授权、执行、回滚、只读分析与 Hybrid 编排全链路写入 M11 SHA-256 哈希链与 Ed25519 签名检查点。</p>
      <RouterLink to="/audit" class="btn">前往审计证据台</RouterLink>
    </aside>
  </div>
</template>
