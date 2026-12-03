<script setup lang="ts">
// The day's ended runs by status as one segmented bar with its legend (docs/mockups/live.html
// .seg): every segment has a tooltip, the legend names each status with its glyph and count.
import { computed } from 'vue'
import { endedStatuses } from '@/runs/figures'
import { statusLooks } from '@/runs/status'
import StatusBadge from './StatusBadge.vue'
import { tipHandlers, tipLabel, type TipContent } from './tip'

const props = defineProps<{ counts: Record<(typeof endedStatuses)[number], number> }>()
const total = computed(() => endedStatuses.reduce((sum, status) => sum + props.counts[status], 0))
const content = (status: (typeof endedStatuses)[number]): TipContent => ({
  title: statusLooks[status].label,
  rows: [['runs', String(props.counts[status])], ['share', `${total.value === 0 ? 0 : Math.round((props.counts[status] / total.value) * 100)} %`]],
})
</script>

<template>
  <div>
    <div class="seg" role="list" aria-label="Ended runs by status">
      <b v-for="status in endedStatuses.filter((each) => counts[each] > 0)" :key="status" role="listitem" class="seg__part" :data-status="status"
        :style="{ flexGrow: counts[status] }" :aria-label="tipLabel(content(status))" v-on="tipHandlers(() => content(status))" />
      <b v-if="total === 0" class="seg__part seg__part--empty" />
    </div>
    <ul class="legend">
      <li v-for="status in endedStatuses" :key="status"><StatusBadge :status="status" /> <b class="num">{{ counts[status] }}</b></li>
    </ul>
  </div>
</template>

<style scoped>
.seg { display: flex; gap: 2px; height: 26px; margin: 6px 0 12px; overflow: hidden; border-radius: var(--ui-radius-control); }
.seg__part { display: block; flex-basis: 0; height: 100%; }
.seg__part[data-status="green"] { background: var(--chart-good); }
.seg__part[data-status="red"] { background: var(--chart-critical); }
.seg__part[data-status="errored"] { background: var(--chart-serious); }
.seg__part[data-status="cancelled"] { background: var(--chart-neutral); }
.seg__part--empty { flex-grow: 1; background: var(--ui-surface-2); }
.legend { display: flex; flex-wrap: wrap; gap: var(--ui-space-2) var(--ui-space-4); margin: 0; padding: 0; list-style: none; color: var(--ui-ink-2); font-size: var(--ui-text-sm); }
.legend li { display: inline-flex; align-items: center; gap: var(--ui-space-2); }
.legend b { font-weight: var(--ui-weight-semibold); }
</style>
