<script setup lang="ts">
// The parts of a split run (design B135, B136), live: each with its status, its wait for a slot,
// its command time and its agent, and a bar on one time axis. A part opens its own run page,
// whose log follows it while the other parts still run.
import { computed } from 'vue'
import { RouterLink } from 'vue-router'
import { live } from '@/api/api'
import { useLive } from '@/api/vue'
import StatusBadge from '@/charts/StatusBadge.vue'
import { describeError } from '@/errors'
import { partBars, partCommandTime, partLabel, partWait } from '@/runs/parts'
import { statusOf } from '@/runs/status'
import { formatClock } from '@/runs/time'
import Banner from '@/ui/Banner/Banner.vue'
import Button from '@/ui/Button/Button.vue'
import Skeleton from '@/ui/Skeleton/Skeleton.vue'

const props = defineProps<{ id: string; now: number; agentName: (id: string) => string }>()
const read = useLive(live.runParts, () => ({ id: props.id }))
const rows = computed(() => {
  const items = read.data.value?.items ?? []
  const bars = partBars(items, props.now)
  return items.map((run, index) => ({
    run, bar: bars[index]!, wait: partWait(run, props.now), command: partCommandTime(run, props.now),
  }))
})
const percent = (share: number): string => `${share * 100}%`
</script>

<template>
  <section class="card" aria-labelledby="parts-title">
    <h2 id="parts-title">Parts</h2>
    <Banner v-if="read.error.value" variant="danger">
      The parts could not be read ({{ describeError(read.error.value) }}).
      <template #action><Button size="sm" @click="read.retry()">Retry</Button></template>
    </Banner>
    <Skeleton v-else-if="!read.data.value" :lines="3" />
    <ol v-else class="parts">
      <li v-for="{ run, bar, wait, command } in rows" :key="run.id" class="part" :data-part="partLabel(run)">
        <StatusBadge :status="statusOf(run)" />
        <RouterLink class="part__name" :to="{ name: 'run', params: { id: run.id } }">{{ partLabel(run) }}</RouterLink>
        <span class="part__facts num">
          <span v-if="run.replayed">from the record</span>
          <span v-if="command !== undefined">ran {{ formatClock(command) }}</span>
          <span v-if="wait !== undefined && !run.replayed">waited {{ formatClock(wait) }}</span>
          <span v-if="run.agentId">{{ agentName(run.agentId) }}</span>
        </span>
        <span class="part__axis" aria-hidden="true">
          <span class="part__waiting" :style="{ insetInlineStart: percent(bar.offset), width: percent(bar.waiting) }" />
          <span class="part__running" :style="{ insetInlineStart: percent(bar.offset + bar.waiting), width: percent(bar.running) }" />
        </span>
      </li>
    </ol>
  </section>
</template>

<style scoped>
.card { display: grid; gap: var(--ui-space-3); min-width: 0; padding: var(--ui-space-4) var(--ui-space-5); border: var(--ui-border-width) solid var(--ui-border); border-radius: var(--ui-radius-card); background: var(--ui-surface); }
h2 { font-size: var(--ui-text-sm); font-weight: var(--ui-weight-semibold); }
.parts { display: grid; gap: var(--ui-space-3); margin: 0; padding: 0; list-style: none; font-size: var(--ui-text-sm); }
.part { display: flex; flex-wrap: wrap; align-items: center; gap: var(--ui-space-2) var(--ui-space-3); }
.part__name { color: var(--ui-ink); font-weight: var(--ui-weight-semibold); }
.part__facts { display: flex; flex-wrap: wrap; gap: var(--ui-space-3); color: var(--ui-muted); }
.part__axis { position: relative; flex-basis: 100%; height: 6px; overflow: hidden; border-radius: 3px; background: var(--ui-surface-2); }
.part__waiting, .part__running { position: absolute; inset-block: 0; }
.part__waiting { background: var(--chart-neutral); }
.part__running { background: var(--chart-s1); }
</style>
