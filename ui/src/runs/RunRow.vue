<script setup lang="ts">
// One run as the Live and Fleet pages list it (docs/mockups/live.html .run): its status, project and recipe, the
// kind and who requested it, its trust (B114), the clock that ticks from its request, and its stage bar.
import { computed } from 'vue'
import { RouterLink } from 'vue-router'
import type { RunItem } from '@/api/types'
import StageBar from '@/charts/StageBar.vue'
import StatusBadge from '@/charts/StatusBadge.vue'
import { isOpen, shortID, statusOf } from '@/runs/status'
import { elapsed, formatClock } from '@/runs/time'
import { trustOf } from '@/runs/trust'

const props = defineProps<{ run: RunItem; now: number; compact?: boolean | undefined }>()
const open = computed(() => isOpen(props.run))
const trust = computed(() => trustOf(props.run))
</script>

<template>
  <article class="run" :data-run="run.id" :data-state="run.state">
    <div class="run__top">
      <StatusBadge :status="statusOf(run)" />
      <RouterLink class="run__what" :to="{ name: 'run', params: { id: run.id } }">{{ run.project }} <span>· {{ run.recipe }}</span></RouterLink>
      <span class="chip" title="Kind of the recipe">{{ run.kind }}</span>
      <span class="chip" title="The key that requested the run">{{ run.requestedByName }}</span>
      <span v-if="trust" class="chip" data-trust :data-value="trust.label" :title="trust.title">{{ trust.label }}</span>
      <span v-if="run.replayed" class="chip" :title="`Answered from run ${run.sourceRun ? shortID(run.sourceRun) : ''} without a sandbox`">replayed</span>
      <span class="run__id mono">{{ shortID(run.id) }}</span>
      <span class="run__elapsed num"><span class="run__clock">{{ formatClock(elapsed(run, now)) }}</span><small>{{ open ? 'elapsed' : 'total' }}</small></span>
    </div>
    <StageBar :run="run" :now="now" :thin="compact" />
    <p v-if="run.replayed" class="run__summary">
      answered from the record: run <RouterLink v-if="run.sourceRun" :to="{ name: 'run', params: { id: run.sourceRun } }">{{ shortID(run.sourceRun) }}</RouterLink>
      was green for this tree<template v-if="run.savedSeconds !== null">, saved {{ formatClock(run.savedSeconds * 1000) }}</template>
    </p>
    <p v-else-if="run.summary" class="run__summary">{{ run.summary }}</p>
  </article>
</template>

<style scoped>
.run { padding: var(--ui-space-3) 0 var(--ui-space-4); border-top: var(--ui-border-width) solid var(--ui-border); }
.run:first-of-type { padding-top: 2px; border-top: 0; }
.run__top { display: flex; flex-wrap: wrap; align-items: center; gap: var(--ui-space-3); }
.run__what { color: var(--ui-ink); font-weight: var(--ui-weight-semibold); text-decoration: none; }
.run__what span { color: var(--ui-muted); font-weight: var(--ui-weight-normal); }
@media (hover: hover) {
  .run__what:hover { text-decoration: underline; }
}
.chip { padding: 2px 8px; border: var(--ui-border-width) solid var(--ui-border); border-radius: var(--ui-radius-pill); color: var(--ui-ink-2); font-size: var(--ui-text-xs); }
.run__id { color: var(--ui-muted); font-size: var(--ui-text-xs); }
.run__elapsed { margin-inline-start: auto; font-size: var(--ui-text-lg); font-weight: var(--ui-weight-semibold); letter-spacing: -0.01em; }
.run__elapsed small { margin-inline-start: 6px; color: var(--ui-muted); font-size: var(--ui-text-xs); font-weight: var(--ui-weight-normal); }
.run__summary { margin-top: var(--ui-space-1); color: var(--ui-muted); font-size: var(--ui-text-sm); }
</style>
