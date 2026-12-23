<script setup lang="ts">
// The stage bar of a run (docs/mockups/live.html .stages), reduced to what M1 measures: waiting
// for the push, queued, running. Each segment's width is its share of the run's time so far, with
// a tooltip and an aria-label; the current stage is striped, so it reads without colour.
import { computed } from 'vue'
import type { RunItem } from '@/api/types'
import { formatClock, stageName, stageSpans } from '@/runs/time'
import { tipHandlers, tipLabel, type TipContent } from './tip'

const props = defineProps<{ run: RunItem; now: number; thin?: boolean | undefined }>()

const spans = computed(() => {
  const all = stageSpans(props.run, props.now)
  const total = all.reduce((sum, span) => sum + span.milliseconds, 0) || 1
  return all.map((span) => ({ ...span, share: span.milliseconds / total }))
})
const content = (span: (typeof spans.value)[number]): TipContent => ({
  title: stageName(span.stage, props.run.waitingFor) + (span.current ? ', now' : ''),
  rows: [['time', formatClock(span.milliseconds)], ['share of this run', `${Math.round(span.share * 100)} %`]],
})
</script>

<template>
  <div class="stages" :class="{ 'stages--thin': thin }" role="list" aria-label="Stages">
    <b v-for="span in spans" :key="span.stage" role="listitem" class="stages__segment" :data-stage="span.stage" :data-current="span.current || undefined"
      :style="{ flexGrow: Math.max(span.share, 0.02) }" :aria-label="tipLabel(content(span))" v-on="tipHandlers(() => content(span))" />
  </div>
</template>

<style scoped>
.stages { display: flex; gap: 2px; height: 8px; margin: 11px 0 9px; overflow: hidden; border-radius: 3px; background: var(--ui-surface-2); }
.stages--thin { height: 4px; margin: 8px 0 2px; }
.stages__segment { display: block; flex-basis: 0; height: 100%; }
.stages__segment[data-stage="waiting"] { background: var(--chart-s5); }
.stages__segment[data-stage="queued"] { background: var(--chart-neutral); }
.stages__segment[data-stage="running"] { background: var(--chart-s1); }
.stages__segment[data-current] {
  background-image: repeating-linear-gradient(-45deg, transparent 0 4px, color-mix(in srgb, var(--ui-surface) 35%, transparent) 4px 6px);
}
</style>
