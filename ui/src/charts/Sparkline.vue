<script setup lang="ts">
// A sparkline as in docs/mockups/live.html: area and line in --chart-s1, a dot on the last value,
// a tooltip per point. Values undefined are gaps the line skips.
import { computed } from 'vue'
import { tipHandlers, tipLabel, type TipContent } from './tip'

const props = withDefaults(defineProps<{
  values: (number | undefined)[]
  /** The tooltip of point i. */
  describe: (index: number) => TipContent
  /** What the line shows, for assistive technology. */
  label: string
  width?: number | undefined
  height?: number | undefined
}>(), { width: 96, height: 30 })

const points = computed(() => {
  const defined = props.values.filter((value): value is number => value !== undefined)
  const max = Math.max(0, ...defined)
  const min = Math.min(max, ...defined)
  const span = max - min || 1
  const step = props.width / Math.max(1, props.values.length - 1)
  return props.values.map((value, index) => (value === undefined ? undefined : {
    index, x: index * step, y: props.height - 3 - ((value - min) / span) * (props.height - 8),
  }))
})
const drawn = computed(() => points.value.filter((point) => point !== undefined))
const line = computed(() => drawn.value.map((point) => `${point.x.toFixed(1)},${point.y.toFixed(1)}`).join(' '))
const last = computed(() => drawn.value[drawn.value.length - 1])
const band = computed(() => props.width / Math.max(1, props.values.length))
const handlers = (index: number) => tipHandlers(() => props.describe(index))
</script>

<template>
  <svg class="sparkline" :viewBox="`0 0 ${width} ${height}`" preserveAspectRatio="none" role="img" :aria-label="label">
    <template v-if="drawn.length > 1">
      <polygon :points="`${drawn[0]!.x},${height} ${line} ${last!.x},${height}`" class="sparkline__area" />
      <polyline :points="line" class="sparkline__line" vector-effect="non-scaling-stroke" />
    </template>
    <circle v-if="last" :cx="last.x" :cy="last.y" r="3.5" class="sparkline__dot" />
    <rect v-for="(_, index) in values" :key="index" class="sparkline__hit" :x="index * band" y="0" :width="band" :height="height"
      :aria-label="tipLabel(describe(index))" v-on="handlers(index)" />
  </svg>
</template>

<style scoped>
.sparkline { width: 6rem; height: 1.875rem; overflow: visible; flex: none; display: block; }
.sparkline__area { fill: var(--chart-s1); opacity: 0.1; }
.sparkline__line { fill: none; stroke: var(--chart-s1); stroke-width: 2; stroke-linejoin: round; stroke-linecap: round; }
.sparkline__dot { fill: var(--chart-s1); stroke: var(--ui-surface); stroke-width: 2; }
.sparkline__hit { fill: transparent; }
</style>
