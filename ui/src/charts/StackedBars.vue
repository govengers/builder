<script setup lang="ts">
// Stacked bars per category (a week), the series stacked bottom-up in their fixed order with a 2px
// surface gap, the top segment's data end rounded; a recessive scale; one tooltip per column with
// every series' value; a legend (identity is never colour alone) and a table of the same numbers.
import { computed } from 'vue'
import { barPath, durationTicks, labelled, plot, ticks, type Series } from './chart'
import { tipHandlers, tipLabel, type TipContent } from './tip'

const props = defineProps<{
  /** What the chart shows, its title for assistive technology and the table's caption. */
  label: string
  categories: string[]
  series: Series[]
  format: (value: number) => string
  /** A tick of the scale, given the scale's step; format's when none. */
  tickFormat?: ((value: number, step: number) => string) | undefined
  /** The values are durations in milliseconds: whole minutes and hours from a minute's step. */
  durations?: boolean | undefined
  /** The values are counts: whole ticks only. */
  whole?: boolean | undefined
  /** The drawing's width; a chart across the page draws wider, so its text keeps its size. */
  width?: number | undefined
}>()
const width = computed(() => props.width ?? 640)

const totals = computed(() => props.categories.map((_, index) => props.series.reduce((sum, each) => sum + (each.values[index] ?? 0), 0)))
const scale = computed(() => (props.durations ? durationTicks : (max: number) => ticks(max, props.whole))(Math.max(0, ...totals.value)))
const top = computed(() => scale.value[scale.value.length - 1] ?? 1)
const tickLabel = (tick: number): string => props.tickFormat?.(tick, (scale.value[1] ?? 1) - (scale.value[0] ?? 0)) ?? props.format(tick)
const inner = computed(() => ({ width: width.value - plot.left - plot.right, height: plot.height - plot.top - plot.bottom }))
const bottom = plot.top + plot.height - plot.top - plot.bottom
const y = (value: number): number => bottom - (value / top.value) * inner.value.height
const band = computed(() => inner.value.width / Math.max(1, props.categories.length))
const barWidth = computed(() => Math.min(40, band.value * 0.6))
const shown = computed(() => labelled(props.categories.length))

const columns = computed(() => props.categories.map((category, index) => {
  const x = plot.left + index * band.value + (band.value - barWidth.value) / 2
  let base = 0
  const filled = props.series.filter((each) => (each.values[index] ?? 0) > 0)
  const segments = filled.map((each, position) => {
    const value = each.values[index] ?? 0
    const from = base
    base += value
    const height = y(from) - y(base)
    const last = position === filled.length - 1
    // a 2px gap between fills: each segment gives up its top 2px, never below 1px of height
    const gap = filled.length > 1 && !last ? Math.min(2, height - 1) : 0
    return { key: each.key, colour: each.colour, path: barPath(x, y(base) + gap, barWidth.value, y(from), last ? 4 : 0) }
  })
  return { category, index, x: plot.left + index * band.value, segments }
}))

const content = (index: number): TipContent => ({
  title: props.categories[index] ?? '',
  rows: [...props.series].reverse().map((each) => [each.label, props.format(each.values[index] ?? 0)] as [string, string]),
})
</script>

<template>
  <figure class="chart">
    <p v-if="!(totals.some((total) => total > 0))" class="chart__empty">Nothing in these weeks.</p>
    <svg v-else class="chart__plot" :viewBox="`0 0 ${width} ${plot.height}`" role="img" :aria-label="label">
      <g class="chart__grid">
        <template v-for="tick in scale" :key="tick">
          <line :x1="plot.left" :x2="width - plot.right" :y1="y(tick)" :y2="y(tick)" />
          <text :x="plot.left - 6" :y="y(tick)" dy="0.32em" text-anchor="end">{{ tickLabel(tick) }}</text>
        </template>
      </g>
      <g v-for="column in columns" :key="column.category">
        <path v-for="segment in column.segments" :key="segment.key" :d="segment.path" :style="{ fill: segment.colour }" />
        <text v-if="shown.has(column.index)" class="chart__x" :x="column.x + band / 2" :y="plot.height - 6" text-anchor="middle">{{ column.category }}</text>
        <rect class="chart__hit" :x="column.x" :y="plot.top" :width="band" :height="bottom - plot.top" tabindex="0"
          :aria-label="tipLabel(content(column.index))" v-on="tipHandlers(() => content(column.index))" />
      </g>
    </svg>
    <ul class="chart__legend">
      <li v-for="each in series" :key="each.key"><i :style="{ background: each.colour }" aria-hidden="true" />{{ each.label }}</li>
    </ul>
    <details class="chart__table">
      <summary>Table</summary>
      <table>
        <caption>{{ label }}</caption>
        <thead><tr><th scope="col" /><th v-for="each in series" :key="each.key" scope="col">{{ each.label }}</th></tr></thead>
        <tbody>
          <tr v-for="(category, index) in categories" :key="category">
            <th scope="row">{{ category }}</th>
            <td v-for="each in series" :key="each.key" class="num">{{ format(each.values[index] ?? 0) }}</td>
          </tr>
        </tbody>
      </table>
    </details>
  </figure>
</template>

<style scoped src="./chart.css"></style>
