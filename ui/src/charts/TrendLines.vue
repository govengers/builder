<script setup lang="ts">
// Lines over categories (days), 2px, a gap where a value is missing, a marker on each line's last
// value with its name beside it (at most four series are direct-labelled); a recessive scale; one
// tooltip per column with every series' value; a legend and a table of the same numbers.
import { computed } from 'vue'
import { labelled, plot, ticks, type Series } from './chart'
import { tipHandlers, tipLabel, type TipContent } from './tip'

const props = defineProps<{
  label: string
  categories: string[]
  series: Series[]
  format: (value: number) => string
  /** The values are counts: whole ticks only. */
  whole?: boolean | undefined
  /** The drawing's width; a chart across the page draws wider, so its text keeps its size. */
  width?: number | undefined
}>()
const width = computed(() => props.width ?? 640)

const values = computed(() => props.series.flatMap((each) => each.values.filter((value): value is number => value !== null)))
const scale = computed(() => ticks(Math.max(0, ...values.value), props.whole))
const top = computed(() => scale.value[scale.value.length - 1] ?? 1)
// room on the right for the direct labels
const inner = computed(() => ({ width: width.value - plot.left - plot.right - 96, height: plot.height - plot.top - plot.bottom }))
const bottom = plot.top + plot.height - plot.top - plot.bottom
const y = (value: number): number => bottom - (value / top.value) * inner.value.height
const step = computed(() => inner.value.width / Math.max(1, props.categories.length - 1))
const x = (index: number): number => plot.left + index * step.value
const shown = computed(() => labelled(props.categories.length))

const lines = computed(() => props.series.map((each) => {
  const runs: string[] = []
  let current: string[] = []
  each.values.forEach((value, index) => {
    if (value === null) {
      if (current.length > 0) runs.push(current.join(' '))
      current = []
      return
    }
    current.push(`${x(index).toFixed(1)},${y(value).toFixed(1)}`)
  })
  if (current.length > 0) runs.push(current.join(' '))
  let lastIndex = each.values.length - 1
  while (lastIndex >= 0 && each.values[lastIndex] === null) lastIndex--
  const last = lastIndex === -1 ? undefined : { x: x(lastIndex), y: y(each.values[lastIndex]!) }
  return { ...each, runs, last }
}))

const content = (index: number): TipContent => ({
  title: props.categories[index] ?? '',
  rows: props.series.map((each) => [each.label, each.values[index] === null ? '-' : props.format(each.values[index]!)] as [string, string]),
})
</script>

<template>
  <figure class="chart">
    <p v-if="!(values.length > 0)" class="chart__empty">Nothing in these weeks.</p>
    <svg v-else class="chart__plot" :viewBox="`0 0 ${width} ${plot.height}`" role="img" :aria-label="label">
      <g class="chart__grid">
        <template v-for="tick in scale" :key="tick">
          <line :x1="plot.left" :x2="plot.left + inner.width" :y1="y(tick)" :y2="y(tick)" />
          <text :x="plot.left - 6" :y="y(tick)" dy="0.32em" text-anchor="end">{{ format(tick) }}</text>
        </template>
      </g>
      <g v-for="line in lines" :key="line.key">
        <polyline v-for="(points, index) in line.runs" :key="index" :points="points" class="chart__line" :style="{ stroke: line.colour }" />
        <template v-if="line.last">
          <circle :cx="line.last.x" :cy="line.last.y" r="4" class="chart__marker" :style="{ fill: line.colour }" />
          <text v-if="series.length <= 4" class="chart__direct" :x="line.last.x + 8" :y="line.last.y" dy="0.32em">{{ line.label }}</text>
        </template>
      </g>
      <g v-for="(category, index) in categories" :key="category">
        <text v-if="shown.has(index)" class="chart__x" :x="x(index)" :y="plot.height - 6" text-anchor="middle">{{ category }}</text>
        <rect class="chart__hit" :x="x(index) - step / 2" :y="plot.top" :width="Math.max(step, 6)" :height="bottom - plot.top" tabindex="0"
          :aria-label="tipLabel(content(index))" v-on="tipHandlers(() => content(index))" />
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
            <td v-for="each in series" :key="each.key" class="num">{{ each.values[index] === null ? '-' : format(each.values[index]!) }}</td>
          </tr>
        </tbody>
      </table>
    </details>
  </figure>
</template>

<style scoped src="./chart.css"></style>
