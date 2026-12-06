<script setup lang="ts">
// Insights (design B118): where the runs' time goes and how they end, over the last weeks, from the
// rollups the server keeps of the fact records; one live read (insights), pushed when a batch of
// facts was rolled up, never per run. The page groups the stages for one chart and names the
// numbers; it adds up nothing itself. Every chart has a legend and a table view (docs/ui.md).
import { computed, ref, watch } from 'vue'
import { live } from '@/api/api'
import type { InsightsTotal } from '@/api/types'
import { useLive, useLiveList } from '@/api/vue'
import StackedBars from '@/charts/StackedBars.vue'
import StatTile from '@/charts/StatTile.vue'
import TrendLines from '@/charts/TrendLines.vue'
import { durationTick, type Series } from '@/charts/chart'
import { formatCalendarDay } from '@/datetime'
import { describeError } from '@/errors'
import { formatClock } from '@/runs/time'
import Banner from '@/ui/Banner/Banner.vue'
import Button from '@/ui/Button/Button.vue'
import Field from '@/ui/Field/Field.vue'
import Input from '@/ui/Input/Input.vue'
import Page from '@/ui/Page/Page.vue'
import PageHeader from '@/ui/PageHeader/PageHeader.vue'
import Select from '@/ui/Select/Select.vue'
import Skeleton from '@/ui/Skeleton/Skeleton.vue'
import { meanLoop, periodOf, share, stageGroups, timeByGroup } from './insights'

const weeks = ref(8)
const weekOptions = [4, 8, 13, 26].map((count) => ({ value: count, label: `${count} weeks` }))

// The scope is searched, not listed: the field suggests the projects whose name starts with what
// it holds (the first 20 by name), and a change of it (a suggestion taken, Enter, the field left)
// narrows the page to the project of exactly that name, in lower case as names are; empty is
// every project.
const scopeText = ref('')
const chosen = ref('')
const suggestions = useLiveList(live.projects, { sort: ['name'], limit: 20 })
watch(scopeText, (text) => {
  const prefix = text.trim().toLowerCase()
  suggestions.filter.value = prefix === '' ? {} : { where: { field: 'name', op: 'startsWith', value: prefix } }
})
const project = ref('')
watch([chosen, suggestions.items], () => {
  const name = chosen.value.trim().toLowerCase()
  if (name === '' || suggestions.items.value.some((each) => each.name === name)) project.value = name
})
const unknownScope = computed(() => chosen.value.trim().toLowerCase() !== project.value && !suggestions.stale.value)
const read = useLive(live.insights, () => ({ ...(project.value === '' ? {} : { project: project.value }), weeks: weeks.value }))

const insights = computed(() => read.data.value)
// The figures shown are those of the answer, which a changed filter's next answer replaces: until
// it arrives, the page names the scope and weeks of the request the answer is for and says it is
// updating. An answer only ever comes for the current request (useLive drops a replaced one's), so
// the request at an answer's arrival is the one it answers; a project may well be named "all".
const answered = ref({ project: '', weeks: weeks.value })
watch(() => read.data.value, () => {
  answered.value = { project: project.value, weeks: weeks.value }
})
const answeredScope = computed(() => (answered.value.project === '' ? 'Every project' : answered.value.project))
const answeredWeeks = computed(() => answered.value.weeks)
const updating = computed(() => insights.value !== undefined && read.stale.value)
const weekRows = computed(() => insights.value?.weeks ?? [])
const dayRows = computed(() => insights.value?.days ?? [])
const weekLabels = computed(() => weekRows.value.map((week) => formatCalendarDay(week.day, false)))
const dayLabels = computed(() => dayRows.value.map((day) => formatCalendarDay(day.day, false)))
const period = computed(() => (insights.value === undefined ? undefined : periodOf(insights.value)))

const perWeek = (pick: (week: InsightsTotal) => number): number[] => weekRows.value.map(pick)
const timeSeries = computed<Series[]>(() => stageGroups.map((group) => ({
  key: group.key, label: group.label, colour: group.colour, values: weekRows.value.map((week) => timeByGroup(week)[group.key]),
})))
const verdictSeries = computed<Series[]>(() => [
  { key: 'green', label: 'Green', colour: 'var(--chart-good)', values: perWeek((week) => week.green) },
  { key: 'red', label: 'Red', colour: 'var(--chart-critical)', values: perWeek((week) => week.red) },
  { key: 'errored', label: 'Errored', colour: 'var(--chart-serious)', values: perWeek((week) => week.errored) },
])
const verdictTimeSeries = computed<Series[]>(() => [
  { key: 'median', label: 'Median', colour: 'var(--chart-s1)', values: dayRows.value.map((day) => day.timeToVerdictMedianMs) },
  { key: 'p90', label: '90th percentile', colour: 'var(--chart-s2)', values: dayRows.value.map((day) => day.timeToVerdictPercentile90Ms) },
])
const loopSeries = computed<Series[]>(() => [
  { key: 'fixed', label: 'Fix loops', colour: 'var(--chart-s1)', values: perWeek((week) => week.fixLoops) },
  { key: 'abandoned', label: 'Abandoned (open 14 days)', colour: 'var(--chart-s2)', values: perWeek((week) => week.abandonedLoops) },
])
const savedSeries = computed<Series[]>(() => [
  { key: 'saved', label: 'Saved by replay', colour: 'var(--chart-s3)', values: perWeek((week) => week.savedSeconds * 1000) },
])

const count = (value: number): string => String(Math.round(value))
const clock = (milliseconds: number): string => formatClock(milliseconds)
const durationScale = (milliseconds: number, step: number): string => durationTick(milliseconds, step, formatClock)
const percent = (value: number | undefined): string => (value === undefined ? '-' : `${value} %`)
const loopFoot = (fixLoops: number, seconds: number, abandoned: number): string => {
  const mean = meanLoop(fixLoops, seconds)
  return `${mean === undefined ? 'none ended' : `mean ${clock(mean)}`} · ${abandoned} abandoned`
}
</script>

<template>
  <Page width="full" data-page="insights" class="insights">
    <PageHeader title="Insights" subtitle="Where the runs' time goes and how they end, week by week, from the fact records.">
      <template #actions>
        <Field label="Scope" hide-label>
          <Input v-model="scopeText" type="search" name="project" size="sm" placeholder="Every project" list="insights-projects" autocomplete="off"
            @change="chosen = scopeText" />
        </Field>
        <datalist id="insights-projects">
          <option v-for="each in suggestions.items.value" :key="each.id" :value="each.name" />
        </datalist>
        <Field label="Weeks" hide-label><Select v-model="weeks" :options="weekOptions" name="weeks" size="sm" /></Field>
      </template>
    </PageHeader>
    <p class="note" data-note="counted">
      Counts the runs that ended: a cancelled run is not counted, and a replayed run counts in the verdicts and the time saved,
      never in the time of the stages, since it executed nothing. An agent's run counts its execution on the agent in one span until
      the agent records its own stages.<template v-if="insights"> Days of {{ insights.timeZone }}.</template>
    </p>
    <p class="note scope-status" role="status" data-note="unknown-scope"><template v-if="unknownScope">No project is named “{{ chosen.trim() }}”; the page still shows {{ answeredScope }}.</template></p>
    <Banner v-if="read.error.value" variant="danger">
      The insights could not be read ({{ describeError(read.error.value) }}).
      <template #action><Button size="sm" @click="read.retry()">Retry</Button></template>
    </Banner>
    <Skeleton v-else-if="read.loading.value" :lines="6" />
    <template v-else-if="insights && period">
      <p class="answered" role="status" data-note="answered">
        {{ answeredScope }} · {{ answeredWeeks }} weeks<template v-if="updating"> · updating to the new choice…</template>
      </p>
      <div class="figures" :class="{ 'figures--updating': updating }" :aria-busy="updating">
        <section class="tiles" aria-label="The period">
          <StatTile label="Runs ended" :period="`${answeredWeeks} weeks`" :value="count(period.runs)"
            :foot="`${period.green} green · ${period.red} red · ${period.errored} errored`" />
          <StatTile label="Green" :period="`${answeredWeeks} weeks`" :value="percent(share(period.green, period.runs))" :foot="`of ${period.runs} runs`" />
          <StatTile label="Fix loops" :period="`${answeredWeeks} weeks`" :value="count(period.fixLoops)"
            :foot="loopFoot(period.fixLoops, period.fixLoopSeconds, period.abandonedLoops)" />
          <StatTile label="Saved by replay" :period="`${answeredWeeks} weeks`" :value="clock(period.savedSeconds * 1000)"
            :foot="`${period.replayed} runs answered from the record`" :good="period.replayed > 0" />
        </section>
        <section class="card wide" aria-labelledby="time">
          <h2 id="time">Where the time goes</h2>
          <p class="sub">The time the executed runs spent in each group of stages, added up per week (Monday first).</p>
          <StackedBars label="Time of the executed runs by group of stages, per week" :categories="weekLabels" :series="timeSeries" :format="clock"
            :tick-format="durationScale" durations :width="1280" />
        </section>
        <div class="grid">
          <section class="card" aria-labelledby="verdicts">
            <h2 id="verdicts">Verdicts</h2>
            <p class="sub">Runs that ended, per week.</p>
            <StackedBars label="Runs that ended by verdict, per week" :categories="weekLabels" :series="verdictSeries" :format="count" whole />
          </section>
          <section class="card" aria-labelledby="to-verdict">
            <h2 id="to-verdict">Time to verdict</h2>
            <p class="sub">From the request to the verdict, per day; a day without runs leaves a gap.</p>
            <TrendLines label="Time to verdict per day, median and 90th percentile" :categories="dayLabels" :series="verdictTimeSeries" :format="clock"
              :tick-format="durationScale" durations />
          </section>
          <section class="card" aria-labelledby="loops">
            <h2 id="loops">Fix loops</h2>
            <p class="sub">From a recipe's first failure after a green run to its next green, ended within 14 days; open longer, abandoned.</p>
            <StackedBars label="Fix loops ended and loops abandoned, per week" :categories="weekLabels" :series="loopSeries" :format="count" whole />
          </section>
          <section class="card" aria-labelledby="saved">
            <h2 id="saved">Saved by replay</h2>
            <p class="sub">The execution time of the runs that answered others from the record, per week.</p>
            <StackedBars label="Time saved by replay, per week" :categories="weekLabels" :series="savedSeries" :format="clock" :tick-format="durationScale" durations />
          </section>
        </div>
      </div>
    </template>
  </Page>
</template>

<style scoped>
.insights { max-width: 105rem; }
.note { color: var(--ui-muted); font-size: var(--ui-text-sm); }
.tiles { display: grid; grid-template-columns: repeat(4, minmax(0, 1fr)); gap: var(--ui-space-4); }
.grid { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: var(--ui-space-4); }
.figures { display: grid; gap: var(--ui-space-4); }
/* while a changed choice loads only the marks dim: text keeps its contrast, the tables' included */
.figures :deep(.chart__plot path), .figures :deep(.chart__line), .figures :deep(.chart__marker) { transition: opacity 0.15s; }
.figures--updating :deep(.chart__plot path), .figures--updating :deep(.chart__line), .figures--updating :deep(.chart__marker) { opacity: 0.45; }
/* the live region is always there, so a message filled in is announced; empty, it takes no room */
.scope-status:empty { position: absolute; width: 1px; height: 1px; overflow: hidden; clip-path: inset(50%); }
.answered { color: var(--ui-muted); font-size: var(--ui-text-xs); }
.card { display: grid; align-content: start; gap: var(--ui-space-2); min-width: 0; padding: var(--ui-space-4) var(--ui-space-5); border: var(--ui-border-width) solid var(--ui-border); border-radius: var(--ui-radius-card); background: var(--ui-surface); }
h2 { font-size: var(--ui-text-sm); font-weight: var(--ui-weight-semibold); }
.sub { color: var(--ui-muted); font-size: var(--ui-text-xs); }
@media (max-width: 78rem) {
  .tiles { grid-template-columns: repeat(2, minmax(0, 1fr)); }
  .grid { grid-template-columns: minmax(0, 1fr); }
}
</style>
