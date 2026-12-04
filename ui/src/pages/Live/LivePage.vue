<script setup lang="ts">
// Live (design B43, docs/mockups/live.html): the figures, every open run and the runs that ended
// today. Every figure shown as a number is the server's live object runFigures (docs/ui.md): one
// subscription, each push one consistent snapshot, nothing counted here. The open runs and the
// runs that ended today are live subscriptions of the runs list: each starts with one snapshot per
// page and then takes diffs; the sparklines draw the shape of the day from the newest page of
// ended runs (runs/figures.ts).
// The only timers are the clock that redraws the elapsed times and the deadline at midnight,
// which moves the day's filter; neither fetches.
import { describeError } from '@/errors'
import { computed, onScopeDispose, ref } from 'vue'
import { live } from '@/api/api'
import type { RunsFilter } from '@/api/filters'
import { useLive, useLiveConnection, useLiveList } from '@/api/vue'
import { useNow } from '@/clock'
import Sparkline from '@/charts/Sparkline.vue'
import StatTile from '@/charts/StatTile.vue'
import type { TipContent } from '@/charts/tip'
import VerdictBar from '@/charts/VerdictBar.vue'
import { daySeries } from '@/runs/figures'
import { useOpenRuns } from '@/runs/openRuns'
import { replaceSockets } from '@/socket'
import { formatClock, startOfDay, startOfNextDay } from '@/runs/time'
import Banner from '@/ui/Banner/Banner.vue'
import Button from '@/ui/Button/Button.vue'
import EmptyState from '@/ui/EmptyState/EmptyState.vue'
import Page from '@/ui/Page/Page.vue'
import Skeleton from '@/ui/Skeleton/Skeleton.vue'
import RunRow from './RunRow.vue'

/** At most this many runs per list; the server's page limit. */
const limit = 100
const shownEnded = 15

const now = useNow()
const dayStart = ref(startOfDay(Date.now()))
const todayFilter = (start: number): RunsFilter => ({ where: { field: 'endedAt', op: 'gte', value: new Date(start).toISOString() } })

// The open runs, oldest first, at most ten pages, each one subscription (runs/openRuns.ts); past
// the cap the page says how many it shows.
const openPages = 10
const open = useOpenRuns(useLiveConnection(), limit, openPages, replaceSockets)
const openTotal = computed(() => open.total.value ?? open.items.value.length)
const openNewestFirst = computed(() => [...open.items.value].reverse())
const ended = useLiveList(live.runs, { filter: todayFilter(dayStart.value), sort: ['-endedAt'], limit })
const figuresRead = useLive(live.runFigures, {})
const figures = computed(() => figuresRead.data.value)

// The deadline at the next midnight moves the day (design B1: a timer is a deadline, never a
// poll); the next midnight comes from the calendar, so a day of 23 or 25 hours ends on time.
// The figures' day is the server's (TIME_ZONE); its push at midnight moves them.
let midnight: ReturnType<typeof setTimeout> | undefined
function scheduleMidnight(): void {
  midnight = setTimeout(() => {
    dayStart.value = startOfDay(Date.now())
    ended.filter.value = todayFilter(dayStart.value)
    scheduleMidnight()
  }, Math.max(1000, startOfNextDay(Date.now()) - Date.now() + 1000))
}
scheduleMidnight()
onScopeDispose(() => clearTimeout(midnight))

const series = computed(() => daySeries(ended.items.value, dayStart.value, now.value))
const endedTotal = computed(() => ended.total.value ?? ended.items.value.length)
/** The sparklines draw the newest `limit` ended runs; past that they say so. */
const cut = computed(() => endedTotal.value > ended.items.value.length)
const drawn = computed(() => (cut.value ? `newest ${ended.items.value.length} of ${endedTotal.value} today` : 'today'))

/** The figures' period: the server's day, with its zone when it is not the browser's. */
const browserZone = Intl.DateTimeFormat().resolvedOptions().timeZone
const today = computed(() => {
  const zone = figures.value?.timeZone
  return zone === undefined || zone === browserZone ? 'today' : `today, ${zone}`
})
const verdictCounts = computed(() => ({ green: figures.value?.green ?? 0, red: figures.value?.red ?? 0, errored: figures.value?.errored ?? 0 }))
const verdictsToday = computed(() => verdictCounts.value.green + verdictCounts.value.red + verdictCounts.value.errored)
const clockOrDash = (milliseconds: number | null | undefined): string => (milliseconds === null || milliseconds === undefined ? '-' : formatClock(milliseconds))
/** What the figures' durations stand on: rebuilt from the record, or a sample past the server's capacity. */
const durationsNote = computed(() => {
  if (figures.value?.rebuilding === true) return 'being rebuilt, possibly behind'
  if (figures.value?.truncated === true) return 'partial: past the server\'s sample capacity'
  return undefined
})

const error = computed(() => open.error.value ?? ended.error.value ?? figuresRead.error.value)
const loading = computed(() => open.loading.value || ended.loading.value || figuresRead.loading.value)

function verdictTip(index: number): TipContent {
  const verdict = series.value.verdicts[index]
  if (verdict === undefined) return { title: '' }
  return { title: `${verdict.run.project} · ${verdict.run.recipe}`, rows: [['time to verdict', formatClock(verdict.milliseconds)], ['verdict', verdict.run.verdict ?? '-']] }
}
const plural = (count: number, word: string): string => `${count} ${word}${count === 1 ? '' : 's'}`
function retry(): void {
  for (const read of [open, ended, figuresRead]) read.retry()
}
</script>

<template>
  <Page width="full" data-page="live" class="live">
    <Banner v-if="error" variant="danger">
      The live runs could not be read ({{ describeError(error) }}).
      <template #action><Button size="sm" @click="retry">Retry</Button></template>
    </Banner>

    <section class="kpis" aria-label="Figures">
      <StatTile label="Active runs" period="now" :value="loading || !figures ? undefined : String(figures.running + figures.waiting)"
        :foot="`${figures?.running ?? 0} running · ${figures?.waiting ?? 0} waiting for push`" />
      <StatTile label="Queued runs" period="now" :value="loading || !figures ? undefined : String(figures.queued)"
        :foot="`${figures?.slotsInUse ?? 0} of ${figures?.slotsTotal ?? 0} slots in use · median wait ${clockOrDash(figures?.queueWaitMedianMs)} (last hour)`" />
      <StatTile label="Time to verdict" :period="`median, ${today}`" :value="loading || !figures ? undefined : clockOrDash(figures.timeToVerdictMedianMs)"
        :foot="durationsNote ?? `90th percentile ${clockOrDash(figures?.timeToVerdictPercentile90Ms)} · of ${plural(verdictsToday, 'verdict')}`">
        <Sparkline :values="series.verdicts.map((verdict) => verdict.milliseconds)" label="Time to verdict of today's latest runs, oldest first"
          :describe="(index) => verdictTip(index)" />
      </StatTile>
      <StatTile label="Verdicts" :period="today" :value="loading || !figures ? undefined : String(verdictsToday)"
        :foot="`${verdictCounts.green} green · ${verdictCounts.red} red · ${verdictCounts.errored} errored${figures && figures.savedSeconds > 0 ? ` · ${formatClock(figures.savedSeconds * 1000)} saved from the record` : ''}`">
        <Sparkline :values="series.endedPerHour" :label="`Runs ended per hour, ${drawn}`"
          :describe="(index) => ({ title: series.hourLabels[index] ?? '', rows: [['ended', String(series.endedPerHour[index])]] })" />
      </StatTile>
    </section>

    <section class="cols">
      <section class="card" aria-labelledby="live-runs">
        <div class="head">
          <h2 id="live-runs">Live runs</h2>
          <div class="legend" aria-label="Stages">
            <span><i class="sw sw--waiting" />waiting for push</span><span><i class="sw sw--queued" />queued</span><span><i class="sw sw--running" />running</span>
            <span><i class="sw sw--current" />stage now</span>
          </div>
        </div>
        <Skeleton v-if="open.loading.value && !open.error.value" :lines="3" />
        <EmptyState v-else-if="open.items.value.length === 0 && !open.error.value" icon="play" title="No open run"
          description="A run shows here the moment it is requested: builder run, or requestRun over the API." />
        <div v-else class="runs">
          <p v-if="openTotal > open.items.value.length" class="sub cut-notice">Showing the {{ open.items.value.length }} oldest of {{ openTotal }} open runs.</p>
          <RunRow v-for="run in openNewestFirst" :key="run.id" :run="run" :now="now" />
        </div>
      </section>

      <section class="card" aria-labelledby="today">
        <div class="head"><h2 id="today">Today</h2><span class="sub num">{{ plural(endedTotal, 'run') }} ended</span></div>
        <div class="big num">{{ clockOrDash(figures?.timeToVerdictMedianMs) }}<small>median time to verdict</small></div>
        <VerdictBar :counts="verdictCounts" />
        <p v-if="durationsNote" class="sub cut">The durations are {{ durationsNote }}.</p>
      </section>
    </section>

    <section class="card" aria-labelledby="ended">
      <div class="head"><h2 id="ended">Ended today</h2><span class="sub">the latest end first</span></div>
      <Skeleton v-if="ended.loading.value && !ended.error.value" :lines="2" />
      <EmptyState v-else-if="ended.items.value.length === 0" icon="clock" title="No run ended today" />
      <div v-else class="runs">
        <RunRow v-for="run in ended.items.value.slice(0, shownEnded)" :key="run.id" :run="run" :now="now" compact />
        <p v-if="endedTotal > shownEnded" class="sub">and {{ endedTotal - shownEnded }} more today</p>
      </div>
    </section>
  </Page>
</template>

<style scoped>
.live { max-width: 105rem; }
.kpis { display: grid; grid-template-columns: repeat(4, minmax(0, 1fr)); gap: var(--ui-space-4); }
.cols { display: grid; grid-template-columns: minmax(0, 2.15fr) minmax(0, 1fr); gap: var(--ui-space-4); align-items: start; }
.card { min-width: 0; padding: var(--ui-space-4) var(--ui-space-5); border: var(--ui-border-width) solid var(--ui-border); border-radius: var(--ui-radius-card); background: var(--ui-surface); }
.head { display: flex; align-items: baseline; justify-content: space-between; gap: var(--ui-space-3); margin-bottom: var(--ui-space-4); }
h2 { font-size: var(--ui-text-sm); font-weight: var(--ui-weight-semibold); }
.sub { color: var(--ui-muted); font-size: var(--ui-text-xs); }
.cut { margin-top: var(--ui-space-3); }
.cut-notice { margin-bottom: var(--ui-space-3); }
.legend { display: flex; flex-wrap: wrap; gap: 6px 16px; color: var(--ui-muted); font-size: var(--ui-text-xs); }
.legend span { display: inline-flex; align-items: center; gap: 6px; }
.sw { width: 10px; height: 10px; border-radius: 2.5px; flex: none; }
.sw--waiting { background: var(--chart-s5); }
.sw--queued { background: var(--chart-neutral); }
.sw--running { background: var(--chart-s1); }
.sw--current { background: var(--chart-s1) repeating-linear-gradient(-45deg, transparent 0 3px, color-mix(in srgb, var(--ui-surface) 45%, transparent) 3px 5px); }
.big { font-size: var(--ui-text-2xl); font-weight: var(--ui-weight-semibold); letter-spacing: -0.02em; line-height: 1.1; }
.big small { margin-inline-start: var(--ui-space-2); color: var(--ui-muted); font-size: var(--ui-text-sm); font-weight: var(--ui-weight-normal); letter-spacing: 0; }
@media (max-width: 78rem) {
  .kpis { grid-template-columns: repeat(2, minmax(0, 1fr)); }
  .cols { grid-template-columns: minmax(0, 1fr); }
}
</style>
