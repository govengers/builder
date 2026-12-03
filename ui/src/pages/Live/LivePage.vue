<script setup lang="ts">
// Live (design B43, docs/mockups/live.html): the figures, every open run and the runs that ended
// today, from two live subscriptions of the runs list: each starts with one snapshot per page and
// then takes diffs; the figures are computed from them on the client, no request per row or
// figure. The day's figures cover the newest `limit` ended runs and say so past that, until W7's
// server-side rollups exist.
// The only timers are the clock that redraws the elapsed times and the deadline at midnight,
// which moves the day's filter; neither fetches.
import { computed, onScopeDispose, ref, watch } from 'vue'
import { live } from '@/api/api'
import type { RunsFilter } from '@/api/filters'
import { useLiveList } from '@/api/vue'
import { useNow } from '@/clock'
import Sparkline from '@/charts/Sparkline.vue'
import StatTile from '@/charts/StatTile.vue'
import type { TipContent } from '@/charts/tip'
import VerdictBar from '@/charts/VerdictBar.vue'
import { dayFigures } from '@/runs/figures'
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

// The open runs, oldest first, at most `openPages` pages of the live list: each page is one of the
// engine's subscriptions, which are bounded per socket. The figures of now come from a count of
// each state (a list of one row and its total), so they stay exact for any number of open runs;
// past the cap the page says how many it shows. W7's rollups replace this.
const openPages = 10
const open = useLiveList(live.runs, { filter: { where: { field: 'state', op: 'in', value: ['waiting', 'queued', 'running'] } }, sort: ['createdAt'], limit, mode: 'cursor' })
watch([open.hasMore, () => open.items.value.length], ([more, loaded]) => {
  if (more && loaded < openPages * limit) open.loadMore()
}, { immediate: true })
const counted = (state: 'waiting' | 'queued' | 'running') => useLiveList(live.runs, { filter: { where: { field: 'state', op: 'eq', value: state } }, sort: ['createdAt'], limit: 1 })
const running = counted('running')
const waiting = counted('waiting')
const queued = counted('queued') // its one row is the queued run that waits longest
const openTotal = computed(() => open.total.value ?? open.items.value.length)
const openNewestFirst = computed(() => [...open.items.value].reverse())
const longestQueued = computed(() => {
  const oldest = queued.items.value[0]
  return oldest === undefined ? undefined : Math.max(0, now.value - Date.parse(oldest.queuedAt ?? oldest.createdAt))
})
const ended = useLiveList(live.runs, { filter: todayFilter(dayStart.value), sort: ['-endedAt'], limit })

// The deadline at the next midnight moves the day (design B1: a timer is a deadline, never a
// poll); the next midnight comes from the calendar, so a day of 23 or 25 hours ends on time.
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

const figures = computed(() => dayFigures(ended.items.value, dayStart.value, now.value))
const endedTotal = computed(() => ended.total.value ?? ended.items.value.length)
/** The day's figures come from the newest `limit` ended runs; past that they say so. */
const cut = computed(() => endedTotal.value > ended.items.value.length)
const covered = computed(() => (cut.value ? `newest ${ended.items.value.length} of ${endedTotal.value} today` : 'today'))

const error = computed(() => open.error.value ?? ended.error.value ?? running.error.value ?? waiting.error.value ?? queued.error.value)
const loading = computed(() => open.loading.value || ended.loading.value || running.loading.value || waiting.loading.value || queued.loading.value)

function verdictTip(index: number): TipContent {
  const verdict = figures.value.verdicts[index]
  if (verdict === undefined) return { title: '' }
  return { title: `${verdict.run.project} · ${verdict.run.recipe}`, rows: [['time to verdict', formatClock(verdict.milliseconds)], ['verdict', verdict.run.verdict ?? '-']] }
}
const plural = (count: number, word: string): string => `${count} ${word}${count === 1 ? '' : 's'}`
function retry(): void {
  for (const list of [open, ended, running, waiting, queued]) list.retry()
}
</script>

<template>
  <Page width="full" data-page="live" class="live">
    <Banner v-if="error" variant="danger">
      The live runs could not be read ({{ error.message }}).
      <template #action><Button size="sm" @click="retry">Retry</Button></template>
    </Banner>

    <section class="kpis" aria-label="Figures">
      <StatTile label="Active runs" period="now" :value="loading ? undefined : String((running.total.value ?? 0) + (waiting.total.value ?? 0))"
        :foot="`${running.total.value ?? 0} running · ${waiting.total.value ?? 0} waiting for push`" />
      <StatTile label="Queued runs" period="now" :value="loading ? undefined : String(queued.total.value ?? 0)"
        :foot="longestQueued === undefined ? 'nothing waits for a sandbox' : `longest wait ${formatClock(longestQueued)}`" />
      <StatTile label="Time to verdict" :period="`median, ${covered}`" :value="loading ? undefined : figures.medianToVerdict === undefined ? '-' : formatClock(figures.medianToVerdict)"
        :foot="`of ${plural(figures.finished, 'finished run')}`">
        <Sparkline :values="figures.verdicts.map((verdict) => verdict.milliseconds)" label="Time to verdict of today's latest runs, oldest first"
          :describe="(index) => verdictTip(index)" />
      </StatTile>
      <StatTile label="Runs ended" period="today" :value="loading ? undefined : String(endedTotal)"
        :foot="`${cut ? `newest ${ended.items.value.length}: ` : ''}${figures.byStatus.green} green · ${figures.byStatus.red} red · ${figures.byStatus.errored} errored`">
        <Sparkline :values="figures.endedPerHour" :label="`Runs ended per hour, ${covered}`"
          :describe="(index) => ({ title: figures.hourLabels[index] ?? '', rows: [['ended', String(figures.endedPerHour[index])]] })" />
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
        <EmptyState v-else-if="open.items.value.length === 0" icon="play" title="No open run"
          description="A run shows here the moment it is requested: builder run, or requestRun over the API." />
        <div v-else class="runs">
          <p v-if="openTotal > open.items.value.length" class="sub cut-notice">Showing the {{ open.items.value.length }} oldest of {{ openTotal }} open runs.</p>
          <RunRow v-for="run in openNewestFirst" :key="run.id" :run="run" :now="now" />
        </div>
      </section>

      <section class="card" aria-labelledby="today">
        <div class="head"><h2 id="today">Today</h2><span class="sub num">{{ plural(endedTotal, 'run') }} ended</span></div>
        <div class="big num">{{ figures.medianToVerdict === undefined ? '-' : formatClock(figures.medianToVerdict) }}<small>median time to verdict</small></div>
        <VerdictBar :counts="figures.byStatus" />
        <p v-if="cut" class="sub cut">The median and the shares are of the newest {{ ended.items.value.length }} of {{ endedTotal }} runs ended today.</p>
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
