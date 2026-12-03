<script setup lang="ts">
// Live (design B43, docs/mockups/live.html): the figures, every open run and the runs that ended
// today, from two live subscriptions of the runs list: each starts with one snapshot and then
// takes diffs; the figures are computed from them on the client, no request per row or figure.
// The only timers are the clock that redraws the elapsed times and the deadline at midnight,
// which moves the day's filter; neither fetches.
import { computed, onScopeDispose, ref } from 'vue'
import { live } from '@/api/api'
import type { RunsFilter } from '@/api/filters'
import { useLiveList } from '@/api/vue'
import { useNow } from '@/clock'
import Sparkline from '@/charts/Sparkline.vue'
import StatTile from '@/charts/StatTile.vue'
import type { TipContent } from '@/charts/tip'
import VerdictBar from '@/charts/VerdictBar.vue'
import { liveFigures } from '@/runs/figures'
import { endedAt, formatClock, startOfDay } from '@/runs/time'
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
const todayFilter = (start: number): RunsFilter => {
  const since = new Date(start).toISOString()
  return {
    where: {
      or: [
        { field: 'finishedAt', op: 'gte', value: since },
        { and: [{ field: 'state', op: 'eq', value: 'cancelled' }, { field: 'createdAt', op: 'gte', value: since }] },
      ],
    },
  }
}

const open = useLiveList(live.runs, { filter: { where: { field: 'state', op: 'in', value: ['waiting', 'queued', 'running'] } }, sort: ['-createdAt'], limit })
const ended = useLiveList(live.runs, { filter: todayFilter(dayStart.value), sort: ['-createdAt'], limit })

// The deadline at the next midnight moves the day (design B1: a timer is a deadline, never a poll).
let midnight: ReturnType<typeof setTimeout> | undefined
function scheduleMidnight(): void {
  midnight = setTimeout(() => {
    dayStart.value = startOfDay(Date.now())
    ended.filter.value = todayFilter(dayStart.value)
    scheduleMidnight()
  }, dayStart.value + 86_400_000 - Date.now() + 1000)
}
scheduleMidnight()
onScopeDispose(() => clearTimeout(midnight))

const figures = computed(() => liveFigures(open.items.value, ended.items.value, dayStart.value, now.value))
const endedNewestFirst = computed(() => [...ended.items.value].sort((a, b) => Date.parse(endedAt(b) ?? b.createdAt) - Date.parse(endedAt(a) ?? a.createdAt)))
const cut = computed(() => (ended.total.value ?? 0) > ended.items.value.length)
const error = computed(() => open.error.value ?? ended.error.value)
const loading = computed(() => open.loading.value || ended.loading.value)

function verdictTip(index: number): TipContent {
  const verdict = figures.value.verdicts[index]
  if (verdict === undefined) return { title: '' }
  return { title: `${verdict.run.project} · ${verdict.run.recipe}`, rows: [['time to verdict', formatClock(verdict.milliseconds)], ['verdict', verdict.run.verdict ?? '-']] }
}
const hour = (index: number): string => `${String(index).padStart(2, '0')}:00 to ${String(index + 1).padStart(2, '0')}:00`
const plural = (count: number, word: string): string => `${count} ${word}${count === 1 ? '' : 's'}`
function retry(): void {
  open.retry()
  ended.retry()
}
</script>

<template>
  <Page width="full" data-page="live" class="live">
    <Banner v-if="error" variant="danger">
      The live runs could not be read ({{ error.message }}).
      <template #action><Button size="sm" @click="retry">Retry</Button></template>
    </Banner>

    <section class="kpis" aria-label="Figures">
      <StatTile label="Active runs" period="now" :value="loading ? undefined : String(figures.running + figures.waiting)"
        :foot="`${figures.running} running · ${figures.waiting} waiting for push`" />
      <StatTile label="Queued runs" period="now" :value="loading ? undefined : String(figures.queued)"
        :foot="figures.longestQueued === undefined ? 'nothing waits for a sandbox' : `longest wait ${formatClock(figures.longestQueued)}`" />
      <StatTile label="Time to verdict" period="median, today" :value="loading ? undefined : figures.medianToVerdict === undefined ? '-' : formatClock(figures.medianToVerdict)"
        :foot="`of ${plural(figures.finished, 'finished run')}`">
        <Sparkline :values="figures.verdicts.map((verdict) => verdict.milliseconds)" label="Time to verdict of today's latest runs, oldest first"
          :describe="(index) => verdictTip(index)" />
      </StatTile>
      <StatTile label="Runs ended" period="today" :value="loading ? undefined : String(ended.total.value ?? ended.items.value.length)"
        :foot="`${figures.byStatus.green} green · ${figures.byStatus.red} red · ${figures.byStatus.errored} errored`">
        <Sparkline :values="figures.endedPerHour" label="Runs ended per hour of today"
          :describe="(index) => ({ title: hour(index), rows: [['ended', String(figures.endedPerHour[index])]] })" />
      </StatTile>
    </section>

    <section class="cols">
      <div class="card" aria-labelledby="live-runs">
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
          <RunRow v-for="run in open.items.value" :key="run.id" :run="run" :now="now" />
        </div>
      </div>

      <div class="card" aria-labelledby="today">
        <div class="head"><h2 id="today">Today</h2><span class="sub num">{{ plural(ended.total.value ?? ended.items.value.length, 'run') }} ended</span></div>
        <div class="big num">{{ figures.medianToVerdict === undefined ? '-' : formatClock(figures.medianToVerdict) }}<small>median time to verdict</small></div>
        <VerdictBar :counts="figures.byStatus" />
        <p v-if="cut" class="sub cut">Figures of the newest {{ ended.items.value.length }} of {{ ended.total.value }} runs.</p>
      </div>
    </section>

    <section class="card" aria-labelledby="ended">
      <div class="head"><h2 id="ended">Ended today</h2><span class="sub">newest first</span></div>
      <Skeleton v-if="ended.loading.value && !ended.error.value" :lines="2" />
      <EmptyState v-else-if="ended.items.value.length === 0" icon="clock" title="No run ended today" />
      <div v-else class="runs">
        <RunRow v-for="run in endedNewestFirst.slice(0, shownEnded)" :key="run.id" :run="run" :now="now" compact />
        <p v-if="endedNewestFirst.length > shownEnded" class="sub">and {{ endedNewestFirst.length - shownEnded }} more today</p>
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
