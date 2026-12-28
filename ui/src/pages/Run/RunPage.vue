<script setup lang="ts">
// One run (design B43, B62, B63, B72): its status and verdict, what judged it (recipe, image,
// digest), what it judged (commit, tree), every time it reached with the span since the one
// before, and its live log. A live read of the run: a state change arrives as a push. Cancel is
// offered to its requester and to an admin while the run is open.
import { describeError, isPaused, pausedSentence } from '@/errors'
import { computed, ref } from 'vue'
import { RouterLink } from 'vue-router'
import { calls, live } from '@/api/api'
import { ApiError } from '@/api/runtime'
import { useLive, useLivePair } from '@/api/vue'
import { useNow } from '@/clock'
import StatusBadge from '@/charts/StatusBadge.vue'
import StageBar from '@/charts/StageBar.vue'
import LogView from '@/log/LogView.vue'
import ImagePull from '@/pages/Run/ImagePull.vue'
import NoRoom from './NoRoom.vue'
import PartsCard from '@/pages/Run/PartsCard.vue'
import UnitsCard from '@/pages/Run/UnitsCard.vue'
import { agentLabel } from '@/runs/agent'
import type { RunItem } from '@/api/types'
import { loadFacts } from '@/runs/load'
import { partLabel } from '@/runs/parts'
import { measuredSizes, measuredStages } from '@/runs/stages'
import { isOpen, shortID, statusLabel, statusOf, verdictWord } from '@/runs/status'
import { elapsed, formatClock, timeline } from '@/runs/time'
import { identity, isAdmin } from '@/session'
import Banner from '@/ui/Banner/Banner.vue'
import Button from '@/ui/Button/Button.vue'
import Dialog from '@/ui/Dialog/Dialog.vue'
import EmptyState from '@/ui/EmptyState/EmptyState.vue'
import Icon from '@/ui/Icon/Icon.vue'
import Page from '@/ui/Page/Page.vue'
import PageHeader from '@/ui/PageHeader/PageHeader.vue'
import Skeleton from '@/ui/Skeleton/Skeleton.vue'
import { toast } from '@/ui/Toast/toast'
import { formatDateTime } from '@/datetime'

const props = defineProps<{ id: string }>()
const pair = useLivePair()
const now = useNow()
const read = useLive(live['runs.item'], () => ({ id: props.id }))
const run = computed(() => read.data.value)
const notFound = computed(() => read.error.value instanceof ApiError && (read.error.value.code === 'not_found' || read.error.value.code === 'invalid_request'))

const mayCancel = computed(() => run.value !== undefined && isOpen(run.value) && (isAdmin() || run.value.requestedBy === identity.value?.userId))
// the dialog keeps the run it was opened for, whatever the page shows when it is confirmed
const asked = ref<{ id: string; name: string }>()
const confirming = computed({ get: () => asked.value !== undefined, set: (open: boolean) => { if (!open) asked.value = undefined } })
function ask(current: RunItem): void {
  asked.value = { id: current.id, name: `${current.project} · ${current.recipe}` }
}
const cancelling = ref(false)
async function cancel(): Promise<void> {
  const target = asked.value
  if (target === undefined) return
  cancelling.value = true
  try {
    await pair.value.connection.call(calls.cancelRun, { id: target.id }, undefined)
    confirming.value = false
  } catch (error) {
    toast({ message: error instanceof ApiError && error.code === 'conflict' ? 'The run ended before the cancel arrived.' : isPaused(error) ? `The run could not be cancelled: ${pausedSentence}.` : 'The run could not be cancelled.', variant: 'danger' })
    confirming.value = false
  } finally {
    cancelling.value = false
  }
}

const facts = computed(() => {
  const current = run.value
  if (current === undefined) return []
  return [
    ['Project', current.project],
    ['Recipe', `${current.recipe} (${current.kind}, timeout ${current.timeoutSeconds} s)`],
    // a split run has no command and no sandbox of its own: its parts have
    ...(current.parts ? [] : [['Command', (current.command ?? []).join(' ')] as const]),
    ['Requested by', current.requestedByName],
    ['Commit', current.commit ?? 'not pushed yet'],
    ['Tree', current.tree ?? (current.waitingFor === 'commit' ? 'not fetched yet' : 'not pushed yet')],
    ...(!current.waitingFailure ? [] : [['Origin', `could not be fetched: ${current.waitingFailure}`] as const]),
    ['Image', current.image],
    ...(current.parts ? [] : [['Image digest', current.imageDigest ?? 'recorded when the sandbox starts'] as const]),
    ['Exit code', current.exitCode === null ? '-' : String(current.exitCode)],
    ...(current.replayed
      ? [['Answered from', `run ${current.sourceRun ? shortID(current.sourceRun) : '-'}, green for this tree${current.savedSeconds === null ? '' : `, saved ${formatClock(current.savedSeconds * 1000)}`}`] as const]
      : []),
    ...(current.fresh ? [['Fresh', 'executed whatever the record holds'] as const] : []),
    ...(current.first ? [['First', 'goes first within its project'] as const] : []),
    ...(current.last ? [['Last', 'runs only while no other work is on its way'] as const] : []),
    ...(current.filesPrunedAt === null ? [] : [['Files pruned', formatDateTime(current.filesPrunedAt)] as const]),
    ...(current.maintenanceUntil === null || current.state !== 'waiting'
      ? []
      : [['Push refused', `the repository's maintenance window refused its push; it ends by ${formatDateTime(current.maintenanceUntil)}, and the run waits past it`] as const]),
    ...(current.agentId === null ? [] : [['Agent', agentLabel(current.agentId, current.agentName)] as const]),
    ...loadFacts(current),
    ...measuredSizes(current),
    ...(current.serverVersion === null ? [] : [['Server version', current.serverVersion] as const]),
  ] as const
})
const stages = computed(() => (run.value === undefined ? undefined : measuredStages(run.value)))
const mono = new Set(['Command', 'Commit', 'Tree', 'Image', 'Image digest'])
</script>

<template>
  <Page data-page="run" width="full" class="run-page">
    <EmptyState v-if="notFound" icon="search" title="No such run" description="The run does not exist, or the link is cut.">
      <template #action><Button :to="{ name: 'live' }">Go to Live</Button></template>
    </EmptyState>
    <Banner v-else-if="read.error.value" variant="danger">
      The run could not be read ({{ describeError(read.error.value) }}).
      <template #action><Button size="sm" @click="read.retry()">Retry</Button></template>
    </Banner>
    <Skeleton v-else-if="!run" :lines="6" />
    <template v-else>
      <PageHeader :title="`${run.project} · ${run.recipe}`" :back="{ name: 'live' }" back-label="Live">
        <template #subtitle><span class="mono">{{ run.id }}</span></template>
        <template v-if="mayCancel" #actions>
          <Button variant="danger" data-action="cancelRun" @click="ask(run)">
            <template #icon><Icon name="x" /></template>Cancel run
          </Button>
        </template>
      </PageHeader>

      <section class="summary">
        <StatusBadge :status="statusOf(run)" :label="statusLabel(run)" />
        <span class="summary__clock num">{{ formatClock(elapsed(run, now)) }} <small>{{ isOpen(run) ? 'elapsed' : 'total' }}</small></span>
        <span v-if="run.verdict" class="summary__verdict">verdict <b>{{ verdictWord(run) }}</b></span>
        <span v-if="run.exitCode !== null" class="summary__verdict">exit code <b class="num">{{ run.exitCode }}</b></span>
        <p v-if="run.replayed" class="summary__text">
          Answered from the record without a sandbox:
          <RouterLink v-if="run.sourceRun" :to="{ name: 'run', params: { id: run.sourceRun } }">run {{ shortID(run.sourceRun) }}</RouterLink>
          was green for this tree<template v-if="run.savedSeconds !== null">, saving {{ formatClock(run.savedSeconds * 1000) }}</template>.
        </p>
        <p v-else-if="run.summary" class="summary__text">{{ run.summary }}</p>
        <p v-if="run.parentRun" class="summary__text summary__part" data-part-of>
          Part {{ partLabel(run) }} of the split run
          <RouterLink :to="{ name: 'run', params: { id: run.parentRun } }">{{ shortID(run.parentRun) }}</RouterLink>
        </p>
        <!-- only an admin reads the agents -->
        <ImagePull v-if="run.state === 'queued' && isAdmin()" :image="run.image" />
        <!-- a units or split run waits for agents while it is running, too -->
        <NoRoom v-if="run.state === 'queued' || (run.state === 'running' && (run.units || run.parts))" :project="run.project" />
      </section>
      <StageBar :run="run" :now="now" />
      <PartsCard v-if="run.parts" :key="run.id" :id="run.id" :declared="run.parts" :now="now" :open="isOpen(run)" />
      <UnitsCard v-if="run.units" :key="run.id" :id="run.id" :now="now" :open="isOpen(run)" :first-failure="run.firstFailure" />

      <div class="grid">
        <section class="card" aria-labelledby="facts">
          <h2 id="facts">Run {{ shortID(run.id) }}</h2>
          <dl class="facts">
            <template v-for="[label, value] in facts" :key="label">
              <dt>{{ label }}</dt><dd :class="{ mono: mono.has(label) }">{{ value }}</dd>
            </template>
          </dl>
        </section>
        <section class="card" aria-labelledby="times">
          <h2 id="times">Times</h2>
          <ol class="times">
            <li v-for="mark in timeline(run)" :key="mark.label">
              <span class="times__label">{{ mark.label }}</span>
              <time class="num" :datetime="mark.at">{{ formatDateTime(mark.at) }}</time>
              <span class="times__since num">{{ mark.since === undefined ? '' : `+${formatClock(mark.since)}` }}</span>
            </li>
          </ol>
        </section>
        <section v-if="stages && stages.stages.length > 0" class="card" aria-labelledby="stages">
          <h2 id="stages">Stages</h2>
          <ol class="times">
            <li v-for="stage in stages.stages" :key="stage.label">
              <span class="times__label">{{ stage.label }}</span><span /><span class="times__since num">{{ formatClock(stage.milliseconds) }}</span>
            </li>
            <li v-if="stages.total !== undefined" class="times__total">
              <span class="times__label">Total</span><span /><span class="times__since num">{{ formatClock(stages.total) }}</span>
            </li>
          </ol>
        </section>
      </div>

      <section class="card" aria-labelledby="log-title">
        <h2 id="log-title">Log</h2>
        <LogView :run="run.id" :state="run.state" />
      </section>

      <Dialog v-model="confirming" title="Cancel this run?" variant="danger"
        :description="`${asked?.name} stops now and gets no verdict.`">
        <template #actions>
          <Button @click="confirming = false">Keep running</Button>
          <Button variant="danger" :loading="cancelling" data-action="confirmCancelRun" @click="cancel">Cancel run</Button>
        </template>
      </Dialog>
    </template>
  </Page>
</template>

<style scoped>
.run-page { max-width: 105rem; }
.summary { display: flex; flex-wrap: wrap; align-items: center; gap: var(--ui-space-4); }
.summary__clock { font-size: var(--ui-text-xl); font-weight: var(--ui-weight-semibold); }
.summary__clock small { color: var(--ui-muted); font-size: var(--ui-text-xs); font-weight: var(--ui-weight-normal); }
.summary__verdict { color: var(--ui-muted); font-size: var(--ui-text-sm); }
.summary__verdict b { color: var(--ui-ink); }
.summary__text { flex-basis: 100%; color: var(--ui-ink-2); }
.summary__part { min-width: 0; overflow-wrap: anywhere; }
.grid { display: grid; grid-template-columns: minmax(0, 1.6fr) minmax(0, 1fr); gap: var(--ui-space-4); align-items: start; }
.card { display: grid; gap: var(--ui-space-3); min-width: 0; padding: var(--ui-space-4) var(--ui-space-5); border: var(--ui-border-width) solid var(--ui-border); border-radius: var(--ui-radius-card); background: var(--ui-surface); }
h2 { font-size: var(--ui-text-sm); font-weight: var(--ui-weight-semibold); }
.facts { display: grid; grid-template-columns: max-content minmax(0, 1fr); gap: var(--ui-space-2) var(--ui-space-4); margin: 0; font-size: var(--ui-text-sm); }
.facts dt { color: var(--ui-muted); }
.facts dd { margin: 0; overflow-wrap: anywhere; }
.facts dd.mono { font-size: var(--ui-text-xs); }
.times { display: grid; gap: var(--ui-space-2); margin: 0; padding: 0; list-style: none; font-size: var(--ui-text-sm); }
.times li { display: grid; grid-template-columns: 6rem 1fr auto; gap: var(--ui-space-3); }
.times__total { padding-top: var(--ui-space-2); border-top: var(--ui-border-width) solid var(--ui-border); font-weight: var(--ui-weight-semibold); }
.times__label { color: var(--ui-muted); }
.times__since { color: var(--ui-muted); }
@media (max-width: 64rem) {
  .grid { grid-template-columns: minmax(0, 1fr); }
}
</style>
