<script setup lang="ts">
// The fleet (an admin's page, design B82 to B85): every agent the record knows, the most recently
// connected first (the server answers at most 1000), with its state, version, limits, slots and
// connection, and each agent's running runs under it. Two live subscriptions, whatever the number
// of agents: the agents, and the running runs that agents hold (agentRuns), grouped here
// (runs/RunRow.vue draws each). An agent that is gone and will not come back can be forgotten
// behind a confirmation (B85); the server refuses a connected one. An admin requests a
// housekeeping pass here too.
import { computed, ref, watch } from 'vue'
import { calls, live } from '@/api/api'
import { ApiError } from '@/api/runtime'
import type { AgentItem } from '@/api/types'
import { useLiveList, useLivePair } from '@/api/vue'
import { useNow } from '@/clock'
import { formatDateTime } from '@/datetime'
import { describeError, isPaused, pausedSentence } from '@/errors'
import RunRow from '@/runs/RunRow.vue'
import { shortID } from '@/runs/status'
import { isAdmin } from '@/session'
import Badge from '@/ui/Badge/Badge.vue'
import Banner from '@/ui/Banner/Banner.vue'
import Button from '@/ui/Button/Button.vue'
import Dialog from '@/ui/Dialog/Dialog.vue'
import EmptyState from '@/ui/EmptyState/EmptyState.vue'
import Icon from '@/ui/Icon/Icon.vue'
import { formatBytes } from '@/ui/format'
import Page from '@/ui/Page/Page.vue'
import PageHeader from '@/ui/PageHeader/PageHeader.vue'
import Skeleton from '@/ui/Skeleton/Skeleton.vue'
import { toast } from '@/ui/Toast/toast'
import { agentState, agentStateLabels, stateVariants, forgetFailure, forgettable, projectsLine, runsByAgent, slotsLine } from './fleet'

/** The running runs one subscription reads; past it the page says how many it shows. */
const runsLimit = 100

const pair = useLivePair()
const now = useNow()
const agents = useLiveList(live.agents, {})
// the agentRuns read: the runs the server narrows to the running runs agents hold, with the state
// written as a literal, so its plan always reads the partial index of those runs
const running = useLiveList(live.agentRuns, { sort: ['createdAt', 'id'], limit: runsLimit })
const grouped = computed(() => runsByAgent(running.items.value))
const runningTotal = computed(() => running.total.value ?? running.items.value.length)
/** The one list holds the oldest runsLimit running runs of all agents; past it each agent's count is of those shown. */
const cut = computed(() => runningTotal.value > running.items.value.length)
const connected = computed(() => agents.items.value.filter((agent) => agent.disconnectedAt === null))
const slots = computed(() => connected.value.reduce((sum, agent) => sum + (agent.noRoom ? 0 : agent.capacity), 0))
const forbidden = computed(() => agents.error.value instanceof ApiError && agents.error.value.code === 'forbidden')
const error = computed(() => (forbidden.value ? undefined : (agents.error.value ?? running.error.value)))

const forgetting = ref<AgentItem>()
// the agent the confirmation names, kept while the closing dialog fades
const confirming = ref<AgentItem>()
watch(forgetting, (agent) => { if (agent !== undefined) confirming.value = agent })
const busy = ref(false)

async function forget(): Promise<void> {
  const target = forgetting.value
  if (target === undefined) return
  busy.value = true
  try {
    await pair.value.connection.call(calls.forgetAgent, { id: target.id }, undefined)
    toast({ message: `The agent ${target.name} is forgotten.`, variant: 'success' })
    forgetting.value = undefined
  } catch (failure) {
    toast({ message: forgetFailure(failure), variant: 'danger' })
  } finally {
    busy.value = false
  }
}

// Housekeeping on demand (B75): the server queues a pass, which a worker starts within a minute; a
// pass already waiting takes the request.
const housekeeping = ref(false)
async function runHousekeeping(): Promise<void> {
  housekeeping.value = true
  try {
    const requested = await pair.value.connection.call(calls.runHousekeeping, {}, undefined)
    toast({ message: `Housekeeping requested (job ${shortID(requested.jobId)}): a worker starts it within a minute.`, variant: 'success' })
  } catch (failure) {
    toast({ message: isPaused(failure) ? `Housekeeping was not requested: ${pausedSentence}.` : 'Housekeeping was not requested.', variant: 'danger' })
  } finally {
    housekeeping.value = false
  }
}

function retry(): void {
  agents.retry()
  running.retry()
}
</script>

<template>
  <Page width="full" data-page="fleet">
    <PageHeader title="Fleet" :subtitle="agents.loading.value ? 'The agents that run the sandboxes.'
      : `${connected.length} of ${agents.items.value.length} agents connected · ${runningTotal} running of ${slots} slots`">
      <template v-if="isAdmin()" #actions>
        <Button :loading="housekeeping" data-action="runHousekeeping" @click="runHousekeeping"><template #icon><Icon name="refresh" /></template>Run housekeeping now</Button>
      </template>
    </PageHeader>
    <Banner v-if="forbidden" variant="info">Only an admin key may see the fleet.</Banner>
    <Banner v-else-if="error" variant="danger">
      The fleet could not be read ({{ describeError(error) }}).
      <template #action><Button size="sm" @click="retry">Retry</Button></template>
    </Banner>
    <Skeleton v-else-if="agents.loading.value" :lines="4" />
    <EmptyState v-else-if="agents.items.value.length === 0" icon="bot" title="No agent yet"
      description="An agent connects with a key of the role agent (Keys page); until then the server runs the sandboxes itself." />
    <template v-else>
      <p v-if="cut" class="sub">Showing the {{ running.items.value.length }} oldest of {{ runningTotal }} running runs.</p>
      <section v-for="agent in agents.items.value" :key="agent.id" class="agent" :data-agent="agent.name" :data-state="agentState(agent)"
        :aria-labelledby="`agent-${agent.id}`">
        <header class="agent__head">
          <h2 :id="`agent-${agent.id}`">{{ agent.name }}</h2>
          <Badge size="sm" :variant="stateVariants[agentState(agent)]" dot>{{ agentStateLabels[agentState(agent)] }}</Badge>
          <span class="sub num">{{ slotsLine((grouped.get(agent.id) ?? []).length, agent.capacity, cut) }}</span>
          <Button v-if="isAdmin() && forgettable(agent)" class="agent__forget" variant="ghost" size="sm" data-action="forgetAgent" @click="forgetting = agent">Forget</Button>
        </header>
        <dl class="facts">
          <dt>Version</dt><dd class="mono">{{ agent.version }}</dd>
          <template v-if="agent.runtime"><dt>Runtime</dt><dd>{{ agent.runtime }}</dd></template>
          <template v-if="agent.projects?.length || agent.keyProjects?.length"><dt>Projects</dt><dd data-fact="projects">{{ projectsLine(agent) }}</dd></template>
          <dt>Limits of a sandbox</dt><dd class="num">{{ agent.cpus }} CPUs · {{ formatBytes(agent.memoryBytes, 'en') }} · {{ agent.processes }} processes</dd>
          <dt>Connection</dt><dd class="num">generation {{ agent.generation }} · since {{ formatDateTime(agent.connectedAt) }}</dd>
          <template v-if="agent.disconnectedAt"><dt>Gone</dt><dd class="num">{{ formatDateTime(agent.disconnectedAt) }}</dd></template>
          <template v-if="agent.forgottenAt"><dt>Forgotten</dt><dd class="num">{{ formatDateTime(agent.forgottenAt) }}</dd></template>
          <template v-if="agent.pulling?.length"><dt>Pulling</dt><dd class="mono">{{ agent.pulling.join(', ') }}</dd></template>
          <dt>Session</dt><dd class="mono">{{ agent.session }}</dd>
        </dl>
        <div v-if="(grouped.get(agent.id) ?? []).length > 0" class="runs" :aria-label="`Running on ${agent.name}`">
          <RunRow v-for="run in grouped.get(agent.id)" :key="run.id" :run="run" :now="now" compact />
        </div>
      </section>
    </template>
    <Dialog :model-value="forgetting !== undefined" :title="`Forget the agent ${confirming?.name}?`" variant="danger"
      description="Only for an agent that was stopped and will not come back (B85): its runs are not waited for any longer, and if its session ever says hello again, it is told to stop every run it holds."
      @update:model-value="(open) => { if (!open) forgetting = undefined }">
      <template #actions>
        <Button @click="forgetting = undefined">Keep it</Button>
        <Button variant="danger" :loading="busy" data-action="confirmForgetAgent" @click="forget">Forget</Button>
      </template>
    </Dialog>
  </Page>
</template>

<style scoped>
.agent { display: grid; gap: var(--ui-space-3); padding: var(--ui-space-4) var(--ui-space-5); border: var(--ui-border-width) solid var(--ui-border); border-radius: var(--ui-radius-card); background: var(--ui-surface); }
.agent[data-state="forgotten"], .agent[data-state="gone"] { background: var(--ui-surface-2); }
.agent__head { display: flex; flex-wrap: wrap; align-items: center; gap: var(--ui-space-3); }
.agent__head h2 { font-size: var(--ui-text-sm); font-weight: var(--ui-weight-semibold); }
.agent__forget { margin-inline-start: auto; }
.facts { display: grid; grid-template-columns: max-content 1fr; gap: var(--ui-space-1) var(--ui-space-4); margin: 0; font-size: var(--ui-text-sm); }
.facts dt { color: var(--ui-muted); }
.facts dd { margin: 0; overflow-wrap: anywhere; }
.facts .mono { font-size: var(--ui-text-xs); }
.runs { display: grid; gap: var(--ui-space-2); }
.sub { color: var(--ui-muted); font-size: var(--ui-text-xs); }
</style>
