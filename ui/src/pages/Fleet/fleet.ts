// What the Fleet page decides and says, apart from the page: an agent's state from the record
// (design B82, B85), its running runs grouped from the one list of the agents' running runs, and
// the sentence of a refused forget.
import { ApiError } from '@/api/runtime'
import type { AgentItem, RunItem } from '@/api/types'
import { isPaused, pausedSentence } from '@/errors'

/** An agent as the record knows it: connected now, gone (its connection ended), or forgotten by an admin. */
export type AgentState = 'connected' | 'gone' | 'forgotten'

export function agentState(agent: AgentItem): AgentState {
  if (agent.forgottenAt !== null) return 'forgotten'
  return agent.disconnectedAt === null ? 'connected' : 'gone'
}

export const agentStateLabels: Record<AgentState, string> = { connected: 'connected', gone: 'gone', forgotten: 'forgotten' }

/** Whether an admin may forget the agent: gone, not yet forgotten (the server refuses a connected one, B85). */
export const forgettable = (agent: AgentItem): boolean => agentState(agent) === 'gone'

/** The running runs by the agent they are assigned to, each list in the order it came (oldest first). */
export function runsByAgent(runs: readonly RunItem[]): Map<string, RunItem[]> {
  const grouped = new Map<string, RunItem[]>()
  for (const run of runs) {
    if (run.agentId === null) continue
    const list = grouped.get(run.agentId) ?? []
    list.push(run)
    grouped.set(run.agentId, list)
  }
  return grouped
}

export function forgetFailure(error: unknown): string {
  if (error instanceof ApiError && error.code === 'conflict') return 'The agent is connected: stop it first, then forget it.'
  if (error instanceof ApiError && error.code === 'not_found') return 'That agent is not in the record.'
  if (isPaused(error)) return `The agent was not forgotten: ${pausedSentence}.`
  return 'The agent was not forgotten.'
}
