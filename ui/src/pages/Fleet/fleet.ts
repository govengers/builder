// What the Fleet page decides and says, apart from the page: an agent's state from the record
// (design B82, B85), its running runs grouped from the one list of the agents' running runs, and
// the sentence of a refused forget.
import { ApiError } from '@/api/runtime'
import type { AgentItem, RunItem } from '@/api/types'
import { isPaused, pausedSentence } from '@/errors'

/** An agent as the record knows it: connected now, gone (its connection ended), or forgotten by an admin. */
export type AgentState = 'connected' | 'draining' | 'noRoom' | 'gone' | 'forgotten'

/**
 * The agent's state from the record's chronology: a hello clears disconnectedAt and keeps
 * forgottenAt (B82, B85), so an agent that came back after it was forgotten is connected again, and
 * gone (forgettable anew) once that connection ends; it is forgotten only while no connection came
 * after the forget (a forget writes its own disconnect if none was written). The times are the
 * server's, one clock. A connected agent without any slot is draining; one whose file system has too
 * little free space says so and offers none until it has.
 */
export function agentState(agent: AgentItem): AgentState {
  if (agent.disconnectedAt === null) {
    if (agent.capacity === 0) return 'draining'
    return agent.noRoom ? 'noRoom' : 'connected'
  }
  if (agent.forgottenAt !== null && Date.parse(agent.forgottenAt) >= Date.parse(agent.disconnectedAt)) return 'forgotten'
  return 'gone'
}

export const agentStateLabels: Record<AgentState, string> = { connected: 'connected', draining: 'draining', noRoom: 'no room', gone: 'gone', forgotten: 'forgotten' }
export const stateVariants = { connected: 'success', draining: 'warning', noRoom: 'warning', gone: 'neutral', forgotten: 'neutral' } as const satisfies Record<AgentState, string>

/** Whether an admin may forget the agent: gone, not yet forgotten (the server refuses a connected one, B85). */
export const forgettable = (agent: AgentItem): boolean => agentState(agent) === 'gone'

/**
 * The projects the agent takes: those its PROJECTS names (B158) within those its key is bound to
 * (B175), either list empty for no restriction of its own; null for every project.
 */
export function takenProjects(agent: AgentItem): string[] | null {
  const named = agent.projects ?? []
  const bound = agent.keyProjects ?? []
  if (bound.length === 0) return named.length === 0 ? null : named
  return named.length === 0 ? bound : named.filter((name) => bound.includes(name))
}

/** The connected agents that take the project and offer no slot for lack of room, by name. */
export const withoutRoom = (agents: readonly AgentItem[], project: string): string[] =>
  agents.filter((agent) => agentState(agent) === 'noRoom' && (takenProjects(agent)?.includes(project) ?? true)).map((agent) => agent.name)

/**
 * The projects a restricted agent takes, a name no project has said to be unknown, and why where
 * it is its key that leaves it less than its PROJECTS names.
 */
export function projectsLine(agent: AgentItem): string {
  const unknown = agent.unknownProjects ?? []
  const list = (names: readonly string[]): string => names.map((name) => (unknown.includes(name) ? `${name} (no such project)` : name)).join(', ')
  const named = agent.projects ?? []
  const bound = agent.keyProjects ?? []
  const taken = takenProjects(agent) ?? []
  const takes = taken.length === 0 ? 'no project' : `only ${list(taken)}`
  if (bound.length === 0 || (named.length > 0 && taken.length === named.length)) return takes
  if (named.length === 0) return `${takes} (its key is bound to them)`
  return `${takes} (PROJECTS names ${list(named)}; its key allows ${bound.join(', ')})`
}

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

/**
 * What an agent's slots line says: how many of its slots run, exact while the page holds every
 * running run; once the one list is cut (the oldest runs of all agents first), the runs shown of it.
 */
export function slotsLine(shown: number, capacity: number, cut: boolean): string {
  if (capacity === 0) return cut ? `${shown} running shown, takes none` : `${shown} running, takes none`
  return cut ? `${shown} running shown, of ${capacity} slots` : `${shown} of ${capacity} slots running`
}

export function forgetFailure(error: unknown): string {
  if (error instanceof ApiError && error.code === 'conflict') return 'The agent is connected: stop it first, then forget it.'
  if (error instanceof ApiError && error.code === 'not_found') return 'That agent is not in the record.'
  if (isPaused(error)) return `The agent was not forgotten: ${pausedSentence}.`
  return 'The agent was not forgotten.'
}
