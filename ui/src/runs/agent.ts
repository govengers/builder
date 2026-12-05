// How a page names the agent of a run (design B82): an admin, who reads the agents' list, sees its
// name; a member, who may not read the list, sees its id; an agent the list no longer holds (a
// newer key's agent took the place, or the list is still loading) is named by its id too.
import type { AgentItem } from '@/api/types'
import { shortID } from './status'

/** The agent's name from agents when it is listed, else "agent <short id>"; agents is undefined for a member. */
export function agentLabel(id: string, agents: readonly AgentItem[] | undefined): string {
  const agent = agents?.find((each) => each.id === id)
  return agent === undefined ? `agent ${shortID(id)}` : agent.name
}
