// How a run's page names its agent (design B152): by the name the run's read carries, for every
// reader; a server older than that sends none, and the agent is named by its short id.
import { shortID } from './status'

/** The agent's name, else "agent <short id>". */
export const agentLabel = (id: string, name: string | null | undefined): string => name ?? `agent ${shortID(id)}`
