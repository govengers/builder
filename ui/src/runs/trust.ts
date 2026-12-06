// A run's trust (design B114), recorded when the run was queued: clean when its tree was on a
// protected branch's first-parent history, snapshot for every other tree. A run not yet queued has
// none to show.
import type { RunItem } from '@/api/types'

export interface TrustLook {
  label: 'clean' | 'snapshot'
  /** One sentence that says what the label means for this run. */
  title: string
  /** The trust as the run's facts say it: "clean: main at 0123456789ab", or "snapshot: ...". */
  fact: string
}

/** The trust of a queued run as the UI shows it; undefined before its queued move. */
export function trustOf(run: Pick<RunItem, 'queuedAt' | 'trust' | 'trustCommit' | 'trustBranch'>): TrustLook | undefined {
  if (run.queuedAt === null) return undefined
  if (run.trust === 'clean' && run.trustCommit !== null && run.trustBranch !== null) {
    const commit = run.trustCommit.slice(0, 12) // as the CLI prints it
    return {
      label: 'clean',
      title: `The tree is on the first-parent history of ${run.trustBranch}, at ${commit}`,
      fact: `clean: ${run.trustBranch} at ${commit}`,
    }
  }
  return {
    label: 'snapshot',
    title: 'The tree was on no protected branch when the run was queued',
    fact: 'snapshot: on no protected branch when queued',
  }
}
