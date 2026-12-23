// The parts of a split run (design B135, B136) as its page lists them: each is a run of its own.
// Pure functions of the parts and `now` (milliseconds).
import type { RunItem } from '@/api/types'
import { between, endedAt } from './time'

/** The part's name, with its shard when the part has several: "unit 2/4". */
export function partLabel(run: Pick<RunItem, 'part' | 'shardIndex' | 'shardTotal'>): string {
  const name = run.part ?? ''
  return run.shardTotal !== null && run.shardTotal > 1 ? `${name} ${run.shardIndex}/${run.shardTotal}` : name
}

/** How long the part waited for a slot, to now while it still waits; undefined before it was queued. */
export function partWait(run: RunItem, now: number): number | undefined {
  if (run.queuedAt === null) return undefined
  return between(run.queuedAt, run.startedAt ?? endedAt(run) ?? now)
}

/**
 * The time of the part's command: as its sandbox measured it, else from its start to its end or
 * to now; undefined for a part that did not start (a queued one, or one answered from the record).
 */
export function partCommandTime(run: RunItem, now: number): number | undefined {
  const began = run.stages.commandStartedAt ?? run.startedAt
  if (began === null || run.replayed) return undefined
  return between(began, run.stages.commandEndedAt ?? endedAt(run) ?? now)
}

/** A part's place on the one time axis of its split run, each value a share from 0 to 1. */
export interface PartBar {
  /** Where its wait for a slot begins. */
  offset: number
  waiting: number
  running: number
}

/**
 * The bars of the parts, in their order, on one axis from the first part's queueing to the last
 * end (now, while one is open), so the longest part shows at once.
 */
export function partBars(parts: readonly RunItem[], now: number): PartBar[] {
  const spans = parts.map((run) => {
    const from = Date.parse(run.queuedAt ?? run.createdAt)
    const end = endedAt(run)
    const to = end === undefined ? now : Date.parse(end)
    return { from, started: run.startedAt === null ? to : Date.parse(run.startedAt), to }
  })
  const origin = Math.min(...spans.map((span) => span.from))
  const length = between(origin, Math.max(...spans.map((span) => span.to))) || 1
  return spans.map((span) => ({
    offset: between(origin, span.from) / length,
    waiting: between(span.from, span.started) / length,
    running: between(span.started, span.to) / length,
  }))
}
