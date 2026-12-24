// The parts of a split run (design B135, B136) as its page lists them: each is a run of its own.
// Pure functions of the parts and `now` (milliseconds).
import { agentLabel } from './agent'
import type { RecipePart, RunItem } from '@/api/types'
import { between, endedAt, formatClock } from './time'

/** The part's name, with its shard when the part has several: "unit 2/4". */
export function partLabel(run: Pick<RunItem, 'part' | 'shardIndex' | 'shardTotal'>): string {
  const name = run.part ?? ''
  return run.shardTotal !== null && run.shardTotal > 1 ? `${name} ${run.shardIndex}/${run.shardTotal}` : name
}

/** How long the part waited for a slot, to now while it still waits; undefined before it was queued. */
export function partWait(run: RunItem, now: number): number | undefined {
  if (run.queuedAt === null) return undefined
  return between(run.queuedAt, slotAt(run) ?? endedAt(run) ?? now)
}

/** When the part stopped waiting for a slot: its grant, else its start; what follows prepares it. */
function slotAt(run: RunItem): string | undefined {
  return run.stages.slotGrantedAt ?? run.startedAt ?? undefined
}

/** The time of an ended part's command as its stages measured it; undefined when it did not run. */
export function partCommandTime(run: RunItem): number | undefined {
  return run.stageDurations?.find((each) => each.stage === 'command')?.milliseconds
}

/**
 * The facts of a part's row. A part answered from the record ran and waited nothing. A running
 * part counts from its start, preparation included, so that time is not called its command's.
 */
export function partFacts(run: RunItem, now: number): string[] {
  const agent = run.agentId === null ? [] : [agentLabel(run.agentId, run.agentName)]
  if (run.replayed) return ['from the record', ...agent]
  const facts: string[] = []
  const command = partCommandTime(run)
  if (run.state === 'running' && run.startedAt !== null) facts.push(`elapsed ${formatClock(between(run.startedAt, now))}`)
  else if (command !== undefined) facts.push(`ran ${formatClock(command)}`)
  const wait = partWait(run, now)
  if (wait !== undefined) facts.push(`waited ${formatClock(wait)}`)
  return [...facts, ...agent]
}

/** What stands for the parts of a split run that has none: before it is queued, or for good. */
export function noParts(open: boolean): string {
  return open ? 'The parts start when the run is queued.' : 'No part of this run was started.'
}

/**
 * What stands for the declared parts that wait for others (design B168) and have no run yet:
 * "service waits for build", or once none can come "service not run: build is red".
 */
export function unrunFollowers(declared: readonly RecipePart[], parts: readonly RunItem[], open: boolean): string[] {
  return declared.flatMap(({ name, needs }) => {
    if (!needs?.length || parts.some((run) => run.part === name)) return []
    // in the order of `needs`, as the server names it
    const needed = needs.map((need) => parts.find((run) => run.part === need))
    const blocker = needed.find((run) => run !== undefined && endedAt(run) !== undefined && run.verdict !== 'green')
    if (blocker) {
      const verdict = blocker.state === 'cancelled' ? 'cancelled' : blocker.verdict
      return [`${name} not run: ${blocker.part} is ${verdict}${blocker.timedOut ? ' (timed out)' : ''}`]
    }
    if (!open) return [`${name} not run: see the summary of this run`]
    const awaited = needs.filter((_, index) => needed[index]?.verdict !== 'green')
    return [awaited.length > 0 ? `${name} waits for ${awaited.join(' and ')}` : `${name} starts next`]
  })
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
    const slot = slotAt(run)
    return { from, started: slot === undefined ? to : Date.parse(slot), to }
  })
  const origin = Math.min(...spans.map((span) => span.from))
  const length = between(origin, Math.max(...spans.map((span) => span.to))) || 1
  return spans.map((span) => ({
    offset: between(origin, span.from) / length,
    waiting: between(span.from, span.started) / length,
    running: between(span.started, span.to) / length,
  }))
}
