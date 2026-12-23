// Times of a run: the clock that ticks from its start, the spans between its state changes and
// the median the Live page's tiles show. Pure functions of the run and `now` (milliseconds).
import type { RunItem } from '@/api/types'

const second = 1000

/** Milliseconds from `from` to `to` (ISO times or epoch milliseconds), never negative. */
export function between(from: string | number, to: string | number): number {
  const start = typeof from === 'number' ? from : Date.parse(from)
  const end = typeof to === 'number' ? to : Date.parse(to)
  return Math.max(0, end - start)
}

/**
 * A clock reading as the Live page shows it: tenths of a second under a minute ("12.1 s"), then
 * minutes and seconds ("3 min 04 s"), then hours and minutes ("2 h 05 min").
 */
export function formatClock(milliseconds: number): string {
  const seconds = Math.max(0, milliseconds) / second
  if (seconds < 60) return `${(Math.floor(seconds * 10) / 10).toFixed(1)} s`
  const whole = Math.floor(seconds)
  if (whole < 3600) return `${Math.floor(whole / 60)} min ${String(whole % 60).padStart(2, '0')} s`
  return `${Math.floor(whole / 3600)} h ${String(Math.floor((whole % 3600) / 60)).padStart(2, '0')} min`
}

/** The median of values, undefined for none. */
export function median(values: readonly number[]): number | undefined {
  if (values.length === 0) return undefined
  const sorted = [...values].sort((a, b) => a - b)
  const middle = Math.floor(sorted.length / 2)
  return sorted.length % 2 === 1 ? sorted[middle] : (sorted[middle - 1]! + sorted[middle]!) / 2
}

/** Local midnight of the day `now` falls in, as epoch milliseconds. */
export function startOfDay(now: number): number {
  const day = new Date(now)
  day.setHours(0, 0, 0, 0)
  return day.getTime()
}

/**
 * Local midnight of the day after the one `now` falls in, from the calendar: a day of 23 or 25
 * hours (a change of daylight saving time) ends at its own midnight.
 */
export function startOfNextDay(now: number): number {
  const day = new Date(startOfDay(now))
  day.setDate(day.getDate() + 1)
  return day.getTime()
}

/** When the run ended (finished or cancelled), undefined while it is open. */
export function endedAt(run: RunItem): string | undefined {
  return run.finishedAt ?? run.cancelledAt ?? undefined
}

/** Milliseconds from the request to the verdict of a finished run; undefined without a verdict. */
export function timeToVerdict(run: RunItem): number | undefined {
  if (run.state !== 'finished' || run.finishedAt === null) return undefined
  return between(run.createdAt, run.finishedAt)
}

/** The clock of a run: from its start (its request) to its end, or to now while it is open. */
export function elapsed(run: RunItem, now: number): number {
  return between(run.createdAt, endedAt(run) ?? now)
}

/** A stage of a run in M1 (design B62): waiting for its push, queued, running. */
export type Stage = 'waiting' | 'queued' | 'running'

/** A stage's name; what a run waits for is known only while it waits (B113). */
export function stageName(stage: Stage, waitingFor: RunItem['waitingFor']): string {
  if (stage === 'queued') return 'Queued'
  if (stage === 'running') return 'Running'
  if (waitingFor === null) return 'Waiting'
  return waitingFor === 'commit' ? 'Waiting for its commit' : 'Waiting for push'
}

export interface StageSpan {
  stage: Stage
  milliseconds: number
  /** The run is in this stage now. */
  current: boolean
}

/**
 * The time a run spent in each stage it reached, in order: waiting from the request to the queue
 * (a run with a ref skips it), queued until the start, running until the end; the stage it is in
 * runs to `now`, and a cancel ends the stage it cut short.
 */
export function stageSpans(run: RunItem, now: number): StageSpan[] {
  const end = endedAt(run)
  const open = end === undefined
  const until = end ?? now
  const spans: StageSpan[] = []
  const queued = run.queuedAt ?? undefined
  const started = run.startedAt ?? undefined
  const waitingEnd = queued ?? (run.state === 'waiting' || !open ? until : undefined)
  if (waitingEnd !== undefined && between(run.createdAt, waitingEnd) > 0) {
    spans.push({ stage: 'waiting', milliseconds: between(run.createdAt, waitingEnd), current: open && run.state === 'waiting' })
  }
  if (queued !== undefined) {
    spans.push({ stage: 'queued', milliseconds: between(queued, started ?? until), current: open && run.state === 'queued' })
  }
  if (started !== undefined) {
    spans.push({ stage: 'running', milliseconds: between(started, until), current: open && run.state === 'running' })
  }
  return spans
}

/** The timestamps of a run in the order it reaches them, each with the span since the one before. */
export function timeline(run: RunItem): { label: string; at: string; since: number | undefined }[] {
  const marks: [string, string | null][] = [
    ['Requested', run.createdAt], ['Queued', run.queuedAt], ['Started', run.startedAt],
    // an agent's run (B99): its agent received the assign, the leader received its verdict
    ['Delivered', run.stages.deliveredAt], ['Reported', run.stages.reportedAt],
    ['Finished', run.finishedAt], ['Cancelled', run.cancelledAt],
  ]
  const reached = marks.filter((mark): mark is [string, string] => mark[1] !== null)
  return reached.map(([label, at], index) => ({ label, at, since: index === 0 ? undefined : between(reached[index - 1]![1], at) }))
}
