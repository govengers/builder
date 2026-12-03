// The figures of the Live page, computed from the live lists it holds: no request per figure
// (design B1 to B8). W7's rollups replace the day's figures once the server keeps them.
import type { RunItem, Verdict } from '@/api/types'
import { statusOf, type Status } from './status'
import { between, endedAt, median, timeToVerdict } from './time'

export interface LiveFigures {
  running: number
  waiting: number
  queued: number
  /** The longest a queued run has waited so far, in milliseconds. */
  longestQueued: number | undefined
  /** The median time to verdict of the day's finished runs, in milliseconds. */
  medianToVerdict: number | undefined
  finished: number
  byStatus: Record<Exclude<Status, 'waiting' | 'queued' | 'running'>, number>
  /** Runs that ended per hour of the day, from midnight to the current hour, for a sparkline. */
  endedPerHour: number[]
  /** The day's latest verdicts, oldest first, at most `recentVerdicts`: each run's time to verdict. */
  verdicts: { run: RunItem; milliseconds: number }[]
}

/** How many of the day's verdicts the time-to-verdict sparkline shows. */
export const recentVerdicts = 24

/** The figures of the open runs and of the runs that ended since dayStart, at now. */
export function liveFigures(open: readonly RunItem[], ended: readonly RunItem[], dayStart: number, now: number): LiveFigures {
  const queued = open.filter((run) => run.state === 'queued')
  const finished = ended.filter((run) => run.state === 'finished')
  const byStatus = { green: 0, red: 0, errored: 0, cancelled: 0 }
  for (const run of ended) {
    const status = statusOf(run)
    if (status in byStatus) byStatus[status as keyof typeof byStatus]++
  }
  const hourOf = (at: number | string): number => Math.min(23, Math.floor(between(dayStart, at) / 3_600_000))
  const endedPerHour = Array.from({ length: hourOf(now) + 1 }, () => 0)
  for (const run of ended) {
    const hour = hourOf(endedAt(run) ?? now)
    if (hour < endedPerHour.length) endedPerHour[hour]!++
  }
  const verdicts = finished
    .map((run) => ({ run, milliseconds: timeToVerdict(run)! }))
    .sort((a, b) => Date.parse(a.run.finishedAt!) - Date.parse(b.run.finishedAt!))
    .slice(-recentVerdicts)
  const waits = queued.map((run) => between(run.queuedAt ?? run.createdAt, now))
  return {
    running: open.filter((run) => run.state === 'running').length,
    waiting: open.filter((run) => run.state === 'waiting').length,
    queued: queued.length,
    longestQueued: waits.length === 0 ? undefined : Math.max(...waits),
    medianToVerdict: median(finished.flatMap((run) => timeToVerdict(run) ?? [])),
    finished: finished.length,
    byStatus,
    endedPerHour,
    verdicts,
  }
}

/** The verdicts in the order the Live page lists them, with cancelled runs last. */
export const endedStatuses = ['green', 'red', 'errored', 'cancelled'] as const satisfies readonly (Verdict | 'cancelled')[]
