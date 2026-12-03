// The day's figures of the Live page, computed from the live list of the runs that ended today:
// no request per figure (design B1 to B8). The figures of now are counts the page reads itself.
// W7's rollups replace these once the server keeps them.
import type { RunItem, Verdict } from '@/api/types'
import { statusOf, type Status } from './status'
import { between, endedAt, median, startOfNextDay, timeToVerdict } from './time'

export interface DayFigures {
  /** The median time to verdict of the day's finished runs, in milliseconds. */
  medianToVerdict: number | undefined
  finished: number
  byStatus: Record<Exclude<Status, 'waiting' | 'queued' | 'running'>, number>
  /** Runs that ended per hour of the day, from midnight to the current hour, for a sparkline. */
  endedPerHour: number[]
  /** The clock label of each of those hours ("03:00 to 04:00"), from the calendar. */
  hourLabels: string[]
  /** The day's latest verdicts, oldest first, at most `recentVerdicts`: each run's time to verdict. */
  verdicts: { run: RunItem; milliseconds: number }[]
}

/** How many of the day's verdicts the time-to-verdict sparkline shows. */
export const recentVerdicts = 24

/** The figures of the runs that ended since dayStart, at now. */
export function dayFigures(ended: readonly RunItem[], dayStart: number, now: number): DayFigures {
  const finished = ended.filter((run) => run.state === 'finished')
  const byStatus = { green: 0, red: 0, errored: 0, cancelled: 0 }
  for (const run of ended) {
    const status = statusOf(run)
    if (status in byStatus) byStatus[status as keyof typeof byStatus]++
  }
  // hours of elapsed time since midnight: 23 on the day the clocks spring forward, 25 when they
  // fall back; each is labelled with the clock time it starts at
  const hours = Math.min(Math.ceil((startOfNextDay(dayStart) - dayStart) / 3_600_000), Math.floor(between(dayStart, now) / 3_600_000) + 1)
  const hourOf = (at: number | string): number => Math.floor(between(dayStart, at) / 3_600_000)
  const endedPerHour = Array.from({ length: Math.max(1, hours) }, () => 0)
  for (const run of ended) {
    const hour = hourOf(endedAt(run) ?? now)
    if (hour < endedPerHour.length) endedPerHour[hour]!++
  }
  const hourLabels = endedPerHour.map((_, index) => `${clockHour(dayStart + index * 3_600_000)} to ${clockHour(dayStart + (index + 1) * 3_600_000)}`)
  const verdicts = finished
    .map((run) => ({ run, milliseconds: timeToVerdict(run)! }))
    .sort((a, b) => Date.parse(a.run.finishedAt!) - Date.parse(b.run.finishedAt!))
    .slice(-recentVerdicts)
  return {
    medianToVerdict: median(finished.flatMap((run) => timeToVerdict(run) ?? [])),
    finished: finished.length,
    byStatus,
    endedPerHour,
    hourLabels,
    verdicts,
  }
}

/** The local clock time of an instant at the full hour, "03:00". */
function clockHour(at: number): string {
  return `${String(new Date(at).getHours()).padStart(2, '0')}:00`
}

/** The verdicts in the order the Live page lists them, with cancelled runs last. */
export const endedStatuses = ['green', 'red', 'errored', 'cancelled'] as const satisfies readonly (Verdict | 'cancelled')[]
