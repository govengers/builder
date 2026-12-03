// The day's figures of the Live page, computed from the live list of the runs that ended today:
// no request per figure (design B1 to B8). The figures of now are counts the page reads itself.
// W7's rollups replace these once the server keeps them.
import type { RunItem, Verdict } from '@/api/types'
import { statusOf, type Status } from './status'
import { endedAt, median, startOfNextDay, timeToVerdict } from './time'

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
  // the day's hours as calendar instants, each local clock hour's start: a day the clocks change
  // has fewer or longer hours, and a shift of 30 minutes gives a bucket that starts at :30
  const starts = hourStarts(dayStart, now)
  const endedPerHour = starts.map(() => 0)
  for (const run of ended) {
    const at = Date.parse(endedAt(run) ?? new Date(now).toISOString())
    let hour = starts.length - 1
    while (hour >= 0 && starts[hour]! > at) hour--
    if (hour !== -1) endedPerHour[hour]!++
  }
  const nextDay = startOfNextDay(dayStart)
  const hourLabels = starts.map((start, index) => `${clockTime(start)} to ${clockTime(starts[index + 1] ?? Math.min(nextDay, nextClockHour(start)))}`)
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

/** The starts of the local clock hours from dayStart up to now, distinct instants in order. */
function hourStarts(dayStart: number, now: number): number[] {
  const starts: number[] = []
  const nextDay = startOfNextDay(dayStart)
  for (let start = dayStart; start < nextDay && start <= now; start = nextClockHour(start)) starts.push(start)
  return starts.length === 0 ? [dayStart] : starts
}

/** The start of the local clock hour after the one at holds, from the calendar. */
function nextClockHour(at: number): number {
  const date = new Date(at)
  let next = new Date(date.getFullYear(), date.getMonth(), date.getDate(), date.getHours() + 1).getTime()
  // a skipped hour maps onto the one after it: step on until the instant moves forward
  for (let hours = 2; next <= at; hours++) next = new Date(date.getFullYear(), date.getMonth(), date.getDate(), date.getHours() + hours).getTime()
  return next
}

/** The local clock time of an instant, "03:00" or "02:30". */
function clockTime(at: number): string {
  const date = new Date(at)
  return `${String(date.getHours()).padStart(2, '0')}:${String(date.getMinutes()).padStart(2, '0')}`
}

/** The verdicts in the order the Live page lists them, with cancelled runs last. */
export const endedStatuses = ['green', 'red', 'errored', 'cancelled'] as const satisfies readonly (Verdict | 'cancelled')[]
