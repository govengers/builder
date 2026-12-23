// The units of a run (design B122 to B126) as its page lists them. Pure functions of what the
// server answers, which orders them: what failed first.
import type { FirstFailure, RunState, RunUnitCountsItem, RunUnitItem } from '@/api/types'
import { formatClock } from './time'

/** What stands for an attempt's status: its outcome once decided, else its state. */
export function unitStatus(unit: Pick<RunUnitItem, 'state' | 'outcome'>): { word: string; variant: 'neutral' | 'accent' | 'success' | 'warning' | 'danger' } {
  if (unit.outcome === 'red') return { word: 'red', variant: 'danger' }
  if (unit.outcome === 'errored') return { word: 'errored', variant: 'warning' }
  if (unit.outcome === 'green') return { word: 'ok', variant: 'success' }
  if (unit.state === 'assigned') return { word: 'running', variant: 'accent' }
  return { word: unit.state, variant: 'neutral' }
}

/** An attempt's time: what it took once decided, what it has taken so far while an agent runs it. */
export function unitMilliseconds(unit: Pick<RunUnitItem, 'state' | 'durationMs' | 'assignedAt'>, now: number): number | null {
  if (unit.durationMs !== null) return unit.durationMs
  if (unit.state !== 'assigned' || unit.assignedAt === null) return null
  return now - Date.parse(unit.assignedAt)
}

/** The facts beside an attempt's name. */
export function unitFacts(unit: RunUnitItem, now: number): string[] {
  const facts: string[] = []
  if (unit.attempt > 1) facts.push(`attempt ${unit.attempt}`)
  if (unit.reusedFrom !== null) facts.push(`reused from run ${unit.reusedFrom}`)
  else if (unit.source === 'replayed' || unit.source === 'attached') facts.push(unit.source)
  if (unit.contradicts !== null) facts.push(`contradicts the green of run ${unit.contradicts}: input missing or test flaky`)
  if (unit.notice !== '') facts.push(unit.notice.replaceAll('-', ' '))
  const took = unitMilliseconds(unit, now)
  if (took !== null) facts.push(formatClock(took))
  if (unit.agent !== '') facts.push(`on ${unit.agent}`)
  if (unit.tests !== null) {
    const { passed, failed, skipped } = unit.tests
    facts.push([`${passed} passed`, ...(failed > 0 ? [`${failed} failed`] : []), ...(skipped > 0 ? [`${skipped} skipped`] : [])].join(', '))
  }
  return facts
}

/** The counts in one line, the outcomes and states a run has attempts of; empty for none. */
export function unitCountsLine(counts: RunUnitCountsItem): string {
  const parts: [number, string][] = [
    [counts.red, 'red'], [counts.errored, 'errored'], [counts.running, 'running'], [counts.queued, 'queued'],
    [counts.green, 'ok'], [counts.cancelled, 'cancelled'], [counts.notCached, 'not cached'],
  ]
  return parts.filter(([number]) => number > 0).map(([number, word]) => `${number} ${word}`).join(' · ')
}

/** How many attempts the run has, of which a read answers the first ones. */
export function unitTotal(counts: RunUnitCountsItem): number {
  return counts.queued + counts.running + counts.green + counts.red + counts.errored + counts.cancelled
}

/** The first failure in one line. */
export function firstFailureLine(failure: FirstFailure): string {
  const attempt = failure.attempt > 1 ? `, attempt ${failure.attempt}` : ''
  const retry = failure.willRetry ? ', runs again' : ''
  return `${failure.unit}${attempt}${retry}`
}

/** Whether an attempt has a log to open: an agent holds or held it, or it is decided without one. */
export function unitHasLog(unit: Pick<RunUnitItem, 'state' | 'assignmentId'>): boolean {
  return unit.state !== 'queued' && (unit.assignmentId !== null || unit.state !== 'assigned')
}

/** An attempt's state in a run's words, for its log view. */
export function unitLogState(unit: Pick<RunUnitItem, 'state'>): RunState {
  if (unit.state === 'decided') return 'finished'
  if (unit.state === 'cancelled') return 'cancelled'
  return unit.state === 'assigned' ? 'running' : 'queued'
}
