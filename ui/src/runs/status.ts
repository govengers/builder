// The one status of a run the UI shows: its state while open, its verdict once finished. Every
// status has an icon, a label and a tone, so it is never told by colour alone (design B43,
// docs/mockups/live.html).
import type { RunItem } from '@/api/types'

export type Status = 'waiting' | 'queued' | 'running' | 'green' | 'red' | 'timedOut' | 'errored' | 'cancelled'

/** The status's tone: a token of charts/palette.css. */
export type Tone = 'accent' | 'neutral' | 'good' | 'critical' | 'serious'

export interface StatusLook {
  label: string
  tone: Tone
  /** The glyph of StatusBadge: a shape that differs per status. */
  glyph: 'hourglass' | 'queue' | 'spinner' | 'check' | 'cross' | 'warning' | 'slash' | 'clock'
}

export const statusLooks: Record<Status, StatusLook> = {
  waiting: { label: 'Waiting for push', tone: 'neutral', glyph: 'hourglass' },
  queued: { label: 'Queued', tone: 'neutral', glyph: 'queue' },
  running: { label: 'Running', tone: 'accent', glyph: 'spinner' },
  green: { label: 'Green', tone: 'good', glyph: 'check' },
  red: { label: 'Red', tone: 'critical', glyph: 'cross' },
  timedOut: { label: 'Timed out', tone: 'critical', glyph: 'clock' },
  errored: { label: 'Errored', tone: 'serious', glyph: 'warning' },
  cancelled: { label: 'Cancelled', tone: 'neutral', glyph: 'slash' },
}

/** The status of a run; a finished run without a verdict (never written by the server) is errored. */
export function statusOf(run: Pick<RunItem, 'state' | 'verdict' | 'timedOut'>): Status {
  switch (run.state) {
    case 'finished':
      return run.timedOut ? 'timedOut' : (run.verdict ?? 'errored')
    default:
      return run.state
  }
}

/** What a run's status says instead of its look's label: a run with a ref waits for its commit
 * (B113), not for a push. Undefined where the look's label holds. */
export function statusLabel(run: Pick<RunItem, 'waitingFor'>): string | undefined {
  return run.waitingFor === 'commit' ? 'Waiting for its commit' : undefined
}

/** A verdict as a person reads it: "timed out" for a red by timeout (B132). */
export function verdictWord(run: { verdict: RunItem['verdict']; timedOut: boolean }): string | null {
  return run.timedOut ? 'timed out' : run.verdict
}

/** Whether the run can still change: waiting, queued or running. */
export function isOpen(run: Pick<RunItem, 'state'>): boolean {
  return run.state === 'waiting' || run.state === 'queued' || run.state === 'running'
}

/** A short, stable name of a run for a row: the random tail of its UUID v7 (the head is its time). */
export function shortID(id: string): string {
  return id.replaceAll('-', '').slice(-8)
}
