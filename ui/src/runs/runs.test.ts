import { describe, expect, test } from 'bun:test'
import type { RunItem } from '@/api/types'
import { ApiError } from '@/api/runtime'
import { describeError, pausedSentence } from '@/errors'
import { retryAfterMilliseconds } from '@/session'
import { daySeries } from './figures'
import { measuredSizes, measuredStages } from './stages'
import { isOpen, shortID, statusLooks, statusOf } from './status'
import { trustOf } from './trust'
import { between, elapsed, formatClock, median, stageSpans, startOfDay, startOfNextDay, timeline, timeToVerdict } from './time'

const at = (seconds: number): string => new Date(Date.UTC(2026, 11, 3, 10, 0, seconds)).toISOString()
const t0 = Date.parse(at(0))

function run(change: Partial<RunItem>): RunItem {
  return {
    id: '0192f0aa-0000-7000-8000-00000000abcd', project: 'shop', recipe: 'check', command: ['just', 'check'], timeoutSeconds: 600, kind: 'check',
    image: 'example.com/go:1', imageDigest: null, state: 'waiting', verdict: null, commit: null, tree: null, exitCode: null, summary: '',
    requestedBy: 'k', requestedByName: 'ci', cancelledBy: null, fresh: false, replayed: false, sourceRun: null, savedSeconds: null, filesPrunedAt: null, createdAt: at(0), queuedAt: null, startedAt: null, finishedAt: null, cancelledAt: null,
    serverVersion: null, stageDurations: null, maintenanceUntil: null, agentId: null, trust: 'snapshot', trustCommit: null, trustBranch: null,
    stages: {
      pushBeganAt: null, pushReceivedAt: null, packBytes: null, packObjects: null, slotGrantedAt: null, checkoutBeganAt: null, checkoutEndedAt: null,
      checkoutFiles: null, checkoutBytes: null, sandboxPreparedAt: null, imageReadyAt: null, networkCreatedAt: null, containerCreatedAt: null,
      sandboxCreatedAt: null, commandStartedAt: null, commandEndedAt: null, sandboxRemovedAt: null, logBytes: null, deliveredAt: null, reportedAt: null,
    },
    ...change,
  }
}

describe('time', () => {
  test('the clock reads tenths under a minute, then minutes, then hours', () => {
    expect(formatClock(0)).toBe('0.0 s')
    expect(formatClock(12_160)).toBe('12.1 s')
    expect(formatClock(184_000)).toBe('3 min 04 s')
    expect(formatClock(7_500_000)).toBe('2 h 05 min')
    expect(formatClock(-5)).toBe('0.0 s')
  })

  test('the median of an odd and an even count, and of none', () => {
    expect(median([3, 1, 2])).toBe(2)
    expect(median([4, 1, 3, 2])).toBe(2.5)
    expect(median([])).toBeUndefined()
  })

  test('between never goes negative', () => {
    expect(between(at(5), at(2))).toBe(0)
    expect(between(at(2), at(5))).toBe(3000)
  })

  test('a waiting run spends its whole time waiting, ticking to now', () => {
    expect(stageSpans(run({}), t0 + 4000)).toEqual([{ stage: 'waiting', milliseconds: 4000, current: true }])
    expect(elapsed(run({}), t0 + 4000)).toBe(4000)
  })

  test('a running run has three spans, the last one current', () => {
    const running = run({ state: 'running', queuedAt: at(2), startedAt: at(3) })
    expect(stageSpans(running, t0 + 10_000)).toEqual([
      { stage: 'waiting', milliseconds: 2000, current: false },
      { stage: 'queued', milliseconds: 1000, current: false },
      { stage: 'running', milliseconds: 7000, current: true },
    ])
  })

  test('a run with a ref skips waiting; a finished run stops its clock', () => {
    const finished = run({ state: 'finished', verdict: 'green', queuedAt: at(0), startedAt: at(1), finishedAt: at(9) })
    expect(stageSpans(finished, t0 + 60_000).map((span) => [span.stage, span.milliseconds, span.current])).toEqual([['queued', 1000, false], ['running', 8000, false]])
    expect(elapsed(finished, t0 + 60_000)).toBe(9000)
    expect(timeToVerdict(finished)).toBe(9000)
    expect(timeToVerdict(run({}))).toBeUndefined()
  })

  test('a run cancelled while waiting ends its waiting at the cancel', () => {
    const cancelled = run({ state: 'cancelled', cancelledAt: at(30) })
    expect(stageSpans(cancelled, t0 + 99_000)).toEqual([{ stage: 'waiting', milliseconds: 30_000, current: false }])
  })

  test('the timeline names every time reached with the span since the one before', () => {
    expect(timeline(run({ state: 'running', queuedAt: at(2), startedAt: at(5) }))).toEqual([
      { label: 'Requested', at: at(0), since: undefined },
      { label: 'Queued', at: at(2), since: 2000 },
      { label: 'Started', at: at(5), since: 3000 },
    ])
  })

  test('an agent\'s run also names when its agent received it and when its verdict reached the leader', () => {
    const base = run({})
    const agentRun = run({ state: 'finished', verdict: 'green', queuedAt: at(1), startedAt: at(2), finishedAt: at(9), stages: { ...base.stages, deliveredAt: at(3), reportedAt: at(8) } })
    expect(timeline(agentRun).map((mark) => [mark.label, mark.since])).toEqual([
      ['Requested', undefined], ['Queued', 1000], ['Started', 1000], ['Delivered', 1000], ['Reported', 5000], ['Finished', 1000],
    ])
  })

  test('a run the server executed itself has no agent marks; one cancelled before delivery stops at its cancel', () => {
    const executed = run({ state: 'finished', verdict: 'green', queuedAt: at(1), startedAt: at(2), finishedAt: at(9) })
    expect(timeline(executed).map((mark) => mark.label)).toEqual(['Requested', 'Queued', 'Started', 'Finished'])
    // assigned (started) but cancelled before its agent received it: no Delivered, no Reported
    const cancelled = run({ state: 'cancelled', queuedAt: at(1), startedAt: at(2), cancelledAt: at(4) })
    expect(timeline(cancelled).map((mark) => [mark.label, mark.since])).toEqual([['Requested', undefined], ['Queued', 1000], ['Started', 1000], ['Cancelled', 2000]])
  })

  test('the next day starts at the next local midnight, also on a day of 25 hours', () => {
    const next = startOfNextDay(t0)
    expect(new Date(next).getHours()).toBe(0)
    expect(new Date(next).getDate()).not.toBe(new Date(t0).getDate())
    // whatever the time zone of the run, the day after a midnight is never that midnight again
    let day = startOfDay(t0)
    for (let index = 0; index < 400; index++) {
      const following = startOfNextDay(day)
      expect(following).toBeGreaterThan(day)
      expect(new Date(following).getHours()).toBe(0)
      expect([23, 24, 25]).toContain(Math.round((following - day) / 3_600_000))
      day = following
    }
  })

  test('the start of the day is local midnight', () => {
    const midnight = startOfDay(t0)
    expect(new Date(midnight).getHours()).toBe(0)
    expect(t0 - midnight).toBeLessThan(86_400_000)
  })
})

describe('status', () => {
  test('a finished run shows its verdict, an open one its state, every one a label and a glyph', () => {
    expect(statusOf({ state: 'finished', verdict: 'red' })).toBe('red')
    expect(statusOf({ state: 'finished', verdict: null })).toBe('errored')
    expect(statusOf({ state: 'queued', verdict: null })).toBe('queued')
    expect(new Set(Object.values(statusLooks).map((look) => look.glyph)).size).toBe(Object.keys(statusLooks).length)
    expect(isOpen({ state: 'running' })).toBe(true)
    expect(isOpen({ state: 'cancelled' })).toBe(false)
  })

  test('the short id is the random tail of the UUID', () => {
    expect(shortID('0192f0aa-0000-7000-8000-00000000abcd')).toBe('0000abcd')
  })
})

describe('figures', () => {
  test('the runs ended per hour and the latest verdicts', () => {
    const ended = [
      run({ state: 'finished', verdict: 'green', finishedAt: at(10) }),
      run({ state: 'finished', verdict: 'red', finishedAt: at(30) }),
      run({ state: 'finished', verdict: 'green', finishedAt: at(20) }),
      run({ state: 'cancelled', cancelledAt: at(5) }),
    ]
    const figures = daySeries(ended, startOfDay(t0), t0 + 40_000)
    expect(figures.endedPerHour.reduce((sum, value) => sum + value, 0)).toBe(4)
    expect(figures.endedPerHour).toHaveLength(new Date(t0 + 40_000).getHours() + 1)
    expect(figures.verdicts.map((verdict) => verdict.milliseconds)).toEqual([10_000, 20_000, 30_000])
  })

  /** Runs body in the time zone. */
  const inZone = (zone: string, body: () => void): void => {
    const before = process.env['TZ']
    process.env['TZ'] = zone
    try {
      body()
    } finally {
      if (before === undefined) delete process.env['TZ']
      else process.env['TZ'] = before
    }
  }
  const endedAtTime = (finishedAt: string) => [run({ state: 'finished', verdict: 'green', createdAt: finishedAt, finishedAt })]

  test('the hours follow the calendar on the day the clocks spring forward', () => {
    inZone('Europe/Berlin', () => {
      const day = startOfDay(Date.parse('2026-03-29T12:00:00+02:00'))
      const figures = daySeries(endedAtTime('2026-03-29T03:30:00+02:00'), day, Date.parse('2026-03-29T23:59:00+02:00'))
      expect(figures.endedPerHour).toHaveLength(23)
      expect(figures.hourLabels[figures.endedPerHour.indexOf(1)]).toBe('03:00 to 04:00')
      expect(figures.hourLabels[1]).toBe('01:00 to 03:00')
    })
  })

  test('a shift of 30 minutes gives a bucket that starts at the half hour', () => {
    inZone('Australia/Lord_Howe', () => {
      const day = startOfDay(Date.parse('2026-10-04T12:00:00+11:00'))
      const figures = daySeries(endedAtTime('2026-10-04T03:10:00+11:00'), day, Date.parse('2026-10-04T23:00:00+11:00'))
      expect(figures.hourLabels[figures.endedPerHour.indexOf(1)]).toBe('03:00 to 04:00')
      expect(figures.hourLabels).toContain('02:30 to 03:00')
    })
  })

  test('the day the clocks fall back has its long hour once', () => {
    inZone('Europe/Berlin', () => {
      const day = startOfDay(Date.parse('2026-10-25T12:00:00+01:00'))
      const figures = daySeries(endedAtTime('2026-10-25T02:30:00+01:00'), day, Date.parse('2026-10-25T23:59:00+01:00'))
      expect(new Set(figures.hourLabels).size).toBe(figures.hourLabels.length)
      expect(figures.hourLabels[figures.endedPerHour.indexOf(1)]).toBe('02:00 to 03:00')
    })
  })

  test('no runs: no verdicts, one empty hour', () => {
    const series = daySeries([], startOfDay(t0), t0)
    expect(series.verdicts).toEqual([])
    expect(series.endedPerHour.every((count) => count === 0)).toBe(true)
  })
})

describe('stages', () => {
  test('the server\'s durations in its order, the total apart; sizes only once measured', () => {
    const measured = run({
      state: 'finished', verdict: 'green',
      stageDurations: [{ stage: 'push', milliseconds: 1200 }, { stage: 'queue', milliseconds: 30 }, { stage: 'command', milliseconds: 9000 }, { stage: 'verdict', milliseconds: 10_400 }],
    })
    measured.stages = { ...measured.stages, packBytes: 2048, packObjects: 12, logBytes: 300 }
    expect(measuredStages(measured)).toEqual({
      stages: [{ label: 'Push', milliseconds: 1200 }, { label: 'Queue', milliseconds: 30 }, { label: 'Command', milliseconds: 9000 }],
      total: 10_400,
    })
    expect(measuredSizes(measured)).toEqual([['Pushed pack', '2 kB, 12 objects'], ['Log', '300 B']])
    // a run errored at intake before it was queued (W8c): what it passed, nothing invented
    expect(measuredStages(run({ state: 'finished', verdict: 'errored', stageDurations: [{ stage: 'intake', milliseconds: 5 }] }))).toEqual({ stages: [{ label: 'Intake', milliseconds: 5 }], total: undefined })
    expect(measuredStages(run({}))).toEqual({ stages: [], total: undefined })
  })
})

describe('a paused server', () => {
  const answer = (retryAfter: string | null) => new Response(null, { status: 503, headers: retryAfter === null ? {} : { 'Retry-After': retryAfter } })
  test('waits what Retry-After asks, bounded, the default without one', () => {
    expect(retryAfterMilliseconds(answer('5'))).toBe(5000)
    expect(retryAfterMilliseconds(answer('3600'))).toBe(30_000)
    expect(retryAfterMilliseconds(answer(null))).toBe(5000)
    expect(retryAfterMilliseconds(answer('soon'))).toBe(5000)
  })
  test('a 503 reads as the pause, any other error as itself', () => {
    expect(describeError(new ApiError(503, { code: 'internal', message: 'internal error' }))).toBe(pausedSentence)
    expect(describeError(new ApiError(500, { code: 'internal', message: 'internal error' }))).toBe('internal error')
  })
})

describe('trust', () => {
  test('a run before its queued move shows none', () => {
    expect(trustOf(run({ trust: 'snapshot' }))).toBeUndefined()
  })

  test('a clean run names its branch and the commit, short as the CLI prints it', () => {
    const look = trustOf(run({ queuedAt: at(1), trust: 'clean', trustCommit: '0123456789abcdef0123456789abcdef01234567', trustBranch: 'main' }))
    expect(look?.label).toBe('clean')
    expect(look?.fact).toBe('clean: main at 0123456789ab')
    expect(look?.title).toContain('main')
  })

  test('a snapshot, and a clean run that lacks its commit, read snapshot', () => {
    expect(trustOf(run({ queuedAt: at(1), trust: 'snapshot' }))?.label).toBe('snapshot')
    expect(trustOf(run({ queuedAt: at(1), trust: 'clean', trustCommit: null, trustBranch: 'main' }))?.label).toBe('snapshot')
  })
})
