import { describe, expect, test } from 'bun:test'
import type { RunItem } from '@/api/types'
import { partBars, partCommandTime, partLabel, partWait } from './parts'

const at = (seconds: number): string => new Date(Date.UTC(2026, 11, 3, 10, 0, seconds)).toISOString()
const t0 = Date.parse(at(0))

function part(change: Partial<RunItem>, stages: Partial<RunItem['stages']> = {}): RunItem {
  return {
    part: 'unit', shardIndex: null, shardTotal: null, state: 'queued', replayed: false, createdAt: at(0), queuedAt: at(0),
    startedAt: null, finishedAt: null, cancelledAt: null, ...change,
    stages: { commandStartedAt: null, commandEndedAt: null, ...stages },
  } as RunItem
}

describe('parts of a split run', () => {
  test('a part is named with its shard only when it has several', () => {
    expect(partLabel(part({}))).toBe('unit')
    expect(partLabel(part({ shardIndex: 1, shardTotal: 1 }))).toBe('unit')
    expect(partLabel(part({ shardIndex: 2, shardTotal: 4 }))).toBe('unit 2/4')
  })

  test('a queued part waits to now and has no command time', () => {
    expect(partWait(part({}), t0 + 3000)).toBe(3000)
    expect(partCommandTime(part({}), t0 + 3000)).toBeUndefined()
    expect(partWait(part({ state: 'waiting', queuedAt: null }), t0 + 3000)).toBeUndefined()
  })

  test('a running part runs to now, an ended one as its sandbox measured it', () => {
    const running = part({ state: 'running', startedAt: at(2) })
    expect(partWait(running, t0 + 9000)).toBe(2000)
    expect(partCommandTime(running, t0 + 9000)).toBe(7000)
    const ended = part({ state: 'finished', startedAt: at(2), finishedAt: at(10) }, { commandStartedAt: at(3), commandEndedAt: at(8) })
    expect(partCommandTime(ended, t0 + 60_000)).toBe(5000)
  })

  test('a part cancelled while queued waited until its cancel', () => {
    const cancelled = part({ state: 'cancelled', cancelledAt: at(4) })
    expect(partWait(cancelled, t0 + 60_000)).toBe(4000)
    expect(partCommandTime(cancelled, t0 + 60_000)).toBeUndefined()
  })

  test('a part answered from the record has no command time', () => {
    expect(partCommandTime(part({ state: 'finished', replayed: true, finishedAt: at(1) }, { commandStartedAt: at(0) }), t0 + 9000)).toBeUndefined()
  })

  test('the bars share one axis to the last end', () => {
    const bars = partBars([
      part({ state: 'finished', startedAt: at(0), finishedAt: at(5) }),
      part({ state: 'running', startedAt: at(5) }),
      part({ state: 'queued', queuedAt: at(5) }),
    ], t0 + 10_000)
    expect(bars).toEqual([
      { offset: 0, waiting: 0, running: 0.5 },
      { offset: 0, waiting: 0.5, running: 0.5 },
      { offset: 0.5, waiting: 0.5, running: 0 },
    ])
  })
})
