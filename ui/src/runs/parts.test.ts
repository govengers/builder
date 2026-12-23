import { describe, expect, test } from 'bun:test'
import type { RunItem } from '@/api/types'
import { noParts, partBars, partCommandTime, partFacts, partLabel, partWait } from './parts'

const at = (seconds: number): string => new Date(Date.UTC(2026, 11, 3, 10, 0, seconds)).toISOString()
const t0 = Date.parse(at(0))

function part(change: Partial<RunItem>): RunItem {
  return {
    part: 'unit', shardIndex: null, shardTotal: null, state: 'queued', replayed: false, createdAt: at(0), queuedAt: at(0),
    startedAt: null, finishedAt: null, cancelledAt: null, agentId: null, stageDurations: null, ...change,
    stages: { slotGrantedAt: null, ...change.stages },
  } as RunItem
}

describe('parts of a split run', () => {
  test('a part is named with its shard only when it has several', () => {
    expect(partLabel(part({}))).toBe('unit')
    expect(partLabel(part({ shardIndex: 1, shardTotal: 1 }))).toBe('unit')
    expect(partLabel(part({ shardIndex: 2, shardTotal: 4 }))).toBe('unit 2/4')
  })

  const name = (id: string): string => `name of ${id}`
  const claimThenCommand: RunItem['stageDurations'] = [{ stage: 'claim', milliseconds: 40_000 }, { stage: 'command', milliseconds: 2000 }]

  test('a queued part waits to now and ran nothing', () => {
    expect(partWait(part({}), t0 + 3000)).toBe(3000)
    expect(partFacts(part({}), t0 + 3000, name)).toEqual(['waited 3.0 s'])
    expect(partWait(part({ state: 'waiting', queuedAt: null }), t0 + 3000)).toBeUndefined()
  })

  test('a part waits until its slot, not until its start', () => {
    const granted = part({ state: 'running', startedAt: at(8), stages: { slotGrantedAt: at(1) } as RunItem['stages'] })
    expect(partWait(granted, t0 + 9000)).toBe(1000)
    expect(partBars([granted], t0 + 10_000)).toEqual([{ offset: 0, waiting: 0.1, running: 0.9 }])
  })

  test('a running part counts from its start, which is not called its command', () => {
    const running = part({ state: 'running', startedAt: at(2), agentId: 'a1' })
    expect(partFacts(running, t0 + 9000, name)).toEqual(['elapsed 7.0 s', 'waited 2.0 s', 'name of a1'])
  })

  test('an ended part of an agent ran its command stage, not its time from start to end', () => {
    const ended = part({ state: 'finished', startedAt: at(2), finishedAt: at(47), stageDurations: claimThenCommand })
    expect(partCommandTime(ended)).toBe(2000)
    expect(partFacts(ended, t0 + 60_000, name)).toEqual(['ran 2.0 s', 'waited 2.0 s'])
  })

  test('a part that ended before its command ran nothing', () => {
    const errored = part({ state: 'finished', startedAt: at(2), finishedAt: at(32), stageDurations: [{ stage: 'claim', milliseconds: 30_000 }] })
    expect(partFacts(errored, t0 + 60_000, name)).toEqual(['waited 2.0 s'])
  })

  test('a part cancelled while queued waited until its cancel', () => {
    const cancelled = part({ state: 'cancelled', cancelledAt: at(4) })
    expect(partWait(cancelled, t0 + 60_000)).toBe(4000)
    expect(partCommandTime(cancelled)).toBeUndefined()
  })

  test('a part answered from the record says so and neither ran nor waited', () => {
    const replayed = part({ state: 'finished', replayed: true, finishedAt: at(1), stageDurations: claimThenCommand })
    expect(partFacts(replayed, t0 + 9000, name)).toEqual(['from the record'])
  })

  test('a split run without parts says whether any can come', () => {
    expect(noParts(true)).toBe('The parts start when the run is queued.')
    expect(noParts(false)).toBe('No part of this run was started.')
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
