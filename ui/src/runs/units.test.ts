import { describe, expect, test } from 'bun:test'
import { render } from '@/testing/vue'
import type { RunUnitCountsItem, RunUnitItem } from '@/api/types'
import { unitCountsLine, unitHasLog, unitLogState, unitMilliseconds, unitStatus } from './units'

const { default: UnitsList } = await import('@/pages/Run/UnitsList.vue')

const unit = (change: Partial<RunUnitItem>): RunUnitItem => ({
  id: `${change.unit ?? 'example.com/m/a'}#1`, decidedAt: null, agentId: null, agent: '', assignedAt: null,
  unit: 'example.com/m/a', directory: 'a', attempt: 1, state: 'decided', outcome: 'green', source: 'executed', notice: '',
  reusedFrom: null, contradicts: null,
  durationMs: 2000, summary: '', tests: null, failedTests: null, log: null, assignmentId: 'x', ...change,
})
const counts = (change: Partial<RunUnitCountsItem>): RunUnitCountsItem => ({
  queued: 0, running: 0, green: 0, red: 0, errored: 0, cancelled: 0, notCached: 0, compileFailed: 0, noReport: 0, invalidName: 0, ...change,
})

describe('the units of a run', () => {
  test('the status is the outcome once decided, else the state', () => {
    expect(unitStatus(unit({})).word).toBe('ok')
    expect(unitStatus(unit({ state: 'assigned', outcome: '' })).word).toBe('running')
    expect(unitStatus(unit({ state: 'queued', outcome: '' })).word).toBe('queued')
  })

  test('the counts name only what there is', () => {
    expect(unitCountsLine(counts({ red: 1, green: 12, notCached: 2 }))).toBe('1 red · 12 ok · 2 not cached')
  })

  test('the time is the duration once decided, the time since its assignment while it runs', () => {
    const now = Date.parse('2026-01-01T00:00:10Z')
    expect(unitMilliseconds(unit({}), now)).toBe(2000)
    expect(unitMilliseconds(unit({ state: 'assigned', outcome: '', durationMs: null, assignedAt: '2026-01-01T00:00:07Z' }), now)).toBe(3000)
    expect(unitMilliseconds(unit({ state: 'queued', outcome: '', durationMs: null }), now)).toBeNull()
  })

  test('the list shows the agent, a failed test and a compile red\'s output', async () => {
    const html = await render(UnitsList, {
      open: false, now: 0, counts: counts({ red: 2 }),
      units: [
        unit({ outcome: 'red', agent: 'agent-1', tests: { passed: 3, failed: 1, skipped: 0, omitted: 0 }, failedTests: ['TestA/b'] }),
        unit({ unit: 'example.com/m/c', directory: 'c', outcome: 'red', source: 'build', notice: 'compile-failed', durationMs: null, log: 'c.go:1: undefined: x', assignmentId: null }),
      ],
    })

    for (const text of ['2 red', 'on agent-1', '2.0 s', 'TestA/b', '3 passed, 1 failed', 'compile failed', 'c.go:1: undefined: x']) expect(html).toContain(text)
    expect(html).not.toContain('First failure')
    expect(html).not.toContain('not listed')
  })

  test('the first failure stands above the units, and what a read leaves out is counted', async () => {
    const html = await render(UnitsList, {
      open: true, now: 0, counts: counts({ red: 1, green: 300 }), units: [unit({ outcome: 'red' })],
      firstFailure: { unit: 'example.com/m/a', attempt: 2, tests: ['TestA'], willRetry: true },
    })

    expect(html).toContain('First failure: example.com/m/a, attempt 2, runs again')
    expect(html).toContain('TestA')
    expect(html).toContain('300 more are not listed')
  })

  test('a log opens for what an agent holds or held and for what was decided without one', () => {
    expect(unitHasLog(unit({ state: 'assigned', outcome: '' }))).toBe(true)
    expect(unitHasLog(unit({ assignmentId: null }))).toBe(true)
    expect(unitHasLog(unit({ state: 'queued', outcome: '' }))).toBe(false)
    expect(unitLogState(unit({ state: 'assigned' }))).toBe('running')
    expect(unitLogState(unit({}))).toBe('finished')
  })

  test('without units it says whether they are still to come', async () => {
    expect(await render(UnitsList, { units: [], counts: counts({}), now: 0, open: true })).toContain('once the build ends')
    expect(await render(UnitsList, { units: [], counts: counts({}), now: 0, open: false })).toContain('has no unit')
  })
})
