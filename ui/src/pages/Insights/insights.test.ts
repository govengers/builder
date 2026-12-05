import { expect, test } from 'bun:test'
import type { InsightsItem, InsightsTotal } from '@/api/types'
import { groupOfStage, meanLoop, periodOf, share, stageGroups, timeByGroup } from './insights'

const total = (change: Partial<InsightsTotal>): InsightsTotal => ({
  day: '2026-11-30', runs: 0, green: 0, red: 0, errored: 0, replayed: 0, savedSeconds: 0, timeToVerdictMedianMs: null,
  timeToVerdictPercentile90Ms: null, stages: [], fixLoops: 0, fixLoopSeconds: 0, fixLoopMedianSeconds: null, abandonedLoops: 0, ...change,
})

test('every group of the chart has its own series colour of the palette', () => {
  const colours = stageGroups.map((group) => group.colour)
  expect(new Set(colours).size).toBe(colours.length)
  expect(colours.every((colour) => /^var\(--chart-s[1-6]\)$/.test(colour))).toBe(true)
  expect(new Set(Object.values(groupOfStage))).toEqual(new Set(stageGroups.map((group) => group.key)))
})

test('the stages add up into their groups; the time to verdict counts in none', () => {
  const time = timeByGroup(total({
    stages: [
      { stage: 'queue', milliseconds: 1_800_000, runs: 3 }, { stage: 'slot', milliseconds: 1_800_000, runs: 3 },
      { stage: 'command', milliseconds: 7_200_000, runs: 3 }, { stage: 'verdict', milliseconds: 99_000_000, runs: 3 },
    ],
  }))
  expect(time).toEqual({ intake: 0, queue: 3_600_000, prepare: 0, agent: 0, command: 7_200_000, finish: 0 })
})

test('an agent\'s run counts its unsplit execution on the agent, not in Command or the removal', () => {
  // as an agent's run records it today: intake to deliver, then report up to the leader's receipt of its verdict
  const time = timeByGroup(total({
    stages: [
      { stage: 'intake', milliseconds: 20, runs: 1 }, { stage: 'queue', milliseconds: 40, runs: 1 },
      { stage: 'assign', milliseconds: 5, runs: 1 }, { stage: 'deliver', milliseconds: 10, runs: 1 },
      { stage: 'report', milliseconds: 95_000, runs: 1 }, { stage: 'record', milliseconds: 3, runs: 1 },
    ],
  }))
  expect(time.agent).toBe(95_000)
  expect(time.queue).toBe(55) // queue, assign and deliver: dispatched, before any sandbox
  expect(time.prepare).toBe(0)
  expect(time.command).toBe(0)
  expect(time.finish).toBe(3)
})

test('the period adds up its weeks; the mean loop and the share of nothing are none', () => {
  const insights: InsightsItem = {
    id: 'all', timeZone: 'UTC', days: [],
    weeks: [total({ runs: 3, green: 2, red: 1, fixLoops: 1, fixLoopSeconds: 600 }), total({ runs: 1, errored: 1, replayed: 1, savedSeconds: 90, abandonedLoops: 1, fixLoops: 1, fixLoopSeconds: 1800 })],
  }
  const period = periodOf(insights)
  expect(period).toEqual({ runs: 4, green: 2, red: 1, errored: 1, replayed: 1, savedSeconds: 90, fixLoops: 2, fixLoopSeconds: 2400, abandonedLoops: 1 })
  expect(meanLoop(period.fixLoops, period.fixLoopSeconds)).toBe(1_200_000)
  expect(meanLoop(0, 0)).toBeUndefined()
  expect(share(2, 4)).toBe(50)
  expect(share(1, 0)).toBeUndefined()
})
