import { expect, test } from 'bun:test'
import { barPath, durationTick, durationTicks, labelled, segmentsOf, ticks } from './chart'

test('the scale has round ticks from zero past the largest value', () => {
  expect(ticks(9)).toEqual([0, 2.5, 5, 7.5, 10])
  expect(ticks(120)).toEqual([0, 50, 100, 150])
  expect(ticks(0)).toEqual([0, 1])
  // a count has whole ticks only: never 0.25 or 2.5
  expect(ticks(1, true)).toEqual([0, 1])
  expect(ticks(3, true)).toEqual([0, 1, 2, 3])
  expect(ticks(9, true)).toEqual([0, 5, 10])
})

test('at most about eight category labels show, the last always', () => {
  expect([...labelled(4)].sort((a, b) => a - b)).toEqual([0, 1, 2, 3])
  const many = labelled(56)
  expect(many.has(55)).toBe(true)
  expect(many.size).toBeLessThanOrEqual(8)
})

test('a bar is rounded at its data end only, never more than it is tall', () => {
  expect(barPath(0, 10, 20, 50, 4)).toBe('M0,50V14Q0,10 4,10H16Q20,10 20,14V50Z')
  expect(barPath(0, 49, 20, 50, 4)).toBe('M0,50V50Q0,49 1,49H19Q20,49 20,50V50Z')
})

test('a line breaks at every gap, and an isolated day is a run of its own', () => {
  expect(segmentsOf([100, null, 200, null, 300])).toEqual([[0], [2], [4]])
  expect(segmentsOf([1, 2, null, null, 3, 4])).toEqual([[0, 1], [4, 5]])
  expect(segmentsOf([null, null])).toEqual([])
})

test('a duration tick has the precision of its step: a fine scale never reads 0.0 s throughout', () => {
  const clock = (milliseconds: number): string => `clock ${milliseconds}`
  const scale = ticks(80) // the time to verdict of quick runs: every tick under 0.1 s
  const fine = scale.map((tick) => durationTick(tick, scale[1]! - scale[0]!, clock))
  expect(fine).toEqual(['0 ms', '20 ms', '40 ms', '60 ms', '80 ms'])
  expect(new Set(fine).size).toBe(fine.length)
  expect(durationTick(7.5, 2.5, clock)).toBe('7.5 ms')
  expect(durationTick(750, 250, clock)).toBe('750 ms')
  expect(durationTick(2500, 2500, clock)).toBe('2.5 s')
  expect(durationTick(30_000, 10_000, clock)).toBe('30 s')
  expect(durationTick(600_000, 300_000, clock)).toBe('10 min')
  expect(durationTick(5_400_000, 1_800_000, clock)).toBe('1 h 30 min')
  expect(durationTick(7_200_000, 3_600_000, clock)).toBe('2 h')
})

test('a duration scale from a minute\'s step on has whole minutes or hours, never 3 min 20 s', () => {
  const minute = 60_000
  const saved = durationTicks(10 * minute) // the time saved by replay of a week
  expect(saved).toEqual([0, 5, 10].map((count) => count * minute))
  expect(saved.map((tick) => durationTick(tick, saved[1]!, String))).toEqual(['0 min', '5 min', '10 min'])
  expect(durationTicks(3 * 60 * minute)).toEqual([0, 1, 2, 3].map((count) => count * 60 * minute))
  expect(durationTicks(80)).toEqual(ticks(80)) // under a minute's step, the decimal ticks
  // a rough step under a minute whose decimal step is 100 s: whole minutes, not 1 min 40 s and 3 min 20 s
  const boundary = durationTicks(220_000)
  expect(boundary).toEqual([0, 1, 2, 3, 4].map((count) => count * minute))
  expect(boundary.map((tick) => durationTick(tick, boundary[1]!, String))).toEqual(['0 min', '1 min', '2 min', '3 min', '4 min'])
})
