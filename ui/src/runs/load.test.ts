import { expect, test } from 'bun:test'
import type { RunLoad } from '@/api/types'
import { loadFacts } from './load'

const unknown: RunLoad = {
  cpuSeconds: null, cpuLimit: null, throttledSeconds: null, throttledPercent: null, cpuWaitSeconds: null,
  memoryWaitSeconds: null, ioWaitSeconds: null, memoryPeakBytes: null, memoryLimitBytes: null, neighbours: null,
}

test('a run without load, or with nothing known of it, has no load facts', () => {
  expect(loadFacts({ load: null })).toEqual([])
  expect(loadFacts({ load: unknown })).toEqual([])
})

test('the known figures are the facts, an unknown one is left out', () => {
  const facts = loadFacts({ load: { ...unknown, cpuSeconds: 18.54, cpuLimit: 2, throttledSeconds: 6, throttledPercent: 45.2, ioWaitSeconds: 0.4, neighbours: 0 } })
  expect(facts).toEqual([
    ['CPU used', '18.5 s, limit 2 CPUs'],
    ['Throttled', '6 s, 45 % of periods'],
    ['Waited for', 'IO 0.4 s'],
    ['Neighbours', '0'],
  ])
})
