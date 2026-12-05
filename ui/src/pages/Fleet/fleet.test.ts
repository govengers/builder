import { expect, test } from 'bun:test'
import { ApiError } from '@/api/runtime'
import type { AgentItem, RunItem } from '@/api/types'
import { pausedSentence } from '@/errors'
import { agentState, forgetFailure, forgettable, runsByAgent } from './fleet'

const agent = (change: Partial<AgentItem>): AgentItem => ({
  id: 'a', name: 'agent-1', session: 's', version: '1', cpus: 4, memoryBytes: 8 << 30, processes: 4096, capacity: 2, generation: 1,
  connectedAt: '2026-12-05T10:00:00Z', disconnectedAt: null, forgottenAt: null, ...change,
})

test('an agent is connected, gone or forgotten by its record; only a gone one may be forgotten', () => {
  expect(agentState(agent({}))).toBe('connected')
  expect(agentState(agent({ disconnectedAt: '2026-12-05T11:00:00Z' }))).toBe('gone')
  expect(agentState(agent({ disconnectedAt: '2026-12-05T11:00:00Z', forgottenAt: '2026-12-05T12:00:00Z' }))).toBe('forgotten')
  expect(forgettable(agent({}))).toBe(false)
  expect(forgettable(agent({ disconnectedAt: '2026-12-05T11:00:00Z' }))).toBe(true)
  expect(forgettable(agent({ disconnectedAt: '2026-12-05T11:00:00Z', forgottenAt: '2026-12-05T12:00:00Z' }))).toBe(false)
})

test('the running runs group by their agent in the order they came; a run without one is left out', () => {
  const run = (id: string, agentId: string | null) => ({ id, agentId }) as RunItem
  const grouped = runsByAgent([run('1', 'a'), run('2', 'b'), run('3', 'a'), run('4', null)])
  expect([...grouped.keys()]).toEqual(['a', 'b'])
  expect(grouped.get('a')!.map((each) => each.id)).toEqual(['1', '3'])
})

test('a refused forget names a connected agent, a missing one and a pause', () => {
  expect(forgetFailure(new ApiError(409, { code: 'conflict', message: 'conflict' }))).toContain('is connected')
  expect(forgetFailure(new ApiError(404, { code: 'not_found', message: 'not found' }))).toBe('That agent is not in the record.')
  expect(forgetFailure(new ApiError(503, { code: 'internal', message: 'internal error' }))).toBe(`The agent was not forgotten: ${pausedSentence}.`)
})
