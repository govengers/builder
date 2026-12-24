import { expect, test } from 'bun:test'
import { ApiError } from '@/api/runtime'
import type { AgentItem, RunItem } from '@/api/types'
import { pausedSentence } from '@/errors'
import { agentState, forgetFailure, forgettable, projectsLine, runsByAgent, slotsLine, withoutRoom } from './fleet'

const agent = (change: Partial<AgentItem>): AgentItem => ({
  id: 'a', name: 'agent-1', session: 's', version: '1', runtime: 'docker', projects: [], keyProjects: [], unknownProjects: [], cpus: 4, memoryBytes: 8 << 30, processes: 4096, capacity: 2, generation: 1,
  connectedAt: '2026-12-05T10:00:00Z', disconnectedAt: null, forgottenAt: null, pulling: [], noRoom: false, unprepared: '', ...change,
})

test('an agent is connected, gone or forgotten by its record; only a gone one may be forgotten', () => {
  expect(agentState(agent({}))).toBe('connected')
  expect(agentState(agent({ capacity: 0 }))).toBe('draining')
  expect(agentState(agent({ noRoom: true }))).toBe('noRoom')
  expect(agentState(agent({ noRoom: true, disconnectedAt: '2026-12-05T11:00:00Z' }))).toBe('gone')
  expect(withoutRoom([agent({}), agent({ name: 'full', noRoom: true }), agent({ name: 'foreign', noRoom: true, projects: ['other'] })], 'mine')).toEqual(['full'])
  expect(agentState(agent({ capacity: 0, disconnectedAt: '2026-12-05T11:00:00Z' }))).toBe('gone')
  expect(agentState(agent({ disconnectedAt: '2026-12-05T11:00:00Z' }))).toBe('gone')
  expect(agentState(agent({ disconnectedAt: '2026-12-05T11:00:00Z', forgottenAt: '2026-12-05T12:00:00Z' }))).toBe('forgotten')
  // a forget writes its own disconnect when none was written: the same instant
  expect(agentState(agent({ disconnectedAt: '2026-12-05T12:00:00Z', forgottenAt: '2026-12-05T12:00:00Z' }))).toBe('forgotten')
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

test('a forgotten agent that comes back is connected, and gone (forgettable anew) once that connection ends', () => {
  const forgotten = agent({ connectedAt: '2026-12-05T10:00:00Z', disconnectedAt: '2026-12-05T11:00:00Z', forgottenAt: '2026-12-05T12:00:00Z' })
  const back = { ...forgotten, connectedAt: '2026-12-05T13:00:00Z', disconnectedAt: null, generation: 2 } // its hello clears the disconnect
  expect(agentState(back)).toBe('connected')
  expect(forgettable(back)).toBe(false)
  const goneAgain = { ...back, disconnectedAt: '2026-12-05T14:00:00Z' }
  expect(agentState(goneAgain)).toBe('gone')
  expect(forgettable(goneAgain)).toBe(true)
})

test('an agent\'s slots line is exact while every running run is held, and says what is shown once the list is cut', () => {
  // three agents, the list cut at two runs: the oldest of all agents, so agent c shows none of its runs
  const run = (id: string, agentId: string) => ({ id, agentId }) as RunItem
  const held = runsByAgent([run('1', 'a'), run('2', 'b')])
  expect(slotsLine(1, 0, false)).toBe('1 running, takes none')
  expect(slotsLine(held.get('a')?.length ?? 0, 2, false)).toBe('1 of 2 slots running')
  expect(slotsLine(held.get('c')?.length ?? 0, 2, true)).toBe('0 running shown, of 2 slots')
})

test('a restricted agent\'s projects are named, one no project has said to be unknown', () => {
  expect(projectsLine(agent({ projects: ['one', 'two'], unknownProjects: ['two'] }))).toBe('only one, two (no such project)')
})

test('a bound key leaves an agent less than every project, and the line says why', () => {
  expect(projectsLine(agent({ keyProjects: ['one'] }))).toBe('only one (its key is bound to them)')
  expect(projectsLine(agent({ projects: ['one'], keyProjects: ['one', 'two'] }))).toBe('only one')
  expect(projectsLine(agent({ projects: ['one', 'three'], keyProjects: ['one'] }))).toBe('only one (PROJECTS names one, three; its key allows one)')
  expect(projectsLine(agent({ projects: ['three'], keyProjects: ['one'] }))).toBe('no project (PROJECTS names three; its key allows one)')
  expect(withoutRoom([agent({ name: 'bound', noRoom: true, keyProjects: ['other'] }), agent({ name: 'mine', noRoom: true, keyProjects: ['mine'] })], 'mine')).toEqual(['mine'])
})
