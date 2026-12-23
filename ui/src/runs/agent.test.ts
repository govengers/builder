import { expect, test } from 'bun:test'
import { agentLabel } from './agent'

const id = '0192f0aa-0000-7000-8000-00000000abcd'

test("an agent is named by the run's read, and by its short id when an older server sends no name", () => {
  expect(agentLabel(id, 'agent-1')).toBe('agent-1')
  expect(agentLabel(id, undefined)).toBe('agent 0000abcd')
  expect(agentLabel(id, null)).toBe('agent 0000abcd')
})
