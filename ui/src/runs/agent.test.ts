import { expect, test } from 'bun:test'
import type { AgentItem } from '@/api/types'
import { agentLabel } from './agent'

const id = '0192f0aa-0000-7000-8000-00000000abcd'
const listed = { id, name: 'agent-1' } as AgentItem

test('an admin sees the agent\'s name, a member its id, and an agent no longer listed its id too', () => {
  expect(agentLabel(id, [listed])).toBe('agent-1')
  expect(agentLabel(id, undefined)).toBe('agent 0000abcd') // a member reads no agents
  expect(agentLabel(id, [{ ...listed, id: '0192f0aa-0000-7000-8000-0000000000ff' }])).toBe('agent 0000abcd')
  expect(agentLabel(id, [])).toBe('agent 0000abcd') // the list still loading
})
