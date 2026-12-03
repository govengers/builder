import { expect, test } from 'bun:test'
import { effectScope, nextTick } from 'vue'
import type { LiveConnection, LiveListener } from '@/api/runtime'
import { useOpenRuns } from './openRuns'

/** A connection that only counts and drives subscriptions. */
function fakeConnection() {
  const active = new Map<number, { query: Record<string, unknown>; listener: LiveListener<unknown> }>()
  let next = 0
  let most = 0
  const connection = {
    status: 'open',
    subscribe: (_target: unknown, query: Record<string, unknown>, listener: LiveListener<unknown>) => {
      const id = next++
      active.set(id, { query, listener })
      most = Math.max(most, active.size)
      return { unsubscribe: () => active.delete(id) }
    },
    onStatus: () => () => undefined,
  } as unknown as LiveConnection
  /** Answers every open subscription as the server would for that many open runs. */
  const settle = (total: number): void => {
    for (const { query, listener } of [...active.values()]) {
      const offset = Number(query['offset'] ?? 0)
      const items = Array.from({ length: Math.max(0, Math.min(100, total - offset)) }, (_, index) => ({ id: `run-${offset + index}` }))
      listener.next({ data: { items, total, limit: 100, offset }, pending: [], identity: '', cause: 'snapshot' })
    }
  }
  return { connection, active, settle, most: () => most }
}

test('the open runs never take more than ten subscriptions while runs arrive and leave', async () => {
  const fake = fakeConnection()
  const scope = effectScope()
  const open = scope.run(() => useOpenRuns(fake.connection, 100, 10))!
  for (const total of [5, 250, 1050, 999, 1100, 1000, 40, 2000, 0]) {
    for (let round = 0; round < 3; round++) {
      fake.settle(total)
      await nextTick()
    }
    expect(fake.active.size).toBeLessThanOrEqual(10)
    expect(open.subscriptions.value).toBe(Math.min(10, Math.max(1, Math.ceil(total / 100))))
    expect(open.items.value).toHaveLength(Math.min(total, 1000))
    expect(open.total.value).toBe(total)
  }
  expect(fake.most()).toBeLessThanOrEqual(10)
  scope.stop()
  expect(fake.active.size).toBe(0)
})
