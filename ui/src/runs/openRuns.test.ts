// useOpenRuns against the generated client itself (api/runtime.ts LiveConnection) on a socket
// that plays the server: it answers subscribes after a short delay, as the engine runs them on
// their own, and handles an unsubscribe at once, in order, as the engine does. It counts the
// server's subscriptions and the subscribes in flight while the total of open runs moves.
import { expect, test } from 'bun:test'
import { effectScope, nextTick } from 'vue'
import { LiveConnection, type WebSocketLike } from '@/api/runtime'
import { useOpenRuns } from './openRuns'

class Server {
  total = 0
  readonly subscriptions = new Map<string, { params: Record<string, string>; seq: number; socket: ServerSocket }>()
  inFlight = 0
  most = { subscriptions: 0, inFlight: 0 }
  subscribes = 0
  readonly offsets: number[] = []
  unsubscribes = 0
  private next = 0

  receive(socket: ServerSocket, frame: { id: string; op: string; target: string; params?: Record<string, string> }): void {
    if (frame.op === 'unsubscribe') {
      this.subscriptions.delete(frame.target)
      this.unsubscribes++
      socket.reply({ id: frame.id, ok: true, status: 200 })
      return
    }
    if (frame.op !== 'subscribe') {
      socket.reply({ id: frame.id, ok: true, status: 200 })
      return
    }
    this.subscribes++
    this.offsets.push(Number(frame.params?.['offset'] ?? 0))
    this.inFlight++
    this.most.inFlight = Math.max(this.most.inFlight, this.inFlight)
    setTimeout(() => {
      this.inFlight--
      const id = String(++this.next)
      this.subscriptions.set(id, { params: frame.params ?? {}, seq: 0, socket })
      this.most.subscriptions = Math.max(this.most.subscriptions, this.subscriptions.size)
      socket.reply({ id: frame.id, ok: true, status: 200, subscription: id })
      this.snapshot(id)
    }, this.delay())
  }

  /** How long a subscribe takes: varied, as on a busy host, so answers overtake moves. */
  private delay(): number {
    return 1 + ((this.subscribes * 7) % 9)
  }

  snapshot(id: string): void {
    const subscription = this.subscriptions.get(id)
    if (subscription === undefined) return
    const offset = Number(subscription.params['offset'] ?? 0)
    const limit = Number(subscription.params['limit'] ?? 100)
    const items = Array.from({ length: Math.max(0, Math.min(limit, this.total - offset)) }, (_, index) => ({ id: `run-${offset + index}` }))
    subscription.seq++
    subscription.socket.reply({ sub: id, seq: subscription.seq, kind: 'snapshot', payload: { items, total: this.total, limit, offset } })
  }

  /** The total moves: every subscription gets its page again. */
  move(total: number): void {
    this.total = total
    for (const id of [...this.subscriptions.keys()]) this.snapshot(id)
  }
}

class ServerSocket implements WebSocketLike {
  readyState = 0
  onopen: ((event: unknown) => void) | null = null
  onmessage: ((event: { data: unknown }) => void) | null = null
  onclose: ((event: { code: number; reason: string }) => void) | null = null
  onerror: ((event: unknown) => void) | null = null
  constructor(private readonly server: Server) {
    setTimeout(() => {
      this.readyState = 1
      this.onopen?.({})
    }, 0)
  }
  send(data: string): void {
    this.server.receive(this, JSON.parse(data))
  }
  reply(frame: unknown): void {
    this.onmessage?.({ data: JSON.stringify(frame) })
  }
  close(): void {
    this.readyState = 3
  }
}

const settle = async (): Promise<void> => {
  for (let round = 0; round < 60; round++) {
    await new Promise((done) => setTimeout(done, 3))
    await nextTick()
  }
}

test('the open runs keep within ten subscriptions and one subscribe in flight while the total moves', async () => {
  const server = new Server()
  const connection = new LiveConnection({ url: 'ws://builder.example.com/api/v1/socket', WebSocket: class extends ServerSocket { constructor() { super(server) } } })
  const scope = effectScope()
  const open = scope.run(() => useOpenRuns(connection, 100, 10))!
  for (const total of [5, 250, 1050, 999, 1100, 40, 1100, 0]) {
    server.move(total)
    await settle()
    expect(server.subscriptions.size).toBe(Math.min(10, Math.max(1, Math.ceil(total / 100))))
    expect(open.subscriptions.value).toBe(server.subscriptions.size)
    expect(open.items.value).toHaveLength(Math.min(total, 1000))
    expect(open.total.value).toBe(total)
  }
  // the total moving faster than the pages answer: cancellations of unanswered pages count
  for (const total of [1050, 40, 1100, 250, 2000, 30, 1500, 90, 2000]) {
    server.move(total)
    await new Promise((done) => setTimeout(done, 1))
  }
  await settle()
  expect(server.subscriptions.size).toBe(10)
  expect(server.most.subscriptions).toBeLessThanOrEqual(10)
  expect(server.most.inFlight).toBe(1)
  // every page subscribed at its own offset: only the first page ever asked for offset zero
  expect(server.offsets.filter((offset) => offset === 0)).toHaveLength(1)
  expect(server.subscribes - server.unsubscribes).toBe(server.subscriptions.size)
  scope.stop()
  await settle()
  expect(server.subscriptions.size).toBe(0)
  connection.end()
})
