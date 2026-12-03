// The open-run pages as a model, against the generated client itself (api/runtime.ts
// LiveConnection) on a socket that plays the server: a randomised run of total changes, answers
// in any order, lost sockets and reconnects, with the invariants checked after every step:
// never more than ten subscriptions on the server, never more than one subscribe in flight, and,
// once settled, the list equal to the pages' rows without duplicates. Fixed seeds always run; a
// few random ones too, printed when they fail (BUILDER_MODEL_SEEDS=1,2,3 replays them).
import { expect, test } from 'bun:test'
import { effectScope, nextTick } from 'vue'
import { LiveConnection, type WebSocketLike } from '@/api/runtime'
import { useOpenRuns } from './openRuns'

/** A small, seeded random source (mulberry32). */
function randomSource(seed: number): () => number {
  let state = seed >>> 0
  return () => {
    state = (state + 0x6d2b79f5) >>> 0
    let mixed = Math.imul(state ^ (state >>> 15), 1 | state)
    mixed = (mixed + Math.imul(mixed ^ (mixed >>> 7), 61 | mixed)) ^ mixed
    return ((mixed ^ (mixed >>> 14)) >>> 0) / 4_294_967_296
  }
}

interface Frame { id: string; op: string; target: string; params?: Record<string, string> }

/** The server: subscriptions per socket, subscribes held until the model answers them. */
class Server {
  total = 0
  readonly subscriptions = new Map<string, { params: Record<string, string>; seq: number; socket: ServerSocket }>()
  readonly held: { socket: ServerSocket; frame: Frame }[] = []
  most = { subscriptions: 0, inFlight: 0 }
  private next = 0
  sockets: ServerSocket[] = []

  receive(socket: ServerSocket, frame: Frame): void {
    if (frame.op === 'subscribe') {
      this.held.push({ socket, frame })
      this.most.inFlight = Math.max(this.most.inFlight, this.held.length)
      return
    }
    if (frame.op === 'unsubscribe') this.subscriptions.delete(frame.target) // handled at once, in order
    socket.reply({ id: frame.id, ok: true, status: 200 })
  }

  /** Answers the held subscribe at index. */
  answer(index: number): void {
    const [{ socket, frame }] = this.held.splice(index, 1) as [{ socket: ServerSocket; frame: Frame }]
    if (socket.readyState !== 1) return
    const id = String(++this.next)
    this.subscriptions.set(id, { params: frame.params ?? {}, seq: 0, socket })
    this.most.subscriptions = Math.max(this.most.subscriptions, this.subscriptions.size)
    socket.reply({ id: frame.id, ok: true, status: 200, subscription: id })
    this.push(id)
  }

  push(id: string): void {
    const subscription = this.subscriptions.get(id)
    if (subscription === undefined) return // unsubscribed by the client's answer to an earlier push
    const offset = Number(subscription.params['offset'] ?? 0)
    const limit = Number(subscription.params['limit'] ?? 100)
    const items = Array.from({ length: Math.max(0, Math.min(limit, this.total - offset)) }, (_, index) => ({ id: `run-${offset + index}` }))
    subscription.seq++
    subscription.socket.reply({ sub: id, seq: subscription.seq, kind: 'snapshot', payload: { items, total: this.total, limit, offset } })
  }

  move(total: number): void {
    this.total = total
    for (const id of [...this.subscriptions.keys()]) this.push(id)
  }

  /** The socket is lost: its subscriptions and held subscribes go with it. */
  lose(): void {
    const socket = this.sockets.find((open) => open.readyState === 1)
    if (socket === undefined) return
    socket.readyState = 3
    for (const [id, subscription] of this.subscriptions) if (subscription.socket === socket) this.subscriptions.delete(id)
    for (let index = this.held.length - 1; index >= 0; index--) if (this.held[index]!.socket === socket) this.held.splice(index, 1)
    socket.onclose?.({ code: 1006, reason: 'lost' })
  }

  /** Subscribes in flight now: held ones of open sockets. */
  get inFlight(): number {
    return this.held.filter((held) => held.socket.readyState === 1).length
  }
}

class ServerSocket implements WebSocketLike {
  readyState = 0
  onopen: ((event: unknown) => void) | null = null
  onmessage: ((event: { data: unknown }) => void) | null = null
  onclose: ((event: { code: number; reason: string }) => void) | null = null
  onerror: ((event: unknown) => void) | null = null
  constructor(private readonly server: Server) {
    server.sockets.push(this)
    setTimeout(() => {
      if (this.readyState !== 0) return
      this.readyState = 1
      this.onopen?.({})
    }, 0)
  }
  send(data: string): void {
    if (this.readyState === 1) this.server.receive(this, JSON.parse(data) as Frame)
  }
  reply(frame: unknown): void {
    if (this.readyState === 1) this.onmessage?.({ data: JSON.stringify(frame) })
  }
  close(): void {
    this.readyState = 3
  }
}

const tick = async (): Promise<void> => {
  await new Promise((done) => setTimeout(done, 0))
  await nextTick()
}

const totals = [0, 1, 40, 99, 100, 101, 250, 999, 1000, 1001, 1050, 1100, 2000]

async function model(seed: number, steps: number): Promise<void> {
  const random = randomSource(seed)
  const server = new Server()
  const connection = new LiveConnection({
    url: 'ws://builder.example.com/api/v1/socket', reconnectDelay: 1, maximumReconnectDelay: 2, random: () => 0.5, pingInterval: 3_600_000,
    WebSocket: class extends ServerSocket {
      constructor() {
        super(server)
      }
    },
  })
  const scope = effectScope()
  const open = scope.run(() => useOpenRuns(connection, 100, 10))!
  const check = (step: string): void => {
    expect(server.subscriptions.size, `seed ${seed}, ${step}: subscriptions`).toBeLessThanOrEqual(10)
    expect(server.inFlight, `seed ${seed}, ${step}: subscribes in flight`).toBeLessThanOrEqual(1)
  }
  for (let step = 0; step < steps; step++) {
    const choice = random()
    if (choice < 0.3) server.move(totals[Math.floor(random() * totals.length)]!)
    else if (choice < 0.75 && server.held.length > 0) server.answer(Math.floor(random() * server.held.length))
    else if (choice < 0.8) server.lose()
    await tick()
    check(`step ${step}`)
  }
  // settled: every held subscribe answered until nothing is held for a while
  server.move(totals[Math.floor(random() * totals.length)]!)
  for (let quiet = 0; quiet < 20;) {
    await tick()
    check('settling')
    if (server.held.length > 0) {
      server.answer(0)
      quiet = 0
    } else {
      quiet++
    }
  }
  const pages = Math.min(10, Math.max(1, Math.ceil(server.total / 100)))
  expect(server.subscriptions.size, `seed ${seed}: settled pages`).toBe(pages)
  expect(open.subscriptions.value).toBe(pages)
  expect(open.items.value.map((run) => run.id), `seed ${seed}: settled rows`).toEqual(Array.from({ length: Math.min(server.total, 1000) }, (_, index) => `run-${index}`))
  scope.stop()
  await tick()
  expect(server.subscriptions.size).toBe(0)
  connection.end()
}

const fixed = [1, 7, 42, 2026, 31337]
const extra = process.env['BUILDER_MODEL_SEEDS']?.split(',').map(Number) ?? Array.from({ length: 2 }, () => Math.floor(Math.random() * 2 ** 31))

for (const seed of [...fixed, ...extra]) {
  test(`the open-run pages keep their invariants, seed ${seed}`, async () => {
    try {
      await model(seed, 1500)
    } catch (error) {
      console.error(`open-run model failed with seed ${seed}; replay with BUILDER_MODEL_SEEDS=${seed}`)
      throw error
    }
  }, 60_000)
}
