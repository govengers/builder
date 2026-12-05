// The open-run pages as a model, against the generated client itself (api/runtime.ts
// LiveConnection) on a socket that plays the server, on a clock the model moves: a randomised run
// of total changes, answers in any order, refusals, error pushes, silences that run into the
// client's deadline, Retry, lost sockets and reconnects, with the invariants checked after every
// step against the fake server's own count: never more than ten subscriptions on the server and
// never more than one subscribe held unanswered, and, once settled, the list equal to the pages'
// rows without duplicates. Fixed seeds always run; a
// few random ones too, printed when they fail (BUILDER_MODEL_SEEDS=1,2,3 replays them).
import { expect, test } from 'bun:test'
import { effectScope, nextTick } from 'vue'
import { LiveConnection, type Clock, type WebSocketLike } from '@/api/runtime'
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

/** A clock the model moves: the client's deadlines, reconnect delays and pings run on it. */
class ManualClock implements Clock {
  private time = 0
  private timers: { at: number; callback: () => void; handle: number }[] = []
  private next = 0
  now(): number {
    return this.time
  }
  setTimeout(callback: () => void, milliseconds: number): unknown {
    const handle = ++this.next
    this.timers.push({ at: this.time + milliseconds, callback, handle })
    return handle
  }
  clearTimeout(handle: unknown): void {
    this.timers = this.timers.filter((timer) => timer.handle !== handle)
  }
  /** Moves the time on and runs every timer due, in order. */
  advance(milliseconds: number): void {
    this.time += milliseconds
    for (;;) {
      const due = this.timers.filter((timer) => timer.at <= this.time).sort((a, b) => a.at - b.at)[0]
      if (due === undefined) return
      this.timers = this.timers.filter((timer) => timer !== due)
      due.callback()
    }
  }
}

/** The server: subscriptions per socket, subscribes held until the model answers them. */
class Server {
  total = 0
  readonly subscriptions = new Map<string, { params: Record<string, string>; seq: number; socket: ServerSocket }>()
  readonly held: { socket: ServerSocket; frame: Frame }[] = []
  most = { subscriptions: 0, inFlight: 0 }
  private next = 0
  sockets: ServerSocket[] = []
  constructor(private readonly random: () => number) {}

  receive(socket: ServerSocket, frame: Frame): void {
    if (frame.op === 'subscribe') {
      this.held.push({ socket, frame })
      this.most.inFlight = Math.max(this.most.inFlight, this.held.length)
      return
    }
    if (frame.op === 'unsubscribe') {
      // handled at once, in order; the answer may be a refusal (an unknown subscription) or none
      this.subscriptions.delete(frame.target)
      const answer = this.random()
      if (answer < 0.1) socket.reply({ id: frame.id, ok: false, status: 404, error: { code: 'not_found', message: 'no such subscription' } })
      else if (answer < 0.8) socket.reply({ id: frame.id, ok: true, status: 200 })
      return
    }
    socket.reply({ id: frame.id, ok: true, status: 200 })
  }

  /** Refuses the held subscribe at index: the server holds nothing for it. */
  refuse(index: number): void {
    const [{ socket, frame }] = this.held.splice(index, 1) as [{ socket: ServerSocket; frame: Frame }]
    socket.reply({ id: frame.id, ok: false, status: 400, error: { code: 'invalid_request', message: 'refused by the model' } })
  }

  /** Ends a live subscription with an error push, as the engine does when its read fails. */
  failPush(index: number): void {
    const id = [...this.subscriptions.keys()][index]
    if (id === undefined) return
    const subscription = this.subscriptions.get(id)!
    this.subscriptions.delete(id)
    subscription.seq++
    subscription.socket.reply({ sub: id, seq: subscription.seq, kind: 'error', payload: { code: 'internal', message: 'failed by the model' } })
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

  /** The socket is lost under the client: its subscriptions and held subscribes go with it. */
  lose(): void {
    const socket = this.sockets.find((open) => open.readyState === 1)
    if (socket === undefined) return
    this.drop(socket)
    socket.readyState = 3
    socket.onclose?.({ code: 1006, reason: 'lost' })
  }

  /** The server ends what a socket that went held, as the engine does. */
  drop(socket: ServerSocket): void {
    for (const [id, subscription] of this.subscriptions) if (subscription.socket === socket) this.subscriptions.delete(id)
    for (let index = this.held.length - 1; index >= 0; index--) if (this.held[index]!.socket === socket) this.held.splice(index, 1)
  }

  /** What socket.ts's replaceSockets does: the client closes its open socket. */
  replace(): void {
    for (const socket of this.sockets) if (socket.readyState === 1) socket.close(4000)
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
  /** The client closes the socket (it replaces it, socket.ts): as in a browser, its close event follows. */
  close(code = 1000): void {
    if (this.readyState === 3) return
    this.server.drop(this)
    this.readyState = 3
    const onclose = this.onclose
    if (onclose !== null) setTimeout(() => onclose({ code, reason: 'closed by the client' }), 0)
  }
}

const tick = async (): Promise<void> => {
  await new Promise((done) => setTimeout(done, 0))
  await nextTick()
}

/** The client's deadline of a request in the model. */
const deadline = 1000

const totals = [0, 1, 40, 99, 100, 101, 250, 999, 1000, 1001, 1050, 1100, 2000]

async function model(seed: number, steps: number): Promise<void> {
  const random = randomSource(seed)
  const server = new Server(random)
  const clock = new ManualClock()
  const connection = new LiveConnection({
    url: 'ws://builder.example.com/api/v1/socket', reconnectDelay: 1, maximumReconnectDelay: 2, random: () => 0.5, pingInterval: 3_600_000,
    requestTimeout: deadline, clock,
    WebSocket: class extends ServerSocket {
      constructor() {
        super(server)
      }
    },
  })
  const scope = effectScope()
  // the client replaces its socket as socket.ts does; the server ends what that socket held
  const open = scope.run(() => useOpenRuns(connection, 100, 10, () => server.replace(), { clock, random: () => 0.5, recoveryDelay: 10, maximumRecoveryDelay: 80 }))!
  const check = (step: string): void => {
    expect(server.subscriptions.size, `seed ${seed}, ${step}: subscriptions`).toBeLessThanOrEqual(10)
    expect(server.inFlight, `seed ${seed}, ${step}: subscribes in flight`).toBeLessThanOrEqual(1)
  }
  for (let step = 0; step < steps; step++) {
    const choice = random()
    if (choice < 0.25) server.move(totals[Math.floor(random() * totals.length)]!)
    else if (choice < 0.6 && server.held.length > 0) server.answer(Math.floor(random() * server.held.length))
    else if (choice < 0.66 && server.held.length > 0) server.refuse(Math.floor(random() * server.held.length))
    else if (choice < 0.7) server.failPush(Math.floor(random() * 10))
    else if (choice < 0.76) clock.advance(deadline + 1) // silence on a healthy socket: held subscribes run into the deadline
    else if (choice < 0.84) open.retry()
    else if (choice < 0.88) server.lose()
    else clock.advance(5) // reconnect delays
    await tick()
    check(`step ${step}`)
  }
  // settled on the socket the run left, no loss: every held subscribe answered and every refused
  // page retried, until nothing is held for a while; an unanswered page recovers by itself
  server.move(totals[Math.floor(random() * totals.length)]!)
  for (let quiet = 0; quiet < 20;) {
    clock.advance(5)
    await tick()
    check('settling')
    if (server.held.length > 0) {
      server.answer(0)
      quiet = 0
    } else {
      open.retry()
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

test('a first page whose subscribe runs into the deadline on a healthy socket recovers by itself', async () => {
  const server = new Server(() => 0.5)
  const clock = new ManualClock()
  const connection = new LiveConnection({
    url: 'ws://builder.example.com/api/v1/socket', reconnectDelay: 1, maximumReconnectDelay: 2, random: () => 0.5, pingInterval: 3_600_000,
    requestTimeout: deadline, clock,
    WebSocket: class extends ServerSocket {
      constructor() {
        super(server)
      }
    },
  })
  server.total = 150
  const scope = effectScope()
  const open = scope.run(() => useOpenRuns(connection, 100, 10, () => server.replace(), { clock, random: () => 0.5, recoveryDelay: 10, maximumRecoveryDelay: 80 }))!
  await tick()
  expect(server.held).toHaveLength(1)
  const socketsBefore = server.sockets.length
  clock.advance(deadline + 1) // the server stays silent; the socket itself is healthy
  await tick()
  // the socket was replaced: after the client's backoff the first page asks again, then the second
  for (let round = 0; round < 10 && server.subscriptions.size < 2; round++) {
    clock.advance(5)
    await tick()
    if (server.held.length > 0) server.answer(0)
    await tick()
  }
  expect(server.sockets.length, 'the socket was replaced').toBe(socketsBefore + 1)
  expect(server.subscriptions.size).toBe(2)
  expect(open.items.value).toHaveLength(150)
  expect(open.error.value).toBeUndefined()
  scope.stop()
  connection.end()
})

test('a deadline, a late success and 120 retries leave the list recovered within the bounds', async () => {
  const server = new Server(() => 0.5)
  const clock = new ManualClock()
  const connection = new LiveConnection({
    url: 'ws://builder.example.com/api/v1/socket', reconnectDelay: 1, maximumReconnectDelay: 2, random: () => 0.5, pingInterval: 3_600_000,
    requestTimeout: deadline, clock,
    WebSocket: class extends ServerSocket {
      constructor() {
        super(server)
      }
    },
  })
  server.total = 250
  const scope = effectScope()
  const open = scope.run(() => useOpenRuns(connection, 100, 10, () => server.replace(), { clock, random: () => 0.5, recoveryDelay: 10, maximumRecoveryDelay: 80 }))!
  await tick()
  clock.advance(deadline + 1) // the first subscribe runs into the deadline on a healthy socket
  if (server.held.length > 0) server.answer(0) // and succeeds late, which the client unsubscribes
  for (let retry = 0; retry < 120; retry++) {
    open.retry()
    clock.advance(1)
    await tick()
    expect(server.subscriptions.size).toBeLessThanOrEqual(10)
    expect(server.inFlight).toBeLessThanOrEqual(1)
    if (server.held.length > 0 && retry % 3 === 0) server.answer(0)
  }
  for (let round = 0; round < 20; round++) {
    clock.advance(5)
    await tick()
    if (server.held.length > 0) server.answer(0)
  }
  expect(server.subscriptions.size).toBe(3)
  expect(open.items.value).toHaveLength(250)
  expect(open.error.value).toBeUndefined()
  scope.stop()
  connection.end()
})

test('a server that never answers gets replacements at growing intervals up to the cap, and one answer resets them', async () => {
  const server = new Server(() => 0.5)
  const clock = new ManualClock()
  const arrivals: number[] = []
  const replacements: number[] = []
  const receive = server.receive.bind(server)
  server.receive = (socket, frame) => {
    if (frame.op === 'subscribe') arrivals.push(clock.now())
    receive(socket, frame)
  }
  const connection = new LiveConnection({
    url: 'ws://builder.example.com/api/v1/socket', reconnectDelay: 1, maximumReconnectDelay: 2, random: () => 0.5, pingInterval: 3_600_000,
    requestTimeout: deadline, clock,
    WebSocket: class extends ServerSocket {
      constructor() {
        super(server)
      }
    },
  })
  const scope = effectScope()
  const open = scope.run(() => useOpenRuns(connection, 100, 10, () => {
    replacements.push(clock.now())
    server.replace()
  }, { clock, random: () => 1, recoveryDelay: 100, maximumRecoveryDelay: 800 }))!
  /** Moves the clock in small steps until there are `count` subscribe arrivals. */
  const until = async (count: number): Promise<void> => {
    for (let step = 0; arrivals.length < count && step < 5000; step++) {
      clock.advance(5)
      await tick()
    }
    expect(arrivals.length).toBe(count)
  }
  await tick()
  await until(1)
  // silent: each subscribe runs into the deadline, the socket is replaced, the next waits longer
  await until(7)
  const waits = replacements.slice(0, 6).map((replaced, index) => arrivals[index + 1]! - replaced)
  for (const [index, wait] of waits.entries()) {
    const expected = Math.min(800, 100 * 2 ** index)
    expect(wait, `wait ${index}`).toBeGreaterThanOrEqual(expected)
    expect(wait, `wait ${index}`).toBeLessThan(expected + 20)
  }
  // while it waits, the list says why: the last error stays, no skeleton
  expect(open.error.value?.message).toContain('no answer')
  expect(open.loading.value).toBe(false)
  // one answer resets the waits: the next silence waits the first delay again
  server.answer(0)
  await tick()
  expect(open.error.value).toBeUndefined()
  server.lose()
  await until(8)
  clock.advance(deadline + 1)
  await tick()
  await until(9)
  const reset = arrivals[8]! - replacements[replacements.length - 1]!
  expect(reset).toBeGreaterThanOrEqual(100)
  expect(reset).toBeLessThan(120)
  scope.stop()
  connection.end()
})

test('after a second page runs into its deadline no subscribe of the list reaches the server before the recovery delay', async () => {
  const server = new Server(() => 0.5)
  const clock = new ManualClock()
  const arrivals: { at: number; offset: number }[] = []
  const receive = server.receive.bind(server)
  server.receive = (socket, frame) => {
    if (frame.op === 'subscribe') arrivals.push({ at: clock.now(), offset: Number(frame.params?.['offset'] ?? 0) })
    receive(socket, frame)
  }
  const connection = new LiveConnection({
    url: 'ws://builder.example.com/api/v1/socket', reconnectDelay: 1, maximumReconnectDelay: 2, random: () => 0.5, pingInterval: 3_600_000,
    requestTimeout: deadline, clock,
    WebSocket: class extends ServerSocket {
      constructor() {
        super(server)
      }
    },
  })
  server.total = 150
  let replacedAt = -1
  const scope = effectScope()
  const open = scope.run(() => useOpenRuns(connection, 100, 10, () => {
    replacedAt = clock.now()
    server.replace()
  }, { clock, random: () => 1, recoveryDelay: 1000, maximumRecoveryDelay: 30_000 }))!
  await tick()
  server.answer(0) // the first page answers
  await tick()
  expect(arrivals.map((arrival) => arrival.offset)).toEqual([0, 100])
  clock.advance(deadline + 1) // the second page runs into its deadline: the socket is replaced
  await tick()
  expect(replacedAt).toBeGreaterThan(0)
  // the client reconnects at once with its own backoff, but nothing of the list goes out on it
  for (let step = 0; step < 199; step++) {
    clock.advance(5)
    await tick()
  }
  expect(clock.now() - replacedAt).toBeLessThan(1000)
  expect(arrivals).toHaveLength(2)
  expect(open.error.value?.message).toContain('no answer')
  // the delay expires: the first page first, the second once it answered
  clock.advance(10)
  await tick()
  expect(arrivals).toHaveLength(3)
  expect(arrivals[2]).toEqual({ at: arrivals[2]!.at, offset: 0 })
  expect(arrivals[2]!.at - replacedAt).toBeGreaterThanOrEqual(1000)
  server.answer(0)
  await tick()
  expect(arrivals.map((arrival) => arrival.offset)).toEqual([0, 100, 0, 100])
  server.answer(0)
  await tick()
  expect(open.items.value).toHaveLength(150)
  expect(open.error.value).toBeUndefined()
  scope.stop()
  connection.end()
})

test('a silent second page keeps the error shown and the waits growing to the cap', async () => {
  const server = new Server(() => 0.5)
  const clock = new ManualClock()
  const firstPages: number[] = []
  const replacements: number[] = []
  const receive = server.receive.bind(server)
  server.receive = (socket, frame) => {
    if (frame.op === 'subscribe' && (frame.params?.['offset'] ?? '0') === '0') firstPages.push(clock.now())
    receive(socket, frame)
  }
  const connection = new LiveConnection({
    url: 'ws://builder.example.com/api/v1/socket', reconnectDelay: 1, maximumReconnectDelay: 2, random: () => 0.5, pingInterval: 3_600_000,
    requestTimeout: deadline, clock,
    WebSocket: class extends ServerSocket {
      constructor() {
        super(server)
      }
    },
  })
  server.total = 250
  const scope = effectScope()
  const open = scope.run(() => useOpenRuns(connection, 100, 10, () => {
    replacements.push(clock.now())
    server.replace()
  }, { clock, random: () => 1, recoveryDelay: 100, maximumRecoveryDelay: 800 }))!
  // the server answers every first page at once and never the second
  for (let step = 0; step < 4000 && firstPages.length < 7; step++) {
    const index = server.held.findIndex((held) => (held.frame.params?.['offset'] ?? '0') === '0')
    if (index !== -1) server.answer(index)
    clock.advance(5)
    await tick()
    if (replacements.length > 0) expect(open.error.value, `step ${step}`).toBeDefined()
  }
  expect(firstPages.length).toBe(7)
  const waits = replacements.slice(0, 6).map((replaced, index) => firstPages[index + 1]! - replaced)
  for (const [index, wait] of waits.entries()) {
    const expected = Math.min(800, 100 * 2 ** index)
    expect(wait, `wait ${index}`).toBeGreaterThanOrEqual(expected)
    expect(wait, `wait ${index}`).toBeLessThan(expected + 20)
  }
  expect(open.items.value.length).toBeLessThan(250)
  scope.stop()
  connection.end()
})
