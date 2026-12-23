import { describe, expect, test } from 'bun:test'
import { LiveConnection, type WebSocketLike } from '@/api/runtime'
import { live } from '@/api/api'
import { livePingMilliseconds, pair } from '@/session'
import { effectScope } from 'vue'
import { useLogStream } from './follow'
import { ManualClock } from '@/testing/clock'
import { backoff, LogStream, onLiveOpened, parseEnd, type LogEnd, type LogStatus, type LogStreamOptions, type SocketLike } from './stream'

/** A fake WebSocket the test drives: open, frames, close. */
class FakeSocket implements SocketLike {
  binaryType = 'blob'
  onopen: ((event: unknown) => void) | null = null
  onmessage: ((event: { data: unknown }) => void) | null = null
  onclose: ((event: { code: number; reason?: string }) => void) | null = null
  onerror: ((event: unknown) => void) | null = null
  closed: number | undefined
  constructor(readonly url: string) {}
  open(): void { this.onopen?.({}) }
  send(data: unknown): void { this.onmessage?.({ data }) }
  drop(code = 1006, reason = ''): void { this.onclose?.({ code, reason }) }
  close(code?: number): void { this.closed = code ?? 1005 }
}

function harness(probeStatus = 200, make: (options: LogStreamOptions) => LogStream = (options) => new LogStream(options)) {
  const sockets: FakeSocket[] = []
  const timers: { milliseconds: number; run: () => void }[] = []
  const bytes: number[] = []
  const ends: LogEnd[] = []
  const statuses: LogStatus[] = []
  const probes: string[] = []
  const stream = make({
    runID: 'run-1',
    origin: { protocol: 'https:', host: 'builder.example.com' },
    onBytes: (chunk, offset) => { bytes.push(...chunk); expect(offset).toBe(bytes.length) },
    onEnd: (end) => ends.push(end),
    onStatus: (status) => statuses.push(status),
    connect: (url) => { const socket = new FakeSocket(url); sockets.push(socket); return socket },
    probe: async (url) => { probes.push(url); return probeStatus },
    delay: (milliseconds, run) => { timers.push({ milliseconds, run }); return () => undefined },
  })
  const last = (): FakeSocket => sockets[sockets.length - 1]!
  return { stream, sockets, timers, bytes, ends, statuses, probes, last }
}

const frame = (...values: number[]): ArrayBuffer => new Uint8Array(values).buffer
const end = JSON.stringify({ type: 'end', state: 'finished', verdict: 'green', exitCode: 0, offset: 3 })

describe('log stream', () => {
  test('a unit\'s log is asked for by its name and attempt', () => {
    const urls: string[] = []
    new LogStream({
      runID: 'run-1', unit: { name: 'example.com/m/a', attempt: 2 }, origin: { protocol: 'http:', host: 'builder.example.com' },
      onBytes: () => undefined, onEnd: () => undefined,
      connect: (url) => { urls.push(url); return new FakeSocket(url) },
    })
    expect(urls).toEqual(['ws://builder.example.com/api/v1/runs/run-1/unit-log?offset=0&unit=example.com%2Fm%2Fa&attempt=2'])
  })

  test('a reconnect names the generation it read, and a log that began anew starts at 0 again', () => {
    const sockets: FakeSocket[] = []
    const timers: (() => void)[] = []
    let restarts = 0
    const stream = new LogStream({
      runID: 'run-1', unit: { name: 'a', attempt: 2 }, origin: { protocol: 'http:', host: 'builder.example.com' },
      onBytes: () => undefined, onEnd: () => undefined, onRestart: () => restarts++,
      connect: (url) => { const socket = new FakeSocket(url); sockets.push(socket); return socket },
      delay: (_, run) => { timers.push(run); return () => undefined },
    })
    sockets[0]!.open()
    sockets[0]!.send(JSON.stringify({ type: 'opened', attempt: 2, generation: 0 }))
    sockets[0]!.send(frame(1, 2, 3))
    sockets[0]!.drop()
    timers.shift()!()
    expect(sockets[1]!.url).toEndWith('unit-log?offset=3&unit=a&attempt=2&generation=0')

    sockets[1]!.open()
    sockets[1]!.send(JSON.stringify({ type: 'opened', attempt: 2, generation: 1, restarted: true }))
    sockets[1]!.send(frame(4))

    expect(restarts).toBe(1)
    expect(stream.received).toBe(1)
  })

  test('bytes, then the end frame; the verdict comes from the frame', () => {
    const { sockets, bytes, ends, statuses, last } = harness()
    expect(last().url).toBe('wss://builder.example.com/api/v1/runs/run-1/log?offset=0')
    expect(last().binaryType).toBe('arraybuffer')
    last().open()
    last().send(frame(1, 2))
    last().send(frame(3))
    last().send(end)
    expect(bytes).toEqual([1, 2, 3])
    expect(ends).toEqual([{ type: 'end', state: 'finished', verdict: 'green', exitCode: 0, timedOut: false, offset: 3 }])
    expect(statuses).toEqual(['open', 'ended'])
    expect(sockets[0]!.closed).toBe(1000)
  })

  test('a drop resumes from the bytes received, never reading a verdict from the close', () => {
    const { sockets, timers, bytes, ends, last } = harness()
    last().open()
    last().send(frame(1, 2))
    last().drop()
    expect(ends).toEqual([])
    expect(timers.map((timer) => timer.milliseconds)).toEqual([500])
    timers[0]!.run()
    expect(sockets).toHaveLength(2)
    expect(last().url).toEndWith('?offset=2')
    last().open()
    last().send(frame(3))
    last().send(end)
    expect(bytes).toEqual([1, 2, 3])
    expect(ends).toHaveLength(1)
  })

  test('a route that answers 404 is a run without a log, until retry', async () => {
    const { stream, sockets, probes, last } = harness(404)
    last().drop() // the upgrade failed
    await Promise.resolve()
    await Promise.resolve()
    expect(probes).toEqual(['https://builder.example.com/api/v1/runs/run-1/log?offset=0'])
    expect(stream.status).toBe('missing')
    stream.retry()
    expect(sockets).toHaveLength(2)
    expect(stream.status).toBe('connecting')
  })

  test('a 4401 close or a 401 is a signed-out session: no retry, the page is told', async () => {
    const closed = harness()
    let told = 0
    const stream = new LogStream({
      runID: 'run-3', origin: { protocol: 'http:', host: 'localhost' }, onBytes: () => undefined, onEnd: () => undefined, onSignedOut: () => told++,
      connect: (url) => { const socket = new FakeSocket(url); closed.sockets.push(socket); return socket },
      probe: async () => 401, delay: (milliseconds, run) => { closed.timers.push({ milliseconds, run }); return () => undefined },
    })
    const socket = closed.sockets[closed.sockets.length - 1]!
    socket.open()
    socket.onclose?.({ code: 4401 })
    expect(stream.status).toBe('signedOut')
    expect(told).toBe(1)
    expect(closed.timers).toHaveLength(0)
    stream.retry()
    expect(closed.sockets).toHaveLength(2) // the harness's own and this stream's: no new attempt
    const probed = harness(401)
    probed.last().drop()
    await Promise.resolve()
    await Promise.resolve()
    expect(probed.stream.status).toBe('signedOut')
  })

  test('a refused socket stays refused; an unreachable one is retried', async () => {
    const refused = harness(403)
    refused.last().drop()
    await Promise.resolve()
    await Promise.resolve()
    expect(refused.stream.status).toBe('refused')
    const unreachable = harness(502)
    unreachable.last().drop()
    await Promise.resolve()
    await Promise.resolve()
    expect(unreachable.stream.status).toBe('reconnecting')
    expect(unreachable.timers).toHaveLength(1)
  })

  test('a retry during a handshake waits for it: one attempt at a time, a superseded socket is ignored', async () => {
    const { stream, sockets, timers, bytes, last } = harness(404)
    last().open()
    last().send(frame(1))
    last().drop()
    timers[0]!.run() // the reconnect's handshake is under way
    expect(sockets).toHaveLength(2)
    stream.retry()
    expect(sockets).toHaveLength(2)
    last().open()
    last().send(frame(2))
    expect(bytes).toEqual([1, 2])
    // a socket replaced by open() delivers nothing
    sockets[0]!.send(frame(9))
    expect(bytes).toEqual([1, 2])
  })

  test('a state change during the diagnosis of a 404 asks again afterwards', async () => {
    let answer: (status: number) => void = () => undefined
    const sockets: FakeSocket[] = []
    const stream = new LogStream({
      runID: 'run-2', origin: { protocol: 'http:', host: 'localhost' }, onBytes: () => undefined, onEnd: () => undefined,
      connect: (url) => { const socket = new FakeSocket(url); sockets.push(socket); return socket },
      probe: () => new Promise((resolve) => { answer = resolve }),
      delay: () => () => undefined,
    })
    sockets[0]!.drop()
    stream.retry() // the run started while the 404 was asked
    answer(404)
    await Promise.resolve()
    await Promise.resolve()
    expect(sockets).toHaveLength(2)
    expect(stream.status).toBe('connecting')
  })

  test('a 1013 resumes by offset; a 1008 is final, and a pruned log says so', () => {
    const pruning = harness()
    pruning.last().open()
    pruning.last().send(frame(1, 2))
    pruning.last().drop(1013, 'the log is being pruned; try again')
    expect(pruning.stream.status).toBe('reconnecting')
    pruning.timers[0]!.run()
    expect(pruning.last().url).toEndWith('?offset=2')
    const pruned = harness()
    pruned.last().open()
    pruned.last().drop(1008, 'the log was pruned: the run ended longer ago than the retention')
    expect(pruned.stream.status).toBe('pruned')
    expect(pruned.timers).toHaveLength(0)
    pruned.stream.retry()
    expect(pruned.sockets).toHaveLength(1)
    const beyond = harness()
    beyond.last().open()
    beyond.last().drop(1008, 'offset beyond the log')
    expect(beyond.stream.status).toBe('stopped')
    expect(beyond.timers).toHaveLength(0)
  })

  test('close stops everything; frames after it are ignored', () => {
    const { stream, bytes, last } = harness()
    const socket = last()
    socket.open()
    stream.close()
    expect(socket.closed).toBe(1000)
    socket.send(frame(9))
    expect(bytes).toEqual([])
    expect(stream.status).toBe('closed')
  })

  test('the backoff doubles to 10 s; only a well-formed end frame counts', () => {
    expect([1, 2, 3, 6, 9].map(backoff)).toEqual([500, 1000, 2000, 10_000, 10_000])
    expect(parseEnd('{"type":"end","state":"cancelled","offset":0}')).toEqual({ type: 'end', state: 'cancelled', verdict: null, exitCode: null, timedOut: false, offset: 0 })
    expect(parseEnd('{"type":"end","state":"finished","verdict":"red","timedOut":true,"offset":0}')?.timedOut).toBe(true)
    expect(parseEnd('{"type":"ping"}')).toBeUndefined()
    expect(parseEnd('not json')).toBeUndefined()
  })
})

/** A live socket the test drives: it opens, and answers each ping or says nothing. */
class LiveSocket implements WebSocketLike {
  readyState = 0
  onopen: ((event: unknown) => void) | null = null
  onmessage: ((event: { data: unknown }) => void) | null = null
  onclose: ((event: { code: number; reason: string }) => void) | null = null
  onerror: ((event: unknown) => void) | null = null
  silent = false
  answered = 0
  open(): void {
    this.readyState = 1
    this.onopen?.({})
  }
  send(data: string): void {
    const request = JSON.parse(data) as { id: string; op: string }
    if (this.silent) return
    this.answered++
    const subscription = request.op === 'subscribe' ? { subscription: request.id } : {}
    this.onmessage?.({ data: JSON.stringify({ id: request.id, ok: true, status: 200, ...subscription }) })
  }
  close(): void { this.readyState = 3 }
  lose(code: number): void {
    this.readyState = 3
    this.onclose?.({ code, reason: '' })
  }
}

/** A live connection on a manual clock, with a live read so it holds a socket. */
function liveConnection() {
  const clock = new ManualClock()
  const sockets: LiveSocket[] = []
  const connection = new LiveConnection({
    url: 'wss://builder.example.com/api/v1/socket', pingInterval: livePingMilliseconds, random: () => 0.5, clock,
    WebSocket: class extends LiveSocket {
      constructor() {
        super()
        sockets.push(this)
      }
    },
  })
  connection.subscribe(live.runs, {}, { next: () => undefined, error: () => undefined })
  // steps of 250 ms: whole seconds would round each ping up to the next one and hide a slower interval
  const step = (): void => clock.advance(250)
  const seconds = (count: number): void => { for (let quarter = 0; quarter < count * 4; quarter++) step() }
  return { connection, sockets, step, seconds }
}

test('a server that goes silent has both sockets replaced within 16 s, no byte twice or missing', () => {
  const { connection, sockets, step, seconds } = liveConnection()
  sockets[0]!.open()
  const scope = effectScope()
  const log = harness(200, (options) => scope.run(() => useLogStream(connection)(options))!)
  log.last().open()
  log.last().send(frame(1, 2))
  seconds(60)
  expect(sockets).toHaveLength(1) // a server that answers: nothing is replaced
  expect(log.sockets).toHaveLength(1)

  const answered = sockets[0]!.answered
  while (sockets[0]!.answered === answered) step()
  sockets[0]!.silent = true // right after an answer, the latest the silence can be noticed; no close ever comes
  let waited = 0
  for (; sockets.length === 1 && waited < 60; waited += 0.25) step()
  sockets[1]!.open()

  expect(waited).toBeLessThanOrEqual(16)
  expect(log.sockets).toHaveLength(2)
  expect(log.sockets[0]!.closed).toBe(1000)
  expect(log.last().url).toEndWith('/log?offset=2')
  log.sockets[0]!.send(frame(3)) // the old socket is not heard any more
  log.last().open()
  log.last().send(frame(3, 4))
  expect(log.bytes).toEqual([1, 2, 3, 4])
  scope.stop()
  expect(log.last().closed).toBe(1000)
  connection.end()
})

// A view's stream, opened while the live socket is in the given state, then that socket opens.
for (const [name, lose] of [
  ['before the first socket opened', () => undefined],
  ['while the client reconnects', (socket: LiveSocket) => socket.lose(1006)],
  ['while the client connects again after a going-away close', (socket: LiveSocket) => socket.lose(1001)],
] as const) {
  test(`a view's log opened ${name} is opened anew once the live socket is open`, () => {
    const { connection, sockets, seconds } = liveConnection()
    if (name !== 'before the first socket opened') {
      sockets[0]!.open()
      lose(sockets[0]!)
      seconds(name.includes('going-away') ? 1 : 0)
      expect(connection.status).toBe(name.includes('going-away') ? 'connecting' : 'reconnecting')
    }
    const urls: string[] = []
    const scope = effectScope()
    scope.run(() => useLogStream(connection)({
      runID: 'run-1', origin: { protocol: 'https:', host: 'builder.example.com' }, onBytes: () => undefined, onEnd: () => undefined,
      connect: (url) => { urls.push(url); return new FakeSocket(url) },
    }))
    seconds(2)
    expect(urls).toHaveLength(1)

    sockets[sockets.length - 1]!.open()

    expect(urls).toHaveLength(2)
    scope.stop()
    connection.end()
  })
}

test('the live connection the app signs in with pings at that interval', () => {
  expect(pair.value.connection['options'].pingInterval).toBe(livePingMilliseconds)
})

test('a reopen gives a hanging diagnosis up, dials at once at the offset and ignores its late answer', async () => {
  const sockets: FakeSocket[] = []
  const timers: (() => void)[] = []
  const answers: ((status: number) => void)[] = []
  const stream = new LogStream({
    runID: 'run-1', origin: { protocol: 'https:', host: 'builder.example.com' }, onBytes: () => undefined, onEnd: () => undefined,
    connect: (url) => { const socket = new FakeSocket(url); sockets.push(socket); return socket },
    probe: () => new Promise((resolve) => answers.push(resolve)),
    delay: (_, run) => { timers.push(run); return () => undefined },
  })
  sockets[0]!.open()
  sockets[0]!.send(frame(1, 2))
  sockets[0]!.drop()
  timers.shift()!()
  sockets[1]!.drop() // never opened: diagnosed, and the question hangs
  stream.retry()
  expect(sockets).toHaveLength(2) // a change of the run waits for the diagnosis

  stream.reopen()

  expect(sockets).toHaveLength(3)
  expect(sockets[2]!.url).toEndWith('/log?offset=2')
  answers[0]!(404)
  await Promise.resolve()
  expect(stream.status).not.toBe('missing')
  sockets[2]!.open()
  expect(stream.status).toBe('open')
})

test('the live status calls only when it becomes open after it was not, and a log that is over ignores it', () => {
  let opened = 0
  const listener = onLiveOpened(() => opened++)
  listener('open')
  listener('open')
  expect(opened).toBe(0)
  for (const status of ['reconnecting', 'connecting', 'open', 'open'] as const) listener(status)
  expect(opened).toBe(1)

  const over = harness()
  over.last().open()
  over.last().send(end)
  over.stream.reopen()
  expect(over.sockets).toHaveLength(1)
  const connecting = harness()
  connecting.stream.reopen() // a handshake with a server that went silent gets no close
  expect(connecting.sockets).toHaveLength(2)
  expect(connecting.sockets[0]!.closed).toBe(1000)
})
