import { describe, expect, test } from 'bun:test'
import { backoff, LogStream, parseEnd, type LogEnd, type LogStatus, type SocketLike } from './stream'

/** A fake WebSocket the test drives: open, frames, close. */
class FakeSocket implements SocketLike {
  binaryType = 'blob'
  onopen: ((event: unknown) => void) | null = null
  onmessage: ((event: { data: unknown }) => void) | null = null
  onclose: ((event: { code: number }) => void) | null = null
  onerror: ((event: unknown) => void) | null = null
  closed: number | undefined
  constructor(readonly url: string) {}
  open(): void { this.onopen?.({}) }
  send(data: unknown): void { this.onmessage?.({ data }) }
  drop(): void { this.onclose?.({ code: 1006 }) }
  close(code?: number): void { this.closed = code ?? 1005 }
}

function harness(probeStatus = 200) {
  const sockets: FakeSocket[] = []
  const timers: { milliseconds: number; run: () => void }[] = []
  const bytes: number[] = []
  const ends: LogEnd[] = []
  const statuses: LogStatus[] = []
  const probes: string[] = []
  const stream = new LogStream({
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
  test('bytes, then the end frame; the verdict comes from the frame', () => {
    const { sockets, bytes, ends, statuses, last } = harness()
    expect(last().url).toBe('wss://builder.example.com/api/v1/runs/run-1/log?offset=0')
    expect(last().binaryType).toBe('arraybuffer')
    last().open()
    last().send(frame(1, 2))
    last().send(frame(3))
    last().send(end)
    expect(bytes).toEqual([1, 2, 3])
    expect(ends).toEqual([{ type: 'end', state: 'finished', verdict: 'green', exitCode: 0, offset: 3 }])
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

  test('a refused socket stays refused; an unreachable one is retried', async () => {
    const refused = harness(401)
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
    expect(parseEnd('{"type":"end","state":"cancelled","offset":0}')).toEqual({ type: 'end', state: 'cancelled', verdict: null, exitCode: null, offset: 0 })
    expect(parseEnd('{"type":"ping"}')).toBeUndefined()
    expect(parseEnd('not json')).toBeUndefined()
  })
})
