// The client of a run's log stream (design B72): `GET /api/v1/runs/{id}/log?offset=N` upgraded to
// a WebSocket. Binary frames are log bytes from the offset, then live; once the run ended and
// every byte was sent, one text frame {"type":"end","state","verdict","exitCode",
// "timedOut","offset"} follows
// and the server closes. A connection that drops before that frame is opened again from the
// bytes received, after a backoff; a closed socket never says anything about the verdict. A
// socket that fails before it opened is asked once over plain HTTP why: a 404 means the run has
// no log (yet), which the page shows until the run's state changes and it calls `retry()`; a
// 403 is a refusal, which a reconnect would not change; a 4401 close or a 401 means the session
// ended, so the stream stops and the page sends the user to sign in.
// The browser authenticates the socket with the session cookie of its upgrade; nothing else.
import type { LiveStatus } from '@/api/runtime'
import type { RunState, Verdict } from '@/api/types'

/** The closing frame of a log. */
export interface LogEnd {
  type: 'end'
  state: RunState
  verdict: Verdict | null
  exitCode: number | null
  timedOut: boolean
  offset: number
}

export type LogStatus = 'connecting' | 'open' | 'reconnecting' | 'missing' | 'refused' | 'signedOut' | 'pruned' | 'stopped' | 'ended' | 'closed'

/** What the stream needs of a WebSocket; the browser's, or a fake in tests. */
export interface SocketLike {
  binaryType: string
  onopen: ((event: unknown) => void) | null
  onmessage: ((event: { data: unknown }) => void) | null
  onclose: ((event: { code: number; reason?: string }) => void) | null
  onerror: ((event: unknown) => void) | null
  close(code?: number): void
}

/** One unit attempt of a units run, whose own log is followed (B128). */
export interface LogUnit {
  name: string
  attempt: number
}

export interface LogStreamOptions {
  /** The log began anew: what was received is of an earlier attempt, and the bytes start at 0 again. */
  onRestart?: () => void
  /** The run whose log to follow. */
  runID: string
  /** Follows this unit's log instead of the run's. */
  unit?: LogUnit | undefined
  /** Receives every chunk of bytes in order, with the offset after it. */
  onBytes: (bytes: Uint8Array, offset: number) => void
  /** Receives the closing frame, once. */
  onEnd: (end: LogEnd) => void
  onStatus?: (status: LogStatus) => void
  /** The session ended (a 4401 close or a 401): the page sends the user to sign in. */
  onSignedOut?: () => void
  /** The page's origin: `location` in the browser. */
  origin?: { protocol: string; host: string }
  /** Makes the socket: the browser's WebSocket by default. */
  connect?: (url: string) => SocketLike
  /** Asks the route over plain HTTP: fetch by default; answers the status. */
  probe?: (url: string) => Promise<number>
  /** Waits before a reconnect; a deadline, never a poll (design B1). */
  delay?: (milliseconds: number, run: () => void) => () => void
}

/** How long the plain HTTP question of a failed socket may take: a silent server never answers. */
const probeMilliseconds = 10_000

/** A final no of the server (B72, B75): 1008, with the reason "the log was pruned..." for a pruned log. */
const closePolicy = 1008

/**
 * Takes the live connection's status, in order, and calls opened each time it becomes open after it
 * was not. Any status before counts: after a going-away close the client says `connecting`, as at
 * its first socket, and a log's socket to the same server is as dead as the one it lost.
 */
export function onLiveOpened(opened: () => void): (status: LiveStatus) => void {
  let down = false
  return (status) => {
    if (status !== 'open') down = true
    else if (down) {
      down = false
      opened()
    }
  }
}

/** The backoff before the n-th reconnect in a row: 0.5 s doubling up to 10 s. */
export function backoff(attempt: number): number {
  return Math.min(10_000, 500 * 2 ** Math.max(0, attempt - 1))
}

/** Parses a text frame; anything but a well-formed end frame is undefined. */
export function parseEnd(text: string): LogEnd | undefined {
  try {
    const frame = JSON.parse(text) as Partial<LogEnd>
    if (frame.type !== 'end' || typeof frame.state !== 'string' || typeof frame.offset !== 'number') return undefined
    return { type: 'end', state: frame.state, verdict: frame.verdict ?? null, exitCode: frame.exitCode ?? null, timedOut: frame.timedOut ?? false, offset: frame.offset }
  } catch {
    return undefined
  }
}

/** The first frame of a unit's log: the generation read, and whether the log began anew (B128). */
function parseOpened(text: string): { generation: number; restarted: boolean } | undefined {
  try {
    const frame = JSON.parse(text) as { type?: unknown; generation?: unknown; restarted?: unknown }
    if (frame.type !== 'opened' || typeof frame.generation !== 'number') return undefined
    return { generation: frame.generation, restarted: frame.restarted === true }
  } catch {
    return undefined
  }
}

export class LogStream {
  private offset = 0
  /** The log's generation, named on a reconnect beside the offset; only a unit's log has one. */
  private generation: number | undefined
  private socket: SocketLike | undefined
  private attempts = 0
  private cancelDelay: (() => void) | undefined
  private diagnosing = false
  /** The number of the diagnosis whose answer counts: a forced reopen gives the running one up. */
  private diagnosis = 0
  private retryPending = false
  private state: LogStatus = 'connecting'
  private readonly options: Required<Omit<LogStreamOptions, 'onStatus' | 'onSignedOut' | 'onRestart' | 'unit'>> & Pick<LogStreamOptions, 'onStatus' | 'onSignedOut' | 'onRestart' | 'unit'>

  constructor(options: LogStreamOptions) {
    this.options = {
      origin: globalThis.location,
      connect: (url) => new WebSocket(url) as unknown as SocketLike,
      probe: async (url) => (await fetch(url, { credentials: 'same-origin', cache: 'no-store', signal: AbortSignal.timeout(probeMilliseconds) })).status,
      delay: (milliseconds, run) => {
        const timer = setTimeout(run, milliseconds)
        return () => clearTimeout(timer)
      },
      ...options,
    }
    this.open()
  }

  /** The status of the stream. */
  get status(): LogStatus {
    return this.state
  }

  /** The bytes received so far: where a reconnect resumes. */
  get received(): number {
    return this.offset
  }

  /**
   * Asks for the log again: the run's state changed, so a log may exist now. After `missing` or
   * during a reconnect's wait it opens at once; while a socket is connecting or a failed one is
   * being diagnosed it is kept and runs once that attempt failed, so a change is never dropped and
   * there is never more than one attempt at a time. An open, ended or closed stream ignores it.
   */
  retry(): void {
    if (this.state === 'open') return
    if (this.socket !== undefined || this.diagnosing) this.retryPending = true
    else this.reopen()
  }

  /**
   * Opens the log anew at its offset, whatever its socket seems to do: the socket is given up and
   * what it has not delivered yet comes again on the next one. A diagnosis of a failed attempt is
   * given up too, its answer ignored; a stream that is over ignores the call.
   */
  reopen(): void {
    if (this.state === 'ended' || this.state === 'closed' || this.state === 'refused' || this.state === 'signedOut' || this.state === 'pruned' || this.state === 'stopped') return
    this.diagnosis++
    this.diagnosing = false
    this.cancelDelay?.()
    this.cancelDelay = undefined
    this.attempts = 0
    this.open()
  }

  /** Stops following; nothing is reported afterwards. */
  close(): void {
    if (this.state === 'ended' || this.state === 'closed') return
    this.setStatus('closed')
    this.cancelDelay?.()
    this.release()
  }

  private url(scheme: 'ws' | 'http'): string {
    const { protocol, host } = this.options.origin
    const secure = protocol === 'https:'
    const prefix = scheme === 'ws' ? (secure ? 'wss' : 'ws') : secure ? 'https' : 'http'
    const { runID, unit } = this.options
    const route = unit === undefined ? 'log' : 'unit-log'
    const of = unit === undefined ? '' : `&unit=${encodeURIComponent(unit.name)}&attempt=${unit.attempt}`
    const read = this.generation === undefined ? '' : `&generation=${this.generation}`
    return `${prefix}://${host}/api/v1/runs/${encodeURIComponent(runID)}/${route}?offset=${this.offset}${of}${read}`
  }

  /** One attempt: the socket before it, if any, is released, and its callbacks are ignored from now on. */
  private open(): void {
    this.release()
    this.retryPending = false
    this.setStatus(this.attempts === 0 ? 'connecting' : 'reconnecting')
    let opened = false
    const socket = this.options.connect(this.url('ws'))
    this.socket = socket
    socket.binaryType = 'arraybuffer'
    socket.onopen = () => {
      if (this.socket !== socket) return
      opened = true
      this.attempts = 0
      this.retryPending = false // the log flows: nothing left to ask
      this.setStatus('open')
    }
    socket.onmessage = (event) => {
      if (this.socket === socket) this.receive(event.data)
    }
    socket.onerror = () => undefined // the close event follows and decides
    socket.onclose = (event) => {
      if (this.socket !== socket) return
      this.socket = undefined
      if (this.state === 'ended' || this.state === 'closed') return
      if (event.code === 4401) this.signedOut()
      else if (event.code === closePolicy) this.setStatus(event.reason?.startsWith('the log was pruned') === true ? 'pruned' : 'stopped')
      else if (opened) this.reconnect() // 1013 (try again: the log is being pruned) and any drop resume by offset
      else void this.diagnose()
    }
  }

  private receive(data: unknown): void {
    if (this.state === 'ended' || this.state === 'closed') return
    if (typeof data === 'string') {
      const opened = parseOpened(data)
      if (opened !== undefined) {
        this.generation = opened.generation
        if (opened.restarted) {
          this.offset = 0
          this.options.onRestart?.()
        }
        return
      }
      const end = parseEnd(data)
      if (end === undefined) return
      this.setStatus('ended')
      this.release()
      this.options.onEnd(end)
      return
    }
    const bytes = data instanceof ArrayBuffer ? new Uint8Array(data) : ArrayBuffer.isView(data) ? new Uint8Array(data.buffer, data.byteOffset, data.byteLength) : undefined
    if (bytes === undefined || bytes.byteLength === 0) return
    this.offset += bytes.byteLength
    this.options.onBytes(bytes, this.offset)
  }

  /** A socket that never opened: a 404 is a run without a log; anything else is retried. */
  private async diagnose(): Promise<void> {
    this.diagnosing = true
    const diagnosis = ++this.diagnosis
    let status = 0
    try {
      status = await this.options.probe(this.url('http'))
    } catch {
      status = 0 // unreachable or too slow: retried like a drop
    }
    if (diagnosis !== this.diagnosis) return // given up for a new socket
    this.diagnosing = false
    if (this.state === 'closed') return
    if (status === 401) {
      this.signedOut()
    } else if (status === 403) {
      this.setStatus('refused')
    } else if (this.retryPending) {
      this.attempts = 0
      this.open() // the run moved while this attempt failed: ask again now
    } else if (status === 404) {
      this.setStatus('missing')
    } else {
      this.reconnect()
    }
  }

  /** The identity is gone: no reconnect would help; the page signs the user in again. */
  private signedOut(): void {
    this.setStatus('signedOut')
    this.options.onSignedOut?.()
  }

  private reconnect(): void {
    this.attempts++
    this.setStatus('reconnecting')
    this.cancelDelay = this.options.delay(backoff(this.attempts), () => {
      this.cancelDelay = undefined
      if (this.state === 'reconnecting') this.open()
    })
  }

  private release(): void {
    const socket = this.socket
    this.socket = undefined
    if (socket === undefined) return
    socket.onopen = socket.onmessage = socket.onerror = socket.onclose = null
    socket.close(1000)
  }

  private setStatus(status: LogStatus): void {
    if (this.state === status) return
    this.state = status
    this.options.onStatus?.(status)
  }
}
