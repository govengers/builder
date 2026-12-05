// The open runs the Live page lists: the oldest first, at most `maximumPages` pages of the live
// list, each page one subscription at its own offset, within the engine's per-socket limits of
// subscriptions and of requests in flight (design B43). The pages are one small state machine
// with one owner (OpenRunPages), which makes one transition at a time. A page is
//
// - `subscribing`: its subscribe went out and is unanswered; it holds a slot;
// - `live`: the server answered and pushes it; it holds a slot;
// - `refused`: the server answered with a refusal (or ended it with an error push); the server
//   holds nothing for it, so it holds no slot; it waits there until Retry;
// - `retrying`: Retry was asked for it; it holds no slot until the machine subscribes it again,
//   one page at a time, as `subscribing`;
// - `unanswered`: its subscribe ran into the client's deadline. The server may still hold it (it
//   may answer late, and the client then unsubscribes, an acknowledgement nobody outside the
//   client sees), so the page keeps its slot and nothing is added, retried or cancelled. The
//   machine then drops every page and replaces the socket (`replaceSocket`, socket.ts): the server
//   ends every subscription of a socket that goes, and after the recovery delay the pages start
//   afresh, the first page first, then one at a time. So `unanswered` ends by itself, and the reservation is never re-admitted while the
//   server may hold it: the bound of `maximumPages` on the server holds in every state. (The
//   alternative, freeing the reservation once the client's late unsubscribe is acknowledged,
//   needs what the generated client keeps private.)
//
// The rules: the desired number of pages comes from the first page's total (one page until it is
// live); while a page is subscribing or unanswered nothing changes, so at most one subscribe is in
// flight and the pages' slots never exceed `maximumPages`; refused pages are retried only when
// asked, one at a time, before any page is added; live and refused pages past the desired count
// are cancelled from the last; when the socket goes, every page but the first is dropped and the
// first is subscribing again (the client subscribes a live page again on the next socket; a
// refused or unanswered first page is subscribed again by the machine, which also makes the client
// connect), the others come back one at a time (a socket generation).
//
// A replacement waits (RES-003): the machine unsubscribes every page of this list before it closes
// the socket, so the client has nothing of the list to subscribe again by itself on the next socket
// (the connection's other subscriptions are the client's business and come back as usual); between
// the replacement and the next subscribe it waits a recovery delay of its own, exponential from `recoveryDelay`, capped at
// `maximumRecoveryDelay`, with jitter; it resets once every desired page answered, stop cancels it.
// It is a deadline on the client's clock, never a poll. Meanwhile the page keeps its last error
// (with Retry), so the list says that it waits instead of showing a skeleton for ever.
//
// The pages update one by one: a row that moves between two pages shows once (deduplicated by id),
// and when an older run ends a row can be missing from both neighbouring pages for one update,
// accepted: the figures are runFigures, not counted from these pages (docs/ui.md).
import { computed, onScopeDispose, shallowRef, toValue, triggerRef, watch, type MaybeRefOrGetter } from 'vue'
import { live } from '@/api/api'
import type { RunsFilter } from '@/api/filters'
import { ApiError, EndedError, type Clock, type ListResponse, type LiveConnection, type LiveSubscription, type NetworkError } from '@/api/runtime'
import type { RunItem } from '@/api/types'

const openFilter: RunsFilter = { where: { field: 'state', op: 'in', value: ['waiting', 'queued', 'running'] } }

export type PageState = 'subscribing' | 'live' | 'refused' | 'retrying' | 'unanswered'

interface Page {
  readonly offset: number
  state: PageState
  subscription: LiveSubscription | undefined
  data: ListResponse<RunItem> | undefined
  error: ApiError | NetworkError | undefined
}

/** The states in which a page holds a slot on the server, or may. */
const holdsSlot = (page: Page): boolean => page.state === 'subscribing' || page.state === 'live' || page.state === 'unanswered'

/** How the machine waits after it replaced a socket for a deadline. */
export interface RecoveryOptions {
  /** The first wait in ms (default 1000), doubling per replacement in a row. */
  recoveryDelay?: number
  /** The longest wait in ms (default 30000). */
  maximumRecoveryDelay?: number
  /** The clock of the waits: the client's (a manual one in tests). */
  clock?: Clock
  /** Jitter: the wait is between half of and the whole computed delay. */
  random?: () => number
}

const systemClock: Clock = {
  now: () => Date.now(),
  setTimeout: (callback, milliseconds) => setTimeout(callback, milliseconds),
  clearTimeout: (handle) => clearTimeout(handle as ReturnType<typeof setTimeout>),
}

/** The page set of the open runs on one connection: the state machine described above. */
export class OpenRunPages {
  /** The pages in order of offset. */
  pages: Page[] = []
  private socketOpen = false
  private stopped = false
  private readonly stopStatus: () => void
  /** Replacements in a row since the last answered snapshot. */
  private recoveries = 0
  /** The pending recovery wait: nothing is subscribed while it runs. */
  private recoveryTimer: unknown
  /** The error that made the machine replace the socket, shown until an answer arrives. */
  private lastError: ApiError | NetworkError | undefined
  private readonly recovery: Required<RecoveryOptions>

  constructor(
    private readonly connection: LiveConnection,
    private readonly pageSize: number,
    private readonly maximumPages: number,
    private readonly changed: () => void,
    private readonly replaceSocket: () => void = () => undefined,
    recovery: RecoveryOptions = {},
  ) {
    this.recovery = { recoveryDelay: 1000, maximumRecoveryDelay: 30_000, clock: systemClock, random: Math.random, ...recovery }
    this.socketOpen = connection.status === 'open'
    this.stopStatus = connection.onStatus((status) => this.status(status))
    this.step()
  }

  /** How many pages the first page's total asks for; one until it is live. */
  get desired(): number {
    const first = this.pages[0]
    const total = first?.state === 'live' ? first.data?.total : undefined
    if (total === undefined) return 1
    return Math.min(this.maximumPages, Math.max(1, Math.ceil(total / this.pageSize)))
  }

  /** Whether a page's subscribe is outstanding or may be held: then nothing changes. */
  get outstanding(): boolean {
    return this.pages.some((page) => page.state === 'subscribing' || page.state === 'unanswered')
  }

  /** The slots the pages hold on the server, or may. */
  get slots(): number {
    return this.pages.filter(holdsSlot).length
  }

  /**
   * Asks to subscribe the refused pages again; the machine does it one page at a time. With an
   * unanswered page, Retry replaces the socket, as its deadline did, in case that replacement has
   * not come back yet: its reservation stays until the socket is gone.
   */
  retry(): void {
    for (const page of this.pages) if (page.state === 'refused') page.state = 'retrying'
    if (this.pages.some((page) => page.state === 'unanswered')) this.replace()
    this.step()
    this.changed()
  }

  /**
   * Replaces the socket and starts the recovery wait, unless one runs already. Every page of this
   * list is unsubscribed first, so the client has nothing of it to subscribe again on the next
   * socket by itself; the pages start afresh once the wait expired, the first page first.
   */
  private replace(): void {
    if (this.stopped || this.recoveryTimer !== undefined) return
    this.lastError = this.pages.map((page) => page.error).find((error) => error !== undefined) ?? this.lastError
    for (const page of this.pages) page.subscription?.unsubscribe()
    this.pages = []
    this.recoveries++
    const delay = Math.min(this.recovery.maximumRecoveryDelay, this.recovery.recoveryDelay * 2 ** (this.recoveries - 1))
    const wait = delay * (0.5 + this.recovery.random() / 2)
    this.recoveryTimer = this.recovery.clock.setTimeout(() => {
      this.recoveryTimer = undefined
      this.step()
      this.changed()
    }, wait)
    this.replaceSocket()
  }

  /** Ends every page. */
  stop(): void {
    this.stopped = true
    this.recovery.clock.clearTimeout(this.recoveryTimer)
    this.recoveryTimer = undefined
    this.stopStatus()
    for (const page of this.pages) page.subscription?.unsubscribe()
    this.pages = []
  }

  /** One transition at a time toward the desired pages. */
  private step(): void {
    if (this.stopped || this.recoveryTimer !== undefined) return
    if (this.pages.length === 0) {
      this.add()
      return
    }
    if (!this.socketOpen) {
      // without a socket only the first page may ask for one: the client connects for it
      const first = this.pages[0]!
      if (first.state === 'retrying') this.resubscribe(first)
      return
    }
    if (this.outstanding) return
    while (this.pages.length > this.desired) {
      this.pages.pop()!.subscription?.unsubscribe()
    }
    const retried = this.pages.find((page) => page.state === 'retrying')
    if (retried !== undefined) {
      this.resubscribe(retried)
      return
    }
    if (this.pages.length < this.desired) this.add()
  }

  /** Subscribes the page again; it keeps its last error until an answer arrives. */
  private resubscribe(page: Page): void {
    page.state = 'subscribing'
    page.subscription?.retry()
  }

  private add(): void {
    const page: Page = { offset: this.pages.length * this.pageSize, state: 'subscribing', subscription: undefined, data: undefined, error: undefined }
    this.pages.push(page)
    const query = { filter: openFilter, sort: ['createdAt'] as const, limit: this.pageSize, ...(page.offset > 0 ? { offset: page.offset } : {}) }
    page.subscription = this.connection.subscribe(live.runs, query, {
      next: (state) => this.answered(page, state.data),
      error: (failure) => this.failed(page, failure),
      end: () => {
        page.data = undefined
        this.changed()
      },
    })
  }

  /** A page's answer or push: the page is live. */
  private answered(page: Page, data: ListResponse<RunItem>): void {
    if (this.stopped || !this.pages.includes(page)) return
    page.state = 'live'
    page.data = data
    page.error = undefined
    // recovered only once every desired page answered: a later page that stays silent keeps the
    // error shown and the waits growing
    if (this.pages.length === this.desired && this.pages.every((each) => each.state === 'live')) {
      this.lastError = undefined
      this.recoveries = 0
    }
    this.step()
    this.changed()
  }

  /** A refusal frees the page's slot; a deadline keeps it until the socket is replaced. */
  private failed(page: Page, failure: ApiError | NetworkError): void {
    if (this.stopped || !this.pages.includes(page) || failure instanceof EndedError) return
    page.error = failure
    page.state = failure instanceof ApiError ? 'refused' : 'unanswered'
    // after the client's own handling of the deadline: replacing the socket inside it would
    // re-enter the client
    if (page.state === 'unanswered') queueMicrotask(() => this.replace())
    this.step()
    this.changed()
  }

  /** A socket that went: every page but the first goes, the first subscribes again. */
  private status(status: string): void {
    const open = status === 'open'
    if (this.socketOpen && !open) {
      for (const page of this.pages.slice(1)) page.subscription?.unsubscribe()
      this.pages = this.pages.slice(0, 1)
      const first = this.pages[0]
      if (first !== undefined) {
        // a live or subscribing page the client sends again on the next socket; one that ended
        // (refused, unanswered) the machine retries once the socket is open
        first.state = first.state === 'live' || first.state === 'subscribing' ? 'subscribing' : 'retrying'
      }
      // a first page the client no longer holds (refused, unanswered) asks for the next socket
      // itself: without a subscription the client would not reconnect
      queueMicrotask(() => {
        this.step()
        this.changed()
      })
      this.changed()
    }
    this.socketOpen = open
    if (open) {
      // after the client finished opening: it sends every subscription that is not ended as it
      // opens, so a page retried within its status call would go out twice
      queueMicrotask(() => {
        this.step()
        this.changed()
      })
    }
  }

  /** The error the list shows: a page's, or the one that replaced the socket until an answer. */
  error(): ApiError | NetworkError | undefined {
    return this.pages.map((page) => page.error).find((error) => error !== undefined) ?? this.lastError
  }

  /** The loaded runs, the oldest first, each once. */
  items(): RunItem[] {
    const seen = new Set<string>()
    return this.pages.flatMap((page) => page.data?.items ?? []).filter((run) => !seen.has(run.id) && seen.add(run.id) !== undefined)
  }
}

export interface OpenRuns {
  /** The loaded open runs, the oldest first. */
  items: Readonly<{ value: RunItem[] }>
  /** Every open run, loaded or not. */
  total: Readonly<{ value: number | undefined }>
  loading: Readonly<{ value: boolean }>
  error: Readonly<{ value: ApiError | NetworkError | undefined }>
  /** The slots the pages hold on the server, or may. */
  subscriptions: Readonly<{ value: number }>
  /** Subscribes the refused pages again, one at a time. */
  retry(): void
}

/** The open runs, at most pageSize × maximumPages of them, on the connection given; replaceSocket closes its socket. */
export function useOpenRuns(connection: MaybeRefOrGetter<LiveConnection>, pageSize: number, maximumPages: number, replaceSocket?: () => void, recovery?: RecoveryOptions): OpenRuns {
  const machine = shallowRef<OpenRunPages>()
  const changed = (): void => triggerRef(machine)
  // Another identity's pair or connection starts the pages again on it.
  watch(() => toValue(connection), (next) => {
    machine.value?.stop()
    machine.value = new OpenRunPages(next, pageSize, maximumPages, changed, replaceSocket, recovery)
  }, { immediate: true })
  onScopeDispose(() => machine.value?.stop())
  return {
    items: computed(() => machine.value?.items() ?? []),
    total: computed(() => machine.value?.pages[0]?.data?.total),
    loading: computed(() => machine.value?.pages[0]?.data === undefined && machine.value?.error() === undefined),
    error: computed(() => machine.value?.error()),
    subscriptions: computed(() => machine.value?.slots ?? 0),
    retry: () => machine.value?.retry(),
  }
}
