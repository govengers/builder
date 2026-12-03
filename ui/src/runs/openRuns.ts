// The open runs the Live page lists: the oldest first, at most `maximumPages` pages of the live
// list, each page one subscription at its own offset, within the engine's per-socket limits of
// subscriptions and of requests in flight (design B43). The pages are one small state machine
// with one owner (OpenRunPages), which makes one transition at a time:
//
// - the desired number of pages comes from the first page's total (one page until it answered);
// - a page is `subscribing` from its subscribe to its first answer on the current socket, then
//   `live`;
// - while a page is subscribing nothing changes: no page is added, so at most one subscribe is in
//   flight, and none is cancelled, since the client can only send the unsubscribe of a
//   subscription the server has named; a page no longer wanted goes once it answered;
// - live pages past the desired count are cancelled at once, from the last (their unsubscribes go
//   out before any later request on the socket, and the engine handles them in order);
// - when the socket goes, every page but the first is dropped (the server dropped them with the
//   socket) and the first is `subscribing` again, since the client subscribes it again on the next
//   socket; the pages come back one at a time after it answered (a socket generation).
//
// The pages update one by one: a row that moves between two pages shows once (deduplicated by id),
// and when an older run ends a row can be missing from both neighbouring pages for one update,
// accepted until W7's rollups replace these reads (docs/ui.md).
import { computed, onScopeDispose, shallowRef, toValue, triggerRef, watch, type MaybeRefOrGetter } from 'vue'
import { live } from '@/api/api'
import type { RunsFilter } from '@/api/filters'
import type { ApiError, ListResponse, LiveConnection, LiveSubscription, NetworkError } from '@/api/runtime'
import type { RunItem } from '@/api/types'

const openFilter: RunsFilter = { where: { field: 'state', op: 'in', value: ['waiting', 'queued', 'running'] } }

type PageState = 'subscribing' | 'live'

interface Page {
  readonly offset: number
  state: PageState
  subscription: LiveSubscription | undefined
  data: ListResponse<RunItem> | undefined
  error: ApiError | NetworkError | undefined
}

/** The page set of the open runs on one connection: the state machine described above. */
export class OpenRunPages {
  /** The pages in order of offset. */
  pages: Page[] = []
  private socketOpen = false
  private stopped = false
  private readonly stopStatus: () => void

  constructor(
    private readonly connection: LiveConnection,
    private readonly pageSize: number,
    private readonly maximumPages: number,
    private readonly changed: () => void,
  ) {
    this.socketOpen = connection.status === 'open'
    this.stopStatus = connection.onStatus((status) => this.status(status))
    this.step()
  }

  /** How many pages the first page's total asks for; one until it answered. */
  get desired(): number {
    const total = this.pages[0]?.data?.total
    if (total === undefined) return 1
    return Math.min(this.maximumPages, Math.max(1, Math.ceil(total / this.pageSize)))
  }

  /** Whether a page's subscribe is outstanding: then nothing changes. */
  get outstanding(): boolean {
    return this.pages.some((page) => page.state === 'subscribing')
  }

  /** The slots the pages hold on the server or will once answered. */
  get slots(): number {
    return this.pages.length
  }

  /** Ends every page. */
  stop(): void {
    this.stopped = true
    this.stopStatus()
    for (const page of this.pages) page.subscription?.unsubscribe()
    this.pages = []
  }

  /** One transition toward the desired pages: cancels live pages past it, or adds one page. */
  private step(): void {
    if (this.stopped) return
    if (this.pages.length === 0) {
      this.add()
      return
    }
    while (!this.outstanding && this.pages.length > this.desired) {
      this.pages.pop()!.subscription?.unsubscribe()
    }
    if (!this.outstanding && this.pages.length < this.desired) this.add()
  }

  private add(): void {
    const page: Page = { offset: this.pages.length * this.pageSize, state: 'subscribing', subscription: undefined, data: undefined, error: undefined }
    this.pages.push(page)
    const query = { filter: openFilter, sort: ['createdAt'] as const, limit: this.pageSize, ...(page.offset > 0 ? { offset: page.offset } : {}) }
    page.subscription = this.connection.subscribe(live.runs, query, {
      next: (state) => this.answer(page, state.data, undefined),
      error: (refusal) => this.answer(page, page.data, refusal),
      end: () => {
        page.data = undefined
        this.changed()
      },
    })
  }

  /** A page's answer or push: the page is live; then the next transition. */
  private answer(page: Page, data: ListResponse<RunItem> | undefined, error: ApiError | NetworkError | undefined): void {
    if (this.stopped || !this.pages.includes(page)) return
    page.state = 'live'
    page.data = data
    page.error = error
    this.step()
    this.changed()
  }

  /** A socket that went drops every page but the first, which the client subscribes again. */
  private status(status: string): void {
    const open = status === 'open'
    if (this.socketOpen && !open) {
      for (const page of this.pages.slice(1)) page.subscription?.unsubscribe()
      this.pages = this.pages.slice(0, 1)
      if (this.pages[0] !== undefined) this.pages[0].state = 'subscribing'
      this.changed()
    }
    this.socketOpen = open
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
  /** The slots the pages hold, subscribing ones included. */
  subscriptions: Readonly<{ value: number }>
  retry(): void
}

/** The open runs, at most pageSize × maximumPages of them, on the connection given. */
export function useOpenRuns(connection: MaybeRefOrGetter<LiveConnection>, pageSize: number, maximumPages: number): OpenRuns {
  const machine = shallowRef<OpenRunPages>()
  const changed = (): void => triggerRef(machine)
  // Another identity's pair or connection starts the pages again on it.
  watch(() => toValue(connection), (next) => {
    machine.value?.stop()
    machine.value = new OpenRunPages(next, pageSize, maximumPages, changed)
  }, { immediate: true })
  onScopeDispose(() => machine.value?.stop())
  return {
    items: computed(() => machine.value?.items() ?? []),
    total: computed(() => machine.value?.pages[0]?.data?.total),
    loading: computed(() => machine.value?.pages[0]?.data === undefined && machine.value?.pages[0]?.error === undefined),
    error: computed(() => machine.value?.pages.map((page) => page.error).find((error) => error !== undefined)),
    subscriptions: computed(() => machine.value?.slots ?? 0),
    retry: () => {
      for (const page of machine.value?.pages ?? []) page.subscription?.retry()
    },
  }
}
