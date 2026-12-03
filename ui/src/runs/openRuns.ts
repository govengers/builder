// The open runs the Live page lists: the oldest first, at most `maximumPages` pages of the live
// list, each page one subscription at its own offset (one slot of the engine's bounded set per
// socket, design B43). The slots are kept within the bound in practice, against the server's
// limits of subscriptions and of requests in flight per socket:
//
// - a page subscribes with its final offset at once, never at offset zero first;
// - pages are added one at a time: the next only once the one before has answered and no
//   cancelled page still waits for its answer, so at most one page's subscribe is in flight;
// - a page is cancelled only once it has answered: the client can only send the unsubscribe for a
//   subscription the server has named, so until then the page keeps its slot and counts in the
//   budget; the server handles an unsubscribe before any later request on the socket.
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

/** One page: its subscription and what it holds. */
interface Page {
  offset: number
  subscription: LiveSubscription | undefined
  data: ListResponse<RunItem> | undefined
  error: ApiError | NetworkError | undefined
  answered: boolean
  /** Cancelled before it answered: unsubscribed on its first answer. */
  cancelled: boolean
}

export interface OpenRuns {
  /** The loaded open runs, the oldest first. */
  items: Readonly<{ value: RunItem[] }>
  /** Every open run, loaded or not. */
  total: Readonly<{ value: number | undefined }>
  loading: Readonly<{ value: boolean }>
  error: Readonly<{ value: ApiError | NetworkError | undefined }>
  /** The slots the pages hold now, cancelled ones still waiting for their answer included. */
  subscriptions: Readonly<{ value: number }>
  retry(): void
}

/** The open runs, at most pageSize × maximumPages of them, on the connection given. */
export function useOpenRuns(connection: MaybeRefOrGetter<LiveConnection>, pageSize: number, maximumPages: number): OpenRuns {
  /** The pages in order of their offset; the held ones that wait to be cancelled are kept apart. */
  const pages = shallowRef<Page[]>([])
  const leaving = shallowRef<Page[]>([])
  let current: LiveConnection | undefined

  const changed = (): void => {
    triggerRef(pages)
    triggerRef(leaving)
    adjust()
  }

  const subscribe = (offset: number): Page => {
    const page: Page = { offset, subscription: undefined, data: undefined, error: undefined, answered: false, cancelled: false }
    const query = { filter: openFilter, sort: ['createdAt'] as const, limit: pageSize, ...(offset > 0 ? { offset } : {}) }
    page.subscription = current!.subscribe(live.runs, query, {
      next: (state) => {
        page.data = state.data
        page.error = undefined
        answer(page)
      },
      error: (refusal) => {
        page.error = refusal
        answer(page)
      },
      end: () => {
        page.data = undefined
      },
    })
    return page
  }

  const answer = (page: Page): void => {
    page.answered = true
    if (page.cancelled) {
      page.subscription?.unsubscribe()
      leaving.value = leaving.value.filter((held) => held !== page)
    }
    changed()
  }

  const cancel = (page: Page): void => {
    if (page.answered) {
      page.subscription?.unsubscribe()
      return
    }
    page.cancelled = true
    leaving.value = [...leaving.value, page]
  }

  /** Moves the pages one step toward what the first page's total asks for. */
  const adjust = (): void => {
    if (current === undefined) return
    const first = pages.value[0]
    if (first === undefined) {
      pages.value = [subscribe(0)]
      return
    }
    const total = first.data?.total
    if (total === undefined) return
    const wanted = Math.min(maximumPages, Math.max(1, Math.ceil(total / pageSize)))
    if (pages.value.length > wanted) {
      for (const page of pages.value.slice(wanted)) cancel(page)
      pages.value = pages.value.slice(0, wanted)
      return
    }
    // one subscribe in flight at most: the last page answered and no cancelled page still waits
    // for its answer (it holds its slot until then)
    const last = pages.value[pages.value.length - 1]!
    if (pages.value.length < wanted && last.answered && leaving.value.length === 0) {
      pages.value = [...pages.value, subscribe(pages.value.length * pageSize)]
    }
  }

  const stop = (): void => {
    for (const page of [...pages.value, ...leaving.value]) page.subscription?.unsubscribe()
    pages.value = []
    leaving.value = []
  }

  // Another identity's pair or connection starts the pages again on it.
  watch(() => toValue(connection), (next) => {
    stop()
    current = next
    adjust()
  }, { immediate: true })
  onScopeDispose(() => {
    stop()
    current = undefined
  })

  const items = computed(() => {
    const seen = new Set<string>()
    return pages.value.flatMap((page) => page.data?.items ?? []).filter((run) => !seen.has(run.id) && seen.add(run.id) !== undefined)
  })
  return {
    items,
    total: computed(() => pages.value[0]?.data?.total),
    loading: computed(() => pages.value[0]?.data === undefined && pages.value[0]?.error === undefined),
    error: computed(() => pages.value.map((page) => page.error).find((error) => error !== undefined)),
    subscriptions: computed(() => pages.value.length + leaving.value.length),
    retry: () => {
      for (const page of pages.value) page.subscription?.retry()
    },
  }
}
