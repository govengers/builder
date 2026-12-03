// The open runs the Live page lists: the oldest first, at most `maximumPages` pages of the live
// list, each page its own offset-mode subscription (one slot of the engine's bounded set per
// socket). Pages are added and stopped as the list's total moves, so the number of subscriptions
// never exceeds the bound, however runs arrive and leave (design B43). The pages update one by
// one: a row that moves between two pages shows once (deduplicated by id), and when an older run
// ends a row can be missing from both neighbouring pages for one update, accepted until W7's
// rollups replace these reads (docs/ui.md).
import { computed, effectScope, onScopeDispose, shallowReactive, watch, type EffectScope, type MaybeRefOrGetter } from 'vue'
import { live } from '@/api/api'
import type { ApiError, LiveConnection, NetworkError } from '@/api/runtime'
import type { RunsFilter } from '@/api/filters'
import type { RunItem } from '@/api/types'
import { useLiveList, type LiveList } from '@/api/vue'

const openFilter: RunsFilter = { where: { field: 'state', op: 'in', value: ['waiting', 'queued', 'running'] } }

type RunsList = LiveList<{ filter?: RunsFilter; sort?: readonly string[]; limit?: number }, RunItem>

export interface OpenRuns {
  /** The loaded open runs, the oldest first. */
  items: Readonly<{ value: RunItem[] }>
  /** Every open run, loaded or not. */
  total: Readonly<{ value: number | undefined }>
  loading: Readonly<{ value: boolean }>
  error: Readonly<{ value: ApiError | NetworkError | undefined }>
  /** The subscriptions open now: the pages loaded. */
  subscriptions: Readonly<{ value: number }>
  retry(): void
}

/** The open runs, at most pageSize × maximumPages of them, on the connection given. */
export function useOpenRuns(connection: MaybeRefOrGetter<LiveConnection>, pageSize: number, maximumPages: number): OpenRuns {
  const page = (number: number): RunsList => {
    const list = useLiveList(live.runs, { connection, filter: openFilter, sort: ['createdAt'], limit: pageSize }) as unknown as RunsList
    list.page.value = number
    return list
  }
  const first = page(1)
  const more = shallowReactive<{ scope: EffectScope; list: RunsList }[]>([])
  watch(() => first.total.value, (total) => {
    const wanted = Math.min(maximumPages, Math.max(1, Math.ceil((total ?? 0) / pageSize))) - 1
    while (more.length < wanted) {
      const scope = effectScope(true)
      const list = scope.run(() => page(more.length + 2))!
      more.push({ scope, list })
    }
    while (more.length > wanted) more.pop()!.scope.stop()
  }, { immediate: true })
  onScopeDispose(() => {
    for (const { scope } of more) scope.stop()
  })
  const lists = computed(() => [first, ...more.map(({ list }) => list)])
  const items = computed(() => {
    const seen = new Set<string>()
    return lists.value.flatMap((list) => list.items.value).filter((run) => !seen.has(run.id) && seen.add(run.id) !== undefined)
  })
  return {
    items,
    total: computed(() => first.total.value),
    loading: computed(() => first.loading.value),
    error: computed(() => lists.value.map((list) => list.error.value).find((error) => error !== undefined)),
    subscriptions: computed(() => lists.value.length),
    retry: () => {
      for (const list of lists.value) list.retry()
    },
  }
}
