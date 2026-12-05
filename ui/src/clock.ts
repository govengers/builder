// One clock for every ticking value on screen (a run's elapsed time): a frame-aligned tick while
// a view needs it, nothing otherwise. It only redraws; nothing ever fetches on it (design B43).
import { onScopeDispose, readonly, ref, type Ref } from 'vue'

const now = ref(Date.now())
let users = 0
let timer: ReturnType<typeof setInterval> | undefined

/** The current time in milliseconds, ticking every `100 ms` while at least one caller's scope lives. */
export function useNow(): Readonly<Ref<number>> {
  users++
  if (timer === undefined) {
    now.value = Date.now()
    timer = setInterval(() => (now.value = Date.now()), 100)
  }
  onScopeDispose(() => {
    users--
    if (users === 0 && timer !== undefined) {
      clearInterval(timer)
      timer = undefined
    }
  })
  return readonly(now)
}
