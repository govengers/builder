import type { Clock } from '@/api/runtime'

/** A clock the test moves on by hand. */
export class ManualClock implements Clock {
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
