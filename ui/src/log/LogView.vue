<script setup lang="ts">
// The live log of a run (design B72): LogStream reads it over its WebSocket, LogBuffer parses it,
// and this view renders only the lines in its window, so a 16 MiB log (B71) stays responsive.
// It follows the tail until the reader scrolls up (or presses Pause) and follows again on Follow.
// Every segment is text in a span with classes and a computed colour: no byte of a log becomes
// markup (ansi.ts). A line longer than the view shows ends with what was cut; Download saves the
// raw log. A run without a log yet shows so, and the stream is asked again when the
// run's state changes; the verdict is the run's, never read from a closed socket.
import { computed, nextTick, onBeforeUnmount, onMounted, ref, shallowRef, watch } from 'vue'
import type { RunState } from '@/api/types'
import { verdictWord } from '@/runs/status'
import { signedOut } from '@/session'
import { formatBytes } from '@/ui/format'
import Button from '@/ui/Button/Button.vue'
import Icon from '@/ui/Icon/Icon.vue'
import { segmentClasses, segmentStyle } from './ansi'
import { LogBuffer } from './buffer'
import { useLogStream } from './follow'
import { type LogStream, type LogEnd, type LogStatus, type LogUnit } from './stream'

/** With unit, the log of that attempt, and state says how the attempt stands. */
const props = defineProps<{ run: string; state: RunState; unit?: LogUnit }>()

/** The height of one line in px: the window's arithmetic and the CSS agree on it. */
const lineHeight = 20
const overscan = 30

const buffer = shallowRef(new LogBuffer())
const version = ref(0)
const status = ref<LogStatus>('connecting')
const end = ref<LogEnd>()
const follow = ref(true)
const scroller = ref<HTMLElement | null>(null)
const scrollTop = ref(0)
const viewport = ref(480)
let frame = 0
let stream: LogStream | undefined
const openStream = useLogStream()

function start(): void {
  buffer.value = new LogBuffer()
  end.value = undefined
  version.value++
  stream = openStream({
    runID: props.run,
    unit: props.unit,
    onBytes: (bytes) => {
      buffer.value.append(bytes)
      schedule()
    },
    onRestart: () => {
      buffer.value = new LogBuffer()
      buffer.value.append(new TextEncoder().encode('[builder] the unit was taken back from its agent: this is the next agent\'s log, from its beginning\n'))
      schedule()
    },
    onEnd: (closing) => {
      end.value = closing
      schedule()
    },
    onStatus: (next) => (status.value = next),
    onSignedOut: signedOut,
  })
  status.value = stream.status
}

/** One redraw per frame however many chunks arrive in it. */
function schedule(): void {
  if (frame !== 0) return
  frame = requestAnimationFrame(() => {
    frame = 0
    version.value++
    if (follow.value) void nextTick(toBottom)
  })
}

function toBottom(): void {
  const element = scroller.value
  if (element !== null) element.scrollTop = element.scrollHeight
}

function onScroll(): void {
  const element = scroller.value
  if (element === null) return
  scrollTop.value = element.scrollTop
  const atBottom = element.scrollHeight - element.scrollTop - element.clientHeight < lineHeight * 2
  if (!atBottom && follow.value) follow.value = false
  else if (atBottom && !follow.value) follow.value = true
}

function toggleFollow(): void {
  follow.value = !follow.value
  if (follow.value) toBottom()
}

const count = computed(() => {
  void version.value
  return buffer.value.count
})
const window_ = computed(() => {
  void version.value
  const first = Math.max(0, Math.floor(scrollTop.value / lineHeight) - overscan)
  const last = Math.min(count.value, Math.ceil((scrollTop.value + viewport.value) / lineHeight) + overscan)
  return { first, lines: Array.from({ length: Math.max(0, last - first) }, (_, offset) => ({ number: first + offset + 1, ...buffer.value.line(first + offset) })) }
})
const size = computed(() => {
  void version.value
  return buffer.value.size
})

// A run without a log, or a dropped stream waiting for its backoff, is asked again when the run moves.
watch(() => props.state, () => stream?.retry())
watch(() => [props.run, props.unit?.name, props.unit?.attempt], start)

let resize: ResizeObserver | undefined
onMounted(() => {
  start()
  resize = new ResizeObserver(() => (viewport.value = scroller.value?.clientHeight ?? viewport.value))
  if (scroller.value !== null) resize.observe(scroller.value)
})
onBeforeUnmount(() => {
  resize?.disconnect()
  cancelAnimationFrame(frame)
})

/** A run that ended has its whole log, or none. */
const ended = computed(() => props.state === 'finished' || props.state === 'cancelled')

/** The raw log as received, the lines past the view's cut included. */
function download(): void {
  const url = URL.createObjectURL(buffer.value.raw())
  const link = document.createElement('a')
  link.href = url
  link.download = `run-${props.run}.log`
  link.click()
  setTimeout(() => URL.revokeObjectURL(url), 0)
}

const statusText = computed(() => ({
  connecting: 'connecting', open: 'live', reconnecting: 'reconnecting', missing: 'no log yet', refused: 'not allowed', signedOut: 'signed out', pruned: 'pruned', stopped: 'stopped', ended: 'complete', closed: 'closed',
})[status.value])
</script>

<template>
  <section class="log" aria-label="Log">
    <div class="log__bar">
      <span class="log__status" :data-status="status" role="status">{{ statusText }}</span>
      <span class="log__size num">{{ formatBytes(size, 'en') }} · {{ count }} lines</span>
      <span v-if="end" class="log__end">end of log at byte {{ end.offset }} · {{ end.state }}<template v-if="end.verdict">, verdict {{ verdictWord(end) }}</template><template v-if="end.exitCode !== null">, exit code {{ end.exitCode }}</template></span>
      <span class="log__actions">
      <Button v-if="size > 0" size="sm" variant="ghost" data-action="downloadLog" @click="download">
        <template #icon><Icon name="download" /></template>Download
      </Button>
      <Button v-if="status !== 'missing'" size="sm" variant="ghost" data-action="followLog" :aria-pressed="follow" @click="toggleFollow">
        <template #icon><Icon :name="follow ? 'pause' : 'arrow-down'" /></template>{{ follow ? 'Pause' : 'Follow' }}
      </Button>
      </span>
    </div>
    <p v-if="status === 'missing' && ended" class="log__empty">This run has no log: it ended before its recipe started.</p>
    <p v-else-if="status === 'missing'" class="log__empty">No log yet. It starts when the run starts; this page follows it then.</p>
    <p v-else-if="status === 'refused'" class="log__empty">This session may not read the log.</p>
    <p v-else-if="status === 'pruned'" class="log__empty">The log was pruned: the run ended longer ago than the server keeps logs.</p>
    <p v-else-if="status === 'stopped' && count === 0" class="log__empty">The server ended the log stream.</p>
    <p v-if="count === 0 && status === 'open'" class="log__waiting">No output yet: the log follows the run live.</p>
    <p v-else-if="count === 0 && status === 'ended'" class="log__waiting">The run wrote no output.</p>
    <div v-show="status !== 'missing' && status !== 'refused' && status !== 'pruned' && count > 0" ref="scroller" class="log__scroller" tabindex="0" @scroll.passive="onScroll">
      <div class="log__space" :style="{ height: `${count * lineHeight}px` }">
        <div class="log__window" :style="{ transform: `translateY(${window_.first * lineHeight}px)` }">
          <div v-for="line in window_.lines" :key="line.number" class="log__line"><span class="log__number num" aria-hidden="true">{{ line.number }}</span><span
            v-for="(segment, index) in line.segments" :key="index" :class="segmentClasses(segment.style)" :style="segmentStyle(segment.style)">{{ segment.text }}</span><span
            v-if="line.cut > 0" class="log__cut">… {{ line.cut }} more characters, in the downloaded log</span></div>
        </div>
      </div>
    </div>
  </section>
</template>

<style scoped>
.log { display: grid; gap: var(--ui-space-2); min-width: 0; }
.log__bar { display: flex; flex-wrap: wrap; align-items: center; gap: var(--ui-space-3); color: var(--ui-muted); font-size: var(--ui-text-xs); }
.log__status { padding: 2px 8px; border: var(--ui-border-width) solid var(--ui-border); border-radius: var(--ui-radius-pill); color: var(--ui-ink-2); }
.log__actions { display: flex; gap: var(--ui-space-1); margin-inline-start: auto; }
.log__waiting { padding: var(--ui-space-4); color: var(--ui-muted); font-size: var(--ui-text-sm); }
.log__cut { margin-inline-start: var(--ui-space-2); color: var(--ui-muted); font-style: italic; }
.log__empty { padding: var(--ui-space-6); border: var(--ui-border-width) dashed var(--ui-border); border-radius: var(--ui-radius-control); color: var(--ui-muted); text-align: center; }
.log__scroller {
  height: min(65dvh, 44rem);
  overflow: auto;
  border: var(--ui-border-width) solid var(--ui-border);
  border-radius: var(--ui-radius-control);
  background: var(--ui-sunk);
  font-family: var(--ui-font-mono);
  font-size: var(--ui-text-xs);
}
.log__space { position: relative; min-width: max-content; }
.log__window { position: absolute; inset: 0 auto auto 0; min-width: 100%; }
.log__line { height: 20px; padding-inline-end: var(--ui-space-4); line-height: 20px; white-space: pre; color: var(--ui-ink-2); }
.log__number { display: inline-block; width: 4.5em; padding-inline-end: var(--ui-space-3); color: var(--ui-muted); text-align: right; user-select: none; }
.log-bold { font-weight: var(--ui-weight-semibold); }
.log-dim { opacity: 0.7; }
.log-italic { font-style: italic; }
.log-underline { text-decoration: underline; }
</style>
