// The one tooltip of the charts (as in docs/mockups/live.html): a mark hands its content to
// `showTip` on pointer move and focus, ChartTip.vue (mounted once in App.vue) draws it next to the
// pointer or the focused mark. Content is text only. A mark also carries the same words as its
// aria-label, so the tooltip never holds what assistive technology would miss.
import { shallowRef } from 'vue'

export interface TipContent {
  title: string
  rows?: [label: string, value: string][]
}

export interface TipState extends TipContent {
  x: number
  y: number
}

export const tip = shallowRef<TipState | undefined>()

/** The words of a tip in one line, for the mark's aria-label. */
export function tipLabel(content: TipContent): string {
  return [content.title, ...(content.rows ?? []).map(([label, value]) => `${label} ${value}`)].join(', ')
}

/** The handlers a mark binds with v-on: the tip follows the pointer, or sits below the focused mark. */
export function tipHandlers(content: () => TipContent) {
  return {
    pointermove: (event: PointerEvent) => {
      tip.value = { ...content(), x: event.clientX, y: event.clientY }
    },
    pointerleave: () => {
      tip.value = undefined
    },
    focus: (event: FocusEvent) => {
      const box = (event.currentTarget as Element).getBoundingClientRect()
      tip.value = { ...content(), x: box.left, y: box.bottom }
    },
    blur: () => {
      tip.value = undefined
    },
  }
}
