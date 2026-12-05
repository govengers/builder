// What the bar and line charts share (docs/ui.md, the dataviz rules): the plot's geometry, a
// recessive scale of round ticks, the x labels thinned to fit, and the path of a bar whose data end
// is rounded and anchored to the baseline.

/** One series of a chart: its name, its colour (a palette.css variable) and a value per category. */
export interface Series {
  key: string
  label: string
  colour: string
  values: (number | null)[]
}

/** The plot's margins and height in drawing units; its width is the chart's (a wide chart draws wider, so its text keeps its size). */
export const plot = { height: 200, left: 52, right: 8, top: 8, bottom: 22 } as const

/** Round ticks from 0 to at least max, about four of them; whole numbers only for a count. */
export function ticks(max: number, whole = false): number[] {
  if (max <= 0) return [0, 1]
  const rough = max / 4
  const magnitude = 10 ** Math.floor(Math.log10(rough))
  const factors = whole && magnitude < 1 ? [] : whole && magnitude === 1 ? [1, 2, 5, 10] : [1, 2, 2.5, 5, 10]
  const step = Math.max(whole ? 1 : 0, factors.map((factor) => factor * magnitude).find((candidate) => candidate >= rough) ?? 10 * magnitude)
  const count = Math.ceil(max / step)
  return Array.from({ length: count + 1 }, (_, index) => index * step)
}

/** The indexes of the categories whose label shows: at most about eight, the last always. */
export function labelled(count: number): Set<number> {
  const every = Math.max(1, Math.ceil(count / 8))
  const shown = new Set<number>()
  for (let index = count - 1; index >= 0; index -= every) shown.add(index)
  return shown
}

/** A bar from y (its top) down to bottom, x to x + width, its top corners rounded by radius. */
export function barPath(x: number, y: number, width: number, bottom: number, radius: number): string {
  const r = Math.max(0, Math.min(radius, width / 2, bottom - y))
  return `M${x},${bottom}V${y + r}Q${x},${y} ${x + r},${y}H${x + width - r}Q${x + width},${y} ${x + width},${y + r}V${bottom}Z`
}

/** The runs of consecutive values a line draws, as indexes: a missing value (null) ends a run. A run of one is an isolated day, drawn as a marker. */
export function segmentsOf(values: readonly (number | null)[]): number[][] {
  const segments: number[][] = []
  let current: number[] = []
  values.forEach((value, index) => {
    if (value === null) {
      if (current.length > 0) segments.push(current)
      current = []
      return
    }
    current.push(index)
  })
  if (current.length > 0) segments.push(current)
  return segments
}

/** The fewest decimals (up to three) that show value exactly. */
function decimalsOf(value: number): number {
  for (let decimals = 0; decimals < 3; decimals++) {
    const scaled = value * 10 ** decimals
    if (Math.abs(scaled - Math.round(scaled)) < 1e-9) return decimals
  }
  return 3
}

/**
 * A tick of a duration scale, its precision from the scale's step: milliseconds under a second's
 * step ("25 ms", "2.5 ms"), seconds with the step's decimals under a minute's ("0.25 s", "15 s"),
 * then the clock of every duration (clock). Ticks of a fine scale never all read "0.0 s".
 */
export function durationTick(milliseconds: number, step: number, clock: (milliseconds: number) => string): string {
  if (step < 1000) return `${milliseconds.toFixed(decimalsOf(step))} ms`
  if (step < 60_000) return `${(milliseconds / 1000).toFixed(decimalsOf(step / 1000))} s`
  return clock(milliseconds)
}
