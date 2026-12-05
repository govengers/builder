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
