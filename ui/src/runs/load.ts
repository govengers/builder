// The load on a run's command (design B133, docs/ui.md) as the Run page's facts: the server's
// figures named and formatted; a figure that is unknown is left out, and so is a run without load.
import type { RunItem } from '@/api/types'
import { formatBytes } from '@/ui/format'

export function loadFacts(run: Pick<RunItem, 'load'>, locale = 'en'): [string, string][] {
  const load = run.load
  if (load === null) return []
  const seconds = (value: number): string => `${value.toLocaleString(locale, { maximumFractionDigits: 1 })} s`
  const rows: [string, string][] = []
  if (load.cpuSeconds !== null) {
    rows.push(['CPU used', `${seconds(load.cpuSeconds)}${load.cpuLimit === null ? '' : `, limit ${load.cpuLimit} CPUs`}`])
  }
  if (load.throttledSeconds !== null) {
    rows.push(['Throttled', `${seconds(load.throttledSeconds)}${load.throttledPercent === null ? '' : `, ${Math.round(load.throttledPercent)} % of periods`}`])
  }
  const waits = ([['CPU', load.cpuWaitSeconds], ['memory', load.memoryWaitSeconds], ['IO', load.ioWaitSeconds]] as const)
    .flatMap(([name, value]) => (value === null ? [] : [`${name} ${seconds(value)}`]))
  if (waits.length > 0) rows.push(['Waited for', waits.join(', ')])
  if (load.memoryPeakBytes !== null) {
    const limit = load.memoryLimitBytes === null ? '' : ` of ${formatBytes(load.memoryLimitBytes, locale)}`
    rows.push(['Memory peak', `${formatBytes(load.memoryPeakBytes, locale)}${limit}`])
  }
  if (load.neighbours !== null) rows.push(['Neighbours', String(load.neighbours)])
  return rows
}
