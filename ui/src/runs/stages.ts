// The stages of a run as the server measured them (design B8, docs/ui.md): stageDurations in the
// order a run passes them, `verdict` last (request to verdict), and the sizes measured on the way.
// The page computes none of them; it names them and formats the sizes.
import type { RunItem, Stage } from '@/api/types'
import { formatBytes } from '@/ui/format'

export const stageLabels: Record<Stage, string> = {
  request: 'Request', push: 'Push', intake: 'Intake', queue: 'Queue', slot: 'Slot', checkout: 'Checkout',
  prepare: 'Prepare', image: 'Image', network: 'Network', container: 'Container', events: 'Events', start: 'Start',
  launch: 'Launch', command: 'Command', remove: 'Remove', record: 'Record', verdict: 'Request to verdict',
}

/** The stages the run passed, each with how long it took; the total (`verdict`) apart. */
export function measuredStages(run: RunItem): { stages: { label: string; milliseconds: number }[]; total: number | undefined } {
  const durations = run.stageDurations ?? []
  return {
    stages: durations.filter((each) => each.stage !== 'verdict').map((each) => ({ label: stageLabels[each.stage], milliseconds: each.milliseconds })),
    total: durations.find((each) => each.stage === 'verdict')?.milliseconds,
  }
}

/** The sizes measured on the way, as fact rows; a size not measured yet is left out. */
export function measuredSizes(run: RunItem, locale = 'en'): [string, string][] {
  const { packBytes, packObjects, checkoutFiles, checkoutBytes, logBytes } = run.stages
  const rows: [string, string][] = []
  if (packBytes !== null) rows.push(['Pushed pack', `${formatBytes(packBytes, locale)}${packObjects === null ? '' : `, ${packObjects} objects`}`])
  if (checkoutBytes !== null) rows.push(['Checkout', `${formatBytes(checkoutBytes, locale)}${checkoutFiles === null ? '' : `, ${checkoutFiles} files`}`])
  if (logBytes !== null) rows.push(['Log', formatBytes(logBytes, locale)])
  return rows
}
