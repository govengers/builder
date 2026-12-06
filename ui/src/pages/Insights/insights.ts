// The Insights page's series (design B118), drawn from the server's rollups as they arrive: the page
// adds up nothing the server did not, it only groups the stages for the chart of where the time goes
// and names the numbers. Every stage of B8 belongs to one group (typed over the generated Stage, so
// a stage the server adds fails the type check until it has a group).
import type { InsightsItem, InsightsTotal, Stage } from '@/api/types'

export type StageGroup = 'intake' | 'queue' | 'prepare' | 'agent' | 'command' | 'finish'

/**
 * The groups in the chart's fixed order, each with its series colour from palette.css. The colours
 * follow the group, never its position: the agent's group, added later, has s6.
 */
export const stageGroups: { key: StageGroup; label: string; colour: string }[] = [
  { key: 'intake', label: 'Push and intake', colour: 'var(--chart-s1)' },
  { key: 'queue', label: 'Queue and dispatch', colour: 'var(--chart-s2)' },
  { key: 'prepare', label: 'Sandbox prepared', colour: 'var(--chart-s3)' },
  { key: 'agent', label: 'On the agent (unsplit)', colour: 'var(--chart-s6)' },
  { key: 'command', label: 'Command', colour: 'var(--chart-s4)' },
  { key: 'finish', label: 'Removal and record', colour: 'var(--chart-s5)' },
]

/**
 * Which group each stage's time counts in; verdict (request to verdict) spans them all and counts in
 * none. assign and deliver (B99) are an agent's run's assignment and its delivery to the agent,
 * before any sandbox, so they count with the queue. The agent's own stages (B99): fetch, claim,
 * fixtures, apply and handoff prepare its sandbox, command is the command's, collect ends it with
 * the removal and the record. report is the rest of the time from the agent's receipt of its
 * assignment to the leader's receipt of its verdict (B8, B99): for a run whose agent sent no stages
 * the whole execution on the agent, so it is a group of its own, never Command's or the removal's.
 */
export const groupOfStage: Record<Exclude<Stage, 'verdict'>, StageGroup> = {
  request: 'intake', push: 'intake', intake: 'intake',
  queue: 'queue', slot: 'queue', assign: 'queue', deliver: 'queue',
  checkout: 'prepare', prepare: 'prepare', image: 'prepare', network: 'prepare', container: 'prepare', events: 'prepare',
  start: 'prepare', launch: 'prepare',
  fetch: 'prepare', claim: 'prepare', fixtures: 'prepare', apply: 'prepare', handoff: 'prepare', collect: 'finish',
  report: 'agent',
  command: 'command',
  remove: 'finish', record: 'finish',
}

/** The milliseconds the executed runs of a day or week spent in each group. */
export function timeByGroup(total: InsightsTotal): Record<StageGroup, number> {
  const time: Record<StageGroup, number> = { intake: 0, queue: 0, prepare: 0, agent: 0, command: 0, finish: 0 }
  for (const stage of total.stages ?? []) {
    if (stage.stage === 'verdict') continue
    time[groupOfStage[stage.stage]] += stage.milliseconds
  }
  return time
}

/** The figures of the read's whole period, for the tiles: sums of its weeks. */
export interface Period {
  runs: number
  green: number
  red: number
  errored: number
  replayed: number
  savedSeconds: number
  fixLoops: number
  fixLoopSeconds: number
  abandonedLoops: number
}

export function periodOf(insights: InsightsItem): Period {
  const period: Period = { runs: 0, green: 0, red: 0, errored: 0, replayed: 0, savedSeconds: 0, fixLoops: 0, fixLoopSeconds: 0, abandonedLoops: 0 }
  for (const week of insights.weeks ?? []) {
    period.runs += week.runs
    period.green += week.green
    period.red += week.red
    period.errored += week.errored
    period.replayed += week.replayed
    period.savedSeconds += week.savedSeconds
    period.fixLoops += week.fixLoops
    period.fixLoopSeconds += week.fixLoopSeconds
    period.abandonedLoops += week.abandonedLoops
  }
  return period
}

/** The mean length of the fix loops of a week or period, in milliseconds; undefined without one. */
export function meanLoop(loops: number, seconds: number): number | undefined {
  return loops === 0 ? undefined : (seconds / loops) * 1000
}

/** A share in whole percent; undefined of nothing. */
export function share(part: number, whole: number): number | undefined {
  return whole === 0 ? undefined : Math.round((part / whole) * 100)
}
