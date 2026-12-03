# UI notes

## The Live page's figures (W7, design B43)

The server keeps the figures the Live page shows (`docs/mockups/live.html`) as one live object,
`runFigures` (`GET /api/v1/run-figures?project=<name>`, on the socket the target `runFigures`). Without
`project` it answers every project's figures, with it one project's. The page subscribes to it once per
scope and renders what each push carries; it computes nothing itself and polls nothing:

| Field | Meaning on the page |
|-------|---------------------|
| `waiting`, `queued`, `running` | the runs open now |
| `green`, `red`, `errored` | today's finished runs by verdict |
| `timeToVerdictMedianMs`, `timeToVerdictPercentile90Ms` | median and 90th percentile from request to verdict of today's finished runs; null without one |
| `queueWaitMedianMs` | median wait for a slot of the runs that got one in the last hour; null without one |
| `savedSeconds` | execution time saved today by runs answered from the record (design B74): the sum of their `savedSeconds` |
| `slotsInUse`, `slotsTotal` | the server's slots (`RUNS_AT_ONCE`) |
| `day`, `timeZone` | the day "today" means, in the server's `TIME_ZONE` |
| `rebuilding` | the server rebuilds the figures from the record (at its start, after a lost connection); show them as possibly behind |
| `truncated` | a sample set of the durations reached the server's capacity (200 000 samples per scope): the counts stay exact, the medians and percentiles leave out the runs past it; show the durations as partial |

`useLive(live.runFigures, {})` (or `{ project }`) from the generated client (`ui/src/api`) is the whole wiring.
Each push is one consistent snapshot: a run in transition is never counted twice. The figures change with
every run transition, at midnight, and when a queue wait leaves the last hour; nothing else pushes them.

The Run page shows a run's stages (design B8) from the run itself: `stages` holds the times of the
boundaries it passed and the sizes measured on the way, `stageDurations` how long each stage took, in the
order a run passes them, each from the previous boundary the run reached to its own, so they add up to
`verdict`, last (request to verdict). Between queued and the command they are fine-grained: queue, slot,
checkout, prepare, image, network, container, events, start, launch.
