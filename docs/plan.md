# builder: plan and ledger

Milestones are vertical slices (design B51). A work package is one pull request: implemented,
reviewed twice (correctness, standards and specification by two independent reviewers), CI green,
merged. `Status` is `open`, `in progress`, `in review`, `merged` or `deployed`.

## M1: walking skeleton (caller, snapshot, push, sandbox, log, verdict)

| Package | Scope | Status |
|---------|-------|--------|
| W1 | Service skeleton from the standards' service template: configuration, wide events, metrics, PostgreSQL with migrations, API keys, the livewire registry with `projects` and `runs` (design "API of M1"), generated Go client and OpenAPI document, image, CI. | merged |
| W2 | Git remote (B10), intake of a pushed snapshot, the run's state machine, execution in a sandbox container with the caches mounted, the log stream, the verdict (B14). | merged |
| W3 | The `builder` CLI: configuration, `run` with the snapshot (B11), `runs`, `log`, `cancel`, exit codes (B14). | merged |
| W4 | Deployment example with compose (`deploy/compose`), the sandbox image for Go and Bun projects (`docker/sandbox.Dockerfile`), `docs/deployment.md`. | deployed |

Done when: `builder run check` in a checkout of this repository runs `just check-sandbox` (design B73) on a
deployed instance and exits with the verdict.

## M2: answered from the record, and visible

| Package | Scope | Status |
|---------|-------|--------|
| W5a | Answered from the record (B3, B74): a queued run whose tree, recipe and image digest were green in an executed run is finished green without a slot and without a sandbox; `fresh`, the CLI's `--fresh` and `builder log --source`, metrics of the answers and the time saved. | in review |
| W5b | Trust computation and the origin mirror (B12). | open |
| W6 | The UI: shell, login by API key, the Live page from `docs/mockups/live.html` on live subscriptions (B43), the Run page with the live log. | open |
| W7 | Fact records and stage times of a run (B8, B41), Prometheus metrics, the rollups Live reads. | open |
| W17 | Housekeeping on a schedule: prune `refs/accepted/*` and unreferenced objects (`git gc`), old run logs and leftover workspaces; the limits it keeps are configuration. Known limit until then: the data directory grows with the runs (`docs/deployment.md`). | open |

## M3: agent, pool, cache

| Package | Scope | Status |
|---------|-------|--------|
| W8 | The agent behind its interface, its WebSocket to the server, assignments as a live subscription with lease and fencing token, the runner in the sandbox (B1, B20). | open |
| W9 | The ready pool (B2), overlay caches (B22), fixtures: PostgreSQL template, Redis, S3. | open |
| W10 | Build cache server and `builder cache program` with classes (B30 to B32). | open |

## M4: units

| Package | Scope | Status |
|---------|-------|--------|
| W11 | Go units: build once, content keys, result store, chunks and the per-run queue (B23, B24). | open |
| W12 | Retries, no fail-fast, attach and supersede (B6, B25, B26). | open |
| W13 | Bun and Playwright units. | open |
| W14 | Flakiness: flips, context, classes, burn-in, the Flakiness page (B42). | open |

## M5: the rest of the pages and version 2

| Package | Scope | Status |
|---------|-------|--------|
| W15 | Tests, Cache, Fleet and Insights pages. | open |
| W16 | Agents on other hosts: registration, routing by architecture and capacity, remote cache access (B50). | open |
