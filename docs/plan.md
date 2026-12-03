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
| W5 | Verdict by tree (B3): a run whose tree, recipe and image were green is answered without a sandbox. Trust computation and the origin mirror (B12). | open |
| W6 | The UI: shell, login by API key, the Live page from `docs/mockups/live.html` on live subscriptions (B43), the Run page with the live log. | open |
| W7 | Fact records and stage times of a run (B8, B41), Prometheus metrics, the rollups Live reads. | open |
| W17 | Housekeeping on a schedule: prune `refs/accepted/*` and unreferenced objects (`git gc`), old run logs and leftover workspaces; the limits it keeps are configuration. Known limit until then: the data directory grows with the runs (`docs/deployment.md`). | open |

## M3: agent, pool, cache

Contracts B80 to B99 of `docs/design.md`. W8e, W8a and W8b can run in parallel; after W8c three tracks run in
parallel: W9a, W9b, W9d (workspace, pool, fixtures), W9c (overlay layers) and W10a, W10b (build cache). Every
package names the stages (B97) and metrics it adds; the agent's metrics live on its own registry (B99).

| Package | Scope | Depends on | Status |
|---------|-------|------------|--------|
| W8a | Runner (B85): `builder runner` as PID 1, the frame protocol in a package the agent shares, non-dumpable, reaping, `stop`, the end that takes the container down. Tests: protocol and reaping in process; a container test in CI with the binary mounted: a job that leaves zombies, one that ignores SIGTERM, one that tries to trace PID 1 and to reach the socket after the handshake. No stage or metric (the agent times the handoff). | - | open |
| W8e | Bounds at intake (B90's first sentence, B71): a tree's totals counted when the run is queued, from its parent base and the difference, else by one walk; stored on the run; a tree over a bound or with a submodule `errored` before it is offered. M1's executor drops its walk before the checkout. Stage `intake` carries it. | - | open |
| W8b | Agent socket on the server (B81 to B84, B87's server side): role `agent`, table and live resource `agents`, `/api/v1/agents/socket`, the hub behind `service.Agents`, the guarded assignment with its fence, `settled`, the grace and backstop deadlines, the log copy by offset, the reconciliation of running runs with an agent; columns `runs.agent_id`, `assignment_fence`, `sandbox_kind`. M1's executor becomes the in-process implementation of `service.Agents`, chosen by `EXECUTION` (`server` until W8d, or `agent`). Tests drive a fake agent over a real socket: delivery, reconnect, grace, stale fence, cancel, a server restart with a held run, two sessions of one agent. Stages `assign`, `deliver`, `report`; metrics `builder_agents_connected`, `builder_agent_connections_total{outcome}`, `builder_agent_disconnects_total{reason}`, `builder_assignments_total{outcome}`, `builder_runs_lost_total{reason}`, `builder_runs_launch_seconds{sandbox}`. | W7 | open |
| W8c | The agent (B80, B81, B83, B84, B86, B87's agent side, B88 without overlay layers and fixtures): `builder agent` with its settings, data directory, lock and instance, `HostShare` of version 1, a runtime client on the Engine API (replacing the server's `internal/client/docker`), image digests kept by the runtime's image events, sandbox names that are never reused (no removal before a create), a cold sandbox per run with the runner as PID 1 and the workspace checked out at the run's tree by B69 in the agent's directory, the evidence of B86, the outcome file, the log relay, the self-fence, the removal of its leftovers, `/metrics`, `/health`, `/ready`, `builder agent probe`, and the `pool` frame with the image digests it holds, which B74's key now uses. Tests: the agent against a test server with a fake runtime; the docker suite end to end. Stages `claim` (cold: `image`, `network`, `checkout`, `container`, `events`), `handoff`, `command`, `collect`; metrics `builder_agent_runs_executing`, `builder_agent_runtime_calls_total{call,outcome}`, `builder_agent_runtime_call_duration_seconds{call}`, `builder_agent_socket_reconnects_total`, `builder_agent_log_bytes_total`. | W8a, W8b | open |
| W8d | Switch-over: compose service `agent`; the server loses the runtime socket, its group, the Docker client in its image's use, `DOCKER_BINARY`, `RUNS_AT_ONCE`, `SANDBOX_*` and M1's executor (`EXECUTION` goes); `docs/deployment.md` with the upgrade (drain the runs first; M1's sandboxes and cache directories); alerts in `deploy/prometheus` (no agent connected, runs lost). Measured on the deployed host: the launch with a cold sandbox. | W8c | open |
| W9a | Workspace prepared and applied (B90): preparation at a base, the apply of a difference, bounds from the difference, content-derived times, the workspace's own `.git`, the equality check; the cold path prepares at the run's tree the same way. Tests: apply against a full checkout for random pairs of trees (files, modes, links, times equal; `git status` clean), a directory that becomes a file and the reverse, a symlink that would lead out, a submodule, the bounds, Go's test cache replaying across two workspaces and not after a change of equal size. Stage `apply`; metrics `builder_agent_apply_seconds`, `builder_agent_apply_files`. | W8c | open |
| W9b | Ready pool (B89): `projects.readySandboxes`, `poolTargets`, the sandbox's states, claim, following a new base, the cold fallback, the `prepare` hint of B82, the agent preference, `sandbox_facts` (B98). Stage `claim` of a ready sandbox; metrics `builder_pool_sandboxes{state}`, `builder_pool_claims_total{source}`, `builder_pool_prepare_seconds{step}`, `builder_pool_ready_age_seconds`, `builder_pool_failures_total{step}`. Done when B97's budget holds on the deployed host. | W9a | open |
| W9c | Overlay caches (B92): layers and generations, overlay volumes, `cacheWriter` on keys, promotion on `settled`, the empty first generation, the bound. Tests: a copy-up leaves the lower layer unchanged; a promotion adds new paths only; a symlink, a whiteout and a device in an upper; promotions that coalesce; a generation removed only once unmounted. Metrics `builder_layer_generations_total{outcome}`, `builder_layer_bytes`, `builder_layer_promotions_total{outcome}`. | W8c | open |
| W9d | Fixtures (B91): the projects' `fixtures`, containers on the sandbox's network, `prepare` containers, the template and the run's database, the key and its check at claim, the environment, the failure answers. Stage `fixtures`, and each fixture's steps in `sandbox_facts`; metrics `builder_fixture_prepare_seconds{fixture,step}`, `builder_fixture_failures_total{fixture,class}`, `builder_fixture_rebuilds_total`. | W9b | open |
| W10a | Cache store and the program in a sandbox (B93, B94 in a sandbox, `cache_session_facts` of B98): the store, the ingest after the verdict, eviction in two phases, `builder cache program` reading `/cache/store` and writing `/cache/session`, `GOCACHEPROG` in the sandbox's environment. Tests: a build twice where the second hits by path on a read-only mount; a body that fails its check; a session over its bound; the eviction of an entry a running sandbox was answered. Metrics `builder_cache_store_bytes`, `builder_cache_store_entries{class}`, `builder_cache_evictions_total`, `builder_cache_ingest_entries_total{outcome}`, `builder_cache_ingest_seconds`, `builder_cache_session_gets_total{result,source}`. | W8c, W9c (`cacheWriter`) | open |
| W10b | Remote cache (B95, B94 outside a sandbox): role `cache` bound to a project, the four routes, zstd, read-through with joined lookups, fail open, session reports. Tests: two programs on two directories sharing hits through one server; a corrupt body; a server that answers late or not at all. Metrics `builder_cache_http_bytes_total{direction}`, `builder_cache_integrity_failures_total{side}`, and MET-003's per route. | W10a | open |

Done when, measured on the deployed host:

1. Launch: 20 consecutive `builder run check` of this repository, each changing one file, with a ready sandbox:
   from the push received to the command's first instruction (`builder_runs_launch_seconds{sandbox="ready"}`
   and the runs' stages) the median is under 300 ms and no run is over 500 ms; every stage of B97 is within its
   budget at the median.
2. Cache across two runs: a green run requested with a `cacheWriter` key, then a run of a tree that changes one
   Go file: the second run's cache session answers at least 90 % of its Go build gets from the store, and its
   `command` stage is shorter than the first run's.
3. Fixture seeded ahead: a project whose PostgreSQL fixture migrates and seeds a row in `prepare`; a recipe that
   reads that row from `BUILDER_POSTGRES_URL` is green and its `fixtures` stage is 0.
4. Failures: the agent killed during a run gives `errored` "the agent restarted" at its next hello; the server
   restarted during a run lets the run end with its verdict and its whole log.
5. The server's container has no runtime socket; a remote `builder cache program` with a `cache` key gets hits
   over HTTP.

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
