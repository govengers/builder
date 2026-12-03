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
| W5 | Verdict by tree (B3): a run whose tree, recipe and image were green is answered without a sandbox. Trust computation and the origin mirror (B12). Pull request #11 splits it into W5a (B74) and W5b (trust and the origin mirror); W5b also brings the `clean` writer of the build cache store and the overlay layers and discards the interim `job` class (B94, B95). | open |
| W6 | The UI: shell, login by API key, the Live page from `docs/mockups/live.html` on live subscriptions (B43), the Run page with the live log. | open |
| W7 | Fact records and stage times of a run (B8, B41), Prometheus metrics, the rollups Live reads. | open |
| W17 | Housekeeping on a schedule: prune `refs/accepted/*` and unreferenced objects (`git gc`), old run logs and leftover workspaces; the limits it keeps are configuration. Known limit until then: the data directory grows with the runs (`docs/deployment.md`). | open |

## M3: agent, pool, cache

Contracts B80 to B101 of `docs/design.md`. Before M3 starts: W5a (B74, pull request #11) and W7 (pull request
#12) are merged; M3's rows use B74's key with its execution-policy fingerprint and commit. W8a, W8b and W8c run in
parallel; after W8e three tracks run in parallel: W9a, W9b, W9d (workspace, pool, fixtures), W9c (overlay layers),
and W10a, W10b (build cache). Every package names the stages (B99) and metrics it adds; the agent's metrics live
on its own registry (B101). W5b (M2) may land before or after W9c and W10a: whenever it lands, it switches the
writer to class `clean` and discards the interim `job` class and layers (B94, B95), and from then on the
sandboxes mount `clean`.

| Package | Scope | Depends on | Status |
|---------|-------|------------|--------|
| W8a | Runner (B87): `builder runner` as PID 1, the frame protocol in a package the agent shares, non-dumpable, every catchable signal taken and discarded, reaping, `stop`, the bounded drain, `release`. Tests: protocol and reaping in process; a container test in CI with the binary mounted: each signal 1 to 64 sent by a uid-1000 sibling, a job that leaves zombies or a descendant holding the pipe, one that ignores SIGTERM, one that tries to trace PID 1 and to reach the socket after the handshake. No stage or metric (the agent times the handoff). | - | open |
| W8b | Leadership (B81): table `leadership`, the advisory lock on a connection of its own, the epoch, standby readiness, the health check of that connection and fail-stop, the epoch in every write the server makes on its own (M1's moves included). Tests: two servers on one database (the second waits, takes over when the first's connection is cut, and the first's late writes change nothing). | - | open |
| W8c | Bounds at intake (B92's first sentence, B71): totals counted when the run is queued, from the parent base and the difference, else by one walk; stored on the run; a tree over a bound or with a submodule `errored` before it is offered. M1's executor drops its walk before the checkout. Stage `intake` carries it. | - | open |
| W8d | Agent socket on the server (B82 to B86, B89's server side): role `agent` and its revocation, table and live resource `agents` with the generation, `/api/v1/agents/socket`, the hub behind `service.Agents`, the guarded assignment with its fence, the ordered send queue, `settled`, occupancy and `released`, the grace and backstop deadlines from the record, the log copy and its completion, the run's copy of the fixture declaration. M1's executor becomes the in-process implementation of `service.Agents`, chosen by `EXECUTION` (`server` until W8f, or `agent`). A JOB-001 exception in `.govengers.yml` (the run's own state machine is not a job; govengers/jobs polls). Tests drive a fake agent over a real socket: duplicate and late `assign`, `assign` after `settled`, reconnect, an older generation's frames, grace with a restart of the leader, stale fence, cancel with a log still arriving, a revoked key. Stages `assign`, `deliver`, `report`; metrics `builder_agents_connected`, `builder_agent_connections_total{outcome}`, `builder_agent_disconnects_total{reason}`, `builder_assignments_total{outcome}`, `builder_runs_lost_total{reason}`, `builder_runs_launch_seconds{sandbox}`. | W7, W8b | open |
| W8e | The agent (B80, B82, B85 to B90 without overlay layers, fixtures or the cache program): `builder agent` with its settings, data directory, lock and instance, `HostShare` of version 1 with the object copy, the Engine API client (replacing the server's `internal/client/docker`), image digests kept by image events, sandbox names never reused, a cold sandbox per run with the runner as PID 1, the workspace checked out by B69 in the agent's directory, M1's cache directories mounted as M1 does, the per-{run, fence} state machine, the evidence of B88 with the cgroup counters, outcome and release files, the log relay, the self-fence, the start order of B86, `/metrics`, `/health`, `/ready`, `builder agent probe`, and the `pool` frame with the digests B74's key reads. Tests: the agent against a test server with a fake runtime; the docker suite end to end, a job killed for memory among them. Stages `fetch`, `claim` (cold: `image`, `network`, `checkout`, `container`, `events`), `handoff`, `command`, `collect`; metrics `builder_agent_runs_executing`, `builder_agent_runtime_calls_total{call,outcome}`, `builder_agent_runtime_call_duration_seconds{call}`, `builder_agent_socket_reconnects_total`, `builder_agent_log_bytes_total`. | W5a, W8a, W8d | open |
| W8f | Switch-over: compose service `agent`; the server loses the runtime socket, its group, `DOCKER_BINARY`, `RUNS_AT_ONCE`, `SANDBOX_*` and M1's executor (`EXECUTION` goes); `docs/deployment.md` with the upgrade (drain the runs first; M1's sandboxes and cache directories); alerts in `deploy/prometheus` (no agent connected, runs lost, fail-stop of a leader). Measured on the deployed host: the launch with a cold sandbox. | W8c, W8e | open |
| W9a | Workspace prepared and applied (B92): pinned copies in the agent's store, preparation at a base, the apply with index removals and kind changes, content-derived times, the workspace's own `.git`, the equality check; the cold path from the agent's store. Tests: apply against a full checkout for random pairs of trees (files, modes, links, times equal; `git status` clean), deletions, a directory that becomes a file and the reverse, a symlink that would lead out, an over-long name, Go's test cache replaying across two workspaces and not after a change of equal size. Stage `apply`; metrics `builder_agent_apply_seconds`, `builder_agent_apply_files`. | W8e | open |
| W9b | Ready pool (B91): `projects.readySandboxes`, `poolTargets`, the sandbox's states, matching by digest, fixtures and limits, claim, following a new base, the cold fallback, the hints of B83, the memory budget and the preparation bound, the agent preference, `sandbox_facts` (B100). Stage `claim` of a ready sandbox; metrics `builder_pool_sandboxes{state}`, `builder_pool_claims_total{source}`, `builder_pool_prepare_seconds{step}`, `builder_pool_ready_age_seconds`, `builder_pool_failures_total{step}`, `builder_pool_budget_bytes{state}`. Done when B99's target holds on the deployed host. | W9a | open |
| W9c | Overlay caches (B94): layers and generations, overlay volumes (`go-build` among them until W10a), `cacheWriter` on keys, promotion on `artifacts`, the empty first generation, the bound. Tests: a copy-up leaves the lower layer unchanged; a promotion adds new paths only; a symlink, a whiteout and a device in an upper; promotions that coalesce; a generation removed only once unmounted. Metrics `builder_layer_generations_total{outcome}`, `builder_layer_bytes`, `builder_layer_promotions_total{outcome}`. | W8e | open |
| W9d | Fixtures (B93): the projects' `fixtures` and the run's copy, containers on the sandbox's network with their limits, `prepare` containers, coordinates carrying the key, the template and the run's database, the key and its check at claim, their counters and events during the run (B88), the failure answers. Tests: a test that reads `BUILDER_POSTGRES_URL` replays with an equal key and runs after a changed seed; a fixture killed for memory during a run is `errored`. Stage `fixtures`, and each fixture's steps in `sandbox_facts`; metrics `builder_fixture_prepare_seconds{fixture,step}`, `builder_fixture_failures_total{fixture,class}`, `builder_fixture_rebuilds_total`. | W9b | open |
| W10a | Cache store and the program in a sandbox (B95, B96 in a sandbox, `cache_session_facts` of B100): classes and namespaces, the ingest after the verdict, `artifacts`, reachability, the bound with reservations, eviction in two phases, `builder cache program`, and only now `GOCACHEPROG` and `BUILDER_CACHE_NAMESPACE` in the sandbox's environment (`go-build` leaves the overlay layers). Tests: a build twice where the second hits by path on a read-only mount; concurrent go commands and zero-length bodies; a body that fails its check; a session over its bound; eviction of an object two actions share and of one a running sandbox was answered; a restart of the leader during an ingest. Metrics `builder_cache_store_bytes`, `builder_cache_store_entries{class}`, `builder_cache_evictions_total`, `builder_cache_ingest_entries_total{outcome}`, `builder_cache_ingest_seconds`, `builder_cache_session_gets_total{result,source}`. | W8e, W9c (`cacheWriter`, `artifacts`) | open |
| W10b | Remote cache (B97, B96 outside a sandbox): role `cache` bound to a project, the in-memory key index, the four routes with namespaces and class checks, zstd, read-through with joined lookups, fail open, session reports. Tests: two programs on two directories sharing hits through one server; a corrupt body; a server that answers late or not at all; a warmed request makes no database query; a revoked key is refused at once. Metrics `builder_cache_http_bytes_total{direction}`, `builder_cache_integrity_failures_total{side}`, and MET-003's per route. | W10a | open |

Done when, measured on the deployed host:

1. Launch: 20 consecutive `builder run check` of this repository, each changing one file, with a ready sandbox and
   B99's workload: from the push received to `started.at` (`builder_runs_launch_seconds{sandbox="ready"}` and the
   runs' stages) the median is under 300 ms and no run is over 500 ms; every stage of B99 is within its budget at
   the median.
2. Cache across two runs: a green run requested with a `cacheWriter` key, then a run of a tree that changes one
   Go file: the second run's cache session answers at least 90 % of its Go build gets from the store, and its
   `command` stage is shorter than the first run's.
3. Fixture seeded ahead: a project whose PostgreSQL fixture migrates and seeds a row in `prepare`; a recipe that
   reads that row from `BUILDER_POSTGRES_URL` is green and its `fixtures` stage is 0.
4. Failures: the agent killed during a run gives `errored` "the agent restarted" at its next hello; the server
   restarted during a run lets the run end with its verdict and its whole log; a second server on the same
   database waits and writes nothing.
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
