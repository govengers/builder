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
parallel. After W8f three tracks run in parallel: W9a and W9c (workspace, overlay layers), W10a and W10b (build
cache), and, once W5b's origin mirror gives the pool its base (B91), W9b; W9d (fixtures) comes after W9b and W10a: no merge may let fixtures reach a sandbox before the cache program with its namespaces is the sandbox's Go cache (B95, B96). W5b (M2) also
switches the cache's writer to class `clean` and discards the interim `job` class and layers (B94, B95), whether it
lands before or after W9c and W10a. Every package names the stages (B99) and metrics it adds; the agent's metrics
live on its own registry (B101).

| Package | Scope | Depends on | Status |
|---------|-------|------------|--------|
| W8a | Runner (B87): `builder runner` as PID 1, the frame protocol in a package the agent shares, non-dumpable, every catchable signal taken and discarded, reaping, `stop`, the order command's end, kill of the rest, bounded drain, `exited`, then `release`. Tests: protocol and reaping in process; a container test in CI with the binary mounted: each signal 1 to 64 sent to PID 1 by a uid-1000 sibling (the runner lives and still reaps), a job that leaves zombies or a descendant holding the pipe, one that ignores SIGTERM, one that tries to trace PID 1 and to reach the socket after the handshake. No stage or metric (the agent times the handoff). | - | open |
| W8b | Leadership (B81): table `leadership` with the installation id and the epoch, the advisory lock with its fixed key and keepalive settings on a connection of its own, standby readiness, the pause on a lost database (no dispatch, no write, sockets kept; M1's executor pauses too, so its runs survive a database blip), the fail-stop on a changed epoch only, the sessions' `application_name` by installation and process and the drain of every other process's session at takeover (none at resume), direct connections to PostgreSQL as a stated prerequisite; `docs/deployment.md` states version 1's prerequisite (a database that never loses an acknowledged commit: one instance or synchronous replication) and the procedure of a restore from a backup (agents stopped first). Tests: a server with another installation id refuses the database; a second process on the same data directory waits for the flock; a database restart of 60 s under a running run keeps the run; a leader that finds the epoch raised on its return exits; a statement of a former process held open in the database is ended before the new leader reconciles, and the new leader's own lock and pool sessions survive its drain. | - | open |
| W8c | Bounds at intake (B92's first sentences, B68, B71): totals with `tree_submodules`, counted when the run is queued from its parent base and the difference, else (or when the parent's run is unknown) by one walk; the base ref written only after the count and only for a tree within the bounds; a tree over a bound or with a submodule `errored` before it is offered. M1's executor drops its walk before the checkout. Stage `intake` carries it. | - | open |
| W8d | Agent socket on the server (B82 to B86, B89's server side): role `agent` and its revocation, table and live resource `agents` with session and generation, `/api/v1/agents/socket`, the hub behind `service.Agents`, the guarded assignment with fence, session and the run's manifest, `stale` and its re-assignment, the ordered send queue per agent with its sequence and `seenSeq`, `settled`, redelivery within a session, `abandoned`, `agent.unknown_run` at hello, occupancy and `released`, the admin's `forgetAgent` (refused while connected; the forgotten session reconciled at its hello), the hub rebuilt from the record when a paused leader resumes, a `stale` answer lost with a socket and sent again on the duplicate `assign`, the `probe` before a decision, the grace and backstop deadlines from the record, the log copy and its completion, the run's copy of the fixture declaration. M1's executor becomes the in-process implementation of `service.Agents`, chosen by `EXECUTION` (`server` until W8g, or `agent`). A JOB-001 exception in `.govengers.yml` (the run's own state machine is not a job; govengers/jobs polls). Gate: B99's measurement of the server's stages decides before it is built whether the fallback (claim on the `objects` hint) is part of it. Tests drive a fake agent over a real socket: a `capacity` frame that crosses an `assign`, a `stale` answer, duplicate and late `assign`, `assign` after `settled`, a lost `assign` redelivered in the same session and `errored` after a session change, an older generation's close arming nothing, grace with a restart of the leader, stale fence, cancel with a log still arriving, a revoked key. Stages `assign`, `deliver`, `report`; metrics `builder_agents_connected`, `builder_agent_connections_total{outcome}`, `builder_agent_disconnects_total{reason}`, `builder_assignments_total{outcome}`, `builder_runs_lost_total{reason}`, `builder_runs_launch_seconds{sandbox}`. | W7, W8b | open |
| W8e | The agent process and its socket (B80, B82, B84, B85): `builder agent` with its settings, data directory, lock, instance and session, `HostShare` of version 1 with the object copy, the Engine API client (replacing the server's `internal/client/docker`) with its one event stream, image digests kept by image events, the per-{run, fence} state machine with tombstones and `abandoned`, capacity and `released`, the self-fence, the start order of B86 (hello before any cleanup), `/metrics`, `/health`, `/ready`, `builder agent probe`, the `pool` frame with the digests B74's key reads. Executions are faked here. Tests: the agent against a test server: reconnects, generations, the self-fence's clock, outcomes held across a restart. Metrics `builder_agent_runtime_calls_total{call,outcome}`, `builder_agent_runtime_call_duration_seconds{call}`, `builder_agent_socket_reconnects_total`, `builder_agent_event_stream_restarts_total`. | W5a, W8d | open |
| W8f | Execution and evidence (B86 to B90 without overlay layers, fixtures or the cache program): a cold sandbox per run with the runner as PID 1 and `--no-healthcheck`, names never reused, the workspace checked out by B69 in the agent's directory, M1's cache directories mounted as M1 does, the cgroup counters and the die-event order of B88, outcome and release files, the log relay and `logEnd`. Tests: the docker suite end to end, a job killed for memory (by the counter, with and without the runtime's event), a timeout, an image with a `HEALTHCHECK` that would write `/workspace`. Stages `fetch`, `claim` (cold: `image`, `network`, `checkout`, `container`, `events`), `handoff`, `command`, `collect`; metrics `builder_agent_runs_executing`, `builder_agent_log_bytes_total`, `builder_agent_evidence_total{kind}`. | W8a, W8e | open |
| W8g | Switch-over: compose service `agent` (with the host's `/sys/fs/cgroup` read-only); the server loses the runtime socket, its group, `DOCKER_BINARY`, `RUNS_AT_ONCE`, `SANDBOX_*` and M1's executor (`EXECUTION` goes); `docs/deployment.md` with the upgrade (drain the runs first; M1's sandboxes and cache directories); alerts in `deploy/prometheus` (no agent connected, runs lost, fail-stop of a leader). Measured on the deployed host: the launch with a cold sandbox. | W8c, W8f | open |
| W9a | Workspace prepared and applied (B92): pinned copies in the agent's store, preparation at a base, the apply with index removals and kind changes, content-derived times, the workspace's own `.git` (refilled with P(T)'s objects for `snapshotBase`), the equality check, the pool's failures going cold; the cold fill. Tests: apply against a full checkout for random pairs of trees (files, modes, links, times equal; `git status` clean), deletions, a directory that becomes a file and the reverse, a symlink that would lead out, an over-long name, a parented push on the cold and the snapshot-base path (`HEAD` at P(T), present in `.git`), no blob of a snapshot base left in the workspace or its `.git` after an apply, Go's test cache replaying across two workspaces and not after a change of equal size. Stage `apply`; metrics `builder_agent_apply_seconds`, `builder_agent_apply_files`. | W8f | open |
| W9b | Ready pool (B91): `projects.readySandboxes` and `snapshotBase`, `poolTargets` with the default branch's head, the sandbox's states with `following`, matching by every digest of the manifest, fixtures and limits, claim, the cold fallback (empty workspaces for projects without an origin), the hints of B83, the memory budget and the preparation bound, the agent preference, `sandbox_facts` (B100). Stage `claim` of a ready sandbox; metrics `builder_pool_sandboxes{state}`, `builder_pool_claims_total{source}`, `builder_pool_prepare_seconds{step}`, `builder_pool_ready_age_seconds`, `builder_pool_failures_total{step}`, `builder_pool_budget_bytes{state}`. Done when B99's target holds on the deployed host. | W9a, W5b | open |
| W9c | Overlay caches (B94): layers and generations, overlay volumes (`go-build` among them until W10a), `cacheWriter` on keys, promotion on `settled`, the empty first generation, the bound, the removal of `work/` after a crash (proof 18). Tests: a copy-up leaves the lower layer unchanged; a promotion adds new paths only; a symlink, a whiteout and a device in an upper; promotions that coalesce; a generation removed only once unmounted. Metrics `builder_layer_generations_total{outcome}`, `builder_layer_bytes`, `builder_layer_promotions_total{outcome}`. | W8f | open |
| W9d | Fixtures (B93): the projects' `fixtures` and the run's copy, containers on the sandbox's network with their limits, readiness by event, `prepare` containers, coordinates carrying the key, the template and the run's database, the key and its check at claim, the coordinates in the `job` frame, their counters and events during the run (B88), the failure answers. Tests: change a migration, keep the test binary: the test that reads `BUILDER_POSTGRES_URL` runs again; with an equal key it replays; a fixture killed for memory during a run is `errored`; a fixture that never prints its ready line is `errored` at the deadline; a ready sandbox created at the base's fixture key and claimed by a run of another key gives the command the run's coordinates and test namespace; a moved fixture image tag changes B74's key. Stage `fixtures`, and each fixture's steps in `sandbox_facts`; metrics `builder_fixture_prepare_seconds{fixture,step}`, `builder_fixture_failures_total{fixture,class}`, `builder_fixture_rebuilds_total`. | W9b, W10a | open |
| W10a | Cache store and the program in a sandbox (B95, B96 in a sandbox, `cache_session_facts` of B100): classes and namespaces, the ingest before `settled`, reachability, floors per project, the bound with reservations, eviction in two phases, `builder cache program` with Go's test entries kept per fixture key, and only now `GOCACHEPROG`, `BUILDER_CACHE_NAMESPACE` and `BUILDER_CACHE_TEST_NAMESPACE` in the sandbox's environment (`go-build` leaves the overlay layers). Tests: real `go test` twice through the program for every Go version a sandbox image carries (same binary, changed fixture key: runs; same key: replays; the fixture's credentials read only through `os.Environ` or only in a child process: runs after a key change; Go's `-cover` sequence with an over-long `ok` line (K2/A passes, K1/B passes, K2/B runs); a failing test followed by a pass replays nothing of the failure; `-count=1`, `-run` subsets and `-cover` never replay across each other; compile actions hit across the keys; a compiled object whose bytes contain line breaks stays shared); a build twice where the second hits by path on a read-only mount; concurrent go commands and zero-length bodies; a body that fails its check; a session over its bound; eviction of an object two actions share and of one a running sandbox was answered; one project's writes never evict another below its floor; a restart of the leader between the verdict and the ingest. Metrics `builder_cache_store_bytes{project}`, `builder_cache_store_entries{class}`, `builder_cache_evictions_total`, `builder_cache_ingest_entries_total{outcome}`, `builder_cache_ingest_seconds`. | W8f, W9c (`cacheWriter`, promotion) | open |
| W10b | Remote cache (B97, B96 outside a sandbox): role `cache` bound to a project, the in-memory key index, the four routes with namespaces, class checks and quotas, zstd with its window bound, read-through with joined lookups, fail open, session reports. Tests: two programs on two directories sharing hits through one server; a corrupt body; a frame with a 512 MiB window refused; a server that answers late or not at all; a warmed request makes no database query; a revoked key is refused at once. Metrics `builder_cache_http_bytes_total{direction}`, `builder_cache_integrity_failures_total{side}`, and MET-003's per route. | W10a | open |

Done when, measured on the deployed host:

1. Launch: 20 consecutive `builder run check` of this repository, each changing one file, with a ready sandbox at
   the default branch's head and B99's workload: from the push received to `started.at`
   (`builder_runs_launch_seconds{sandbox="ready"}` and the runs' stages) the median is under 300 ms and no run is
   over 500 ms; every stage of B99 is within its budget at the median.
2. Cache across two runs, both of the `clean` writer that W5b brings (runs of trees equal to commits of a protected
   branch, B94, B95; W9b needs W5b, so M3 ends with it): a green run, then a run of the branch's next commit that
   changes one Go file; the second run's `used` list (the trusted writer's, B95) covers at least 90 % of its Go
   build gets and its `command` stage is shorter than the first run's. In-sandbox
   hits are file reads the server cannot see; nothing else counts them.
3. Fixture seeded ahead: a project whose PostgreSQL fixture migrates and seeds a row in `prepare`; a recipe that
   reads that row from `BUILDER_POSTGRES_URL` is green and its `fixtures` stage is 0.
4. Failures: the agent killed during a run gives `errored` "the agent restarted" at its next hello; the server
   restarted during a run and ready again within 20 s lets the run end with its verdict and its whole log (B85's
   bound; a longer absence ends it `errored` "lost the agent"); PostgreSQL restarted for 60 s during a run lets the
   run end with its verdict (the leader pauses, B81); a server with another installation id refuses the database.
5. Trust, checked from inside a sandbox during a run: `/run/builder/agent.sock` is gone; signals 1 to 64 to PID 1
   leave the runner alive; no runtime socket; `/cache/store` is read-only and holds no `run-*` class; the
   workspace's `.git` holds the objects of P(T) and the public base only.
6. The server's container has no runtime socket; a remote `builder cache program` with a `cache` key gets hits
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
