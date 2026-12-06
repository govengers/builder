# TODO

Defects and improvements seen on the way that belong to no open work package. Each line says where
it came from.

- CLI: treat git's `! [remote rejected]` for the run's ref as a refusal that cancels the run, instead of leaving it to the server's waiting deadline (review of W3, round 6).
- CLI: read the server's references and push in one remote-helper session; a push costs three HTTP requests today (review of W3, round 6).
- CLI: a 1008 close that arrives inside a fragmented message is retried instead of being final; classify close errors on all three read paths of `internal/follow` (review of W3, round 9).
- CI: the hot path cap is hit when runners queue and the image builds cold (558 s and 610 s against 540 s on two pull requests); give the image build a cache that survives between runs.
- Dispatcher test: `internal/service/execution_test.go:630` starts its worker with `go work()`, which can run after the stop already refuses new workers, so the regression test for the startup hang can pass without exercising it; call `work()` synchronously (review of W2, round 7).
- CI template: a job whose cache key is new (a new recipe job, a changed Dockerfile) starts cold ("Cache not found for input keys: go-recipe-...-Linux-..."), because its restore keys fall back only to caches of the same job; on `main` at `984c3ab` every job restored its cache (PR #13).
- Settings check (`cmd/server/configuration_test.go`): a changed fixed value in compose (`LISTEN_ADDRESS`) or a composed expression (`${RUNS_AT_ONCE:-4}0`) passes, and a documented default written without backticks parses as empty; validate fixed settings and reject unexpected forms (review of pull request #10).
- Leadership (W8b): the drain's refusal of a backend that does not end within 5 s (`pg_terminate_backend` answers false) has no test; it needs a backend that ignores SIGTERM for 5 s, which a test cannot make portably.
- Leadership (W8b): the real 60 s outage (`just test-outage`, build tag `outage`) runs in no CI job: the shared workflow has no scheduled job of this repository's own recipes; until it has, run it by hand before a change of `internal/leadership` or of the pause is merged.
- Alerts (W8b): a server paused or standby for minutes (`builder_leadership_state`) wants an alert in `deploy/prometheus` once that directory exists (pull request #12).
- Locks: "unlock, then close" of an `flock`ed file is written six times besides `datadir.Held.Unlock` (`internal/agent/hostshare/hold.go`, `internal/client/git/hold.go`, `housekeeping.go`, `refs.go`, `collection.go`, `internal/testdatabase/port.go`); one shared helper would keep the order (unlock first, so a forked child's copy of the descriptor holds no lock) in one place (review of pull request #153).
- Alerts: a `promtool test rules` file for `deploy/prometheus/alerts.yml` with a firing and a recovering series per rule, run by `just check` once promtool is in the toolchain; `internal/service/alerts_test.go` proves only that the rules use registered metrics and labels (review of pull request #12, round 2).
- Unit results (W11 slice 2): the leader takes a `finished` without `unitResults` for any assignment, since it cannot yet tell a unit run's; once it can, a unit run's `finished` that names no results must break the protocol (1007), or a unit run is recorded without its results (`internal/service/agentresults.go`, `resultsMatch`; review of pull request #155).

## For the shared workflow (govengers/.github go-service.yml), to its owner

Measured on builder's runs on 03.12.2026 (PR #13); none of it can be changed from this repository.

- A lane with Docker Engine 29.6.1 or later for the Docker suite: GitHub's runners have 28.0.4, which loses 15 to 27 % of kills for memory (B63), so `TestAKillForMemoryIsReported`'s strict branch runs only on the deployed host (PR #23).
- The image job pulls BuildKit (`moby/buildkit:buildx-stable-1`) from Docker Hub in every run: 20 to 87 s; a `driver-opts: image=` from a mirror, as for BusyBox, would remove the Docker Hub limit the runners share.
- The compile cache is injected into and extracted from the builder file by file (8,500 files, 267 MB): 40 to 74 s in and 21 to 100 s out; one archive each way would do.
- On `main` the extraction and the save of the compile cache run inside the image job, on the hot path (44 s on `984c3ab`); a job after the push would take them off it.
- The hot path counts from the run's creation, so a push to `main` that waits behind the previous one (the concurrency group) carries the wait: 224 s of 659 s on `984c3ab`; it also counts every wait for a runner: with eight branches open on 03.12.2026 the required check failed its budget on pull requests whose jobs were all green (the check job alone waited 397 to 472 s for a runner). Measuring from the first job's start, or the jobs' own durations, would keep the budget a statement about the pipeline.
- The module cache mount (`/go/pkg/mod`) is not carried between runs like the compile cache: every image build downloads the server's modules again (about 190 MB).
- The runners pull the base images anonymously from Amazon's mirror of the Docker library (`public.ecr.aws`) and share its pull limit as they shared Docker Hub's: a 429 for `alpine` failed the compose job of PR #20 on 03.12.2026; an authenticated pull or a registry cache on the runners would remove it.

- Agents (W8d, after slice B2): a hello whose session differs from the session its running runs were assigned to finishes them `errored` "the agent restarted", `abandoned` runs "lost the agent", and the running runs of a revoked key are finished at once (slice C, B86); the grace and backstop deadlines (slice C, B85); `finished.logBytes` waits for the log copy before the verdict is written (slice D, B89); `stale` and the manifest's digests from `pool` reports (slice B3, B83); stages `assign`, `deliver`, `report` (slice D, B99).
- Units (W11): a candidate directory whose name holds `...` is a wildcard to go (`./a...b`), so the build lists something else and the unit shows red for a reason that names no cause; the leader should mark such a candidate with its own reason, or hand it to go in a form that is no pattern.
- Units (W11, B123): one units run may hold every slot of its agent until its queue drains, so a later run waits behind all of its units (accepted for version 1 by the lead, 06.12.2026); share the slots fairly across runs, for example at most half of them per run while another run waits.
- Agents: caches of a project deleted by manual SQL or a restore stay on agents (`<data>/cache/<project id>/`), since an agent does not know the record; add the cleanup together with a delete mutation.
- Agents: with `EXECUTION=server` and an agent on the same data directory (B80, version 1), the agent's hourly sweep also sees the server's `cache/`, without the server's record of uses: a server run whose image's caches are 2 days unused can lose them between the server's `MkdirAll` and its mark, and fails. No lock spans the two processes; run the agent only with `EXECUTION=agent`, or give the agent's sweep its own directory, before the two share one in production.
