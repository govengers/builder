# TODO

Defects and improvements seen on the way that belong to no open work package. Each line says where
it came from.

- CLI: treat git's `! [remote rejected]` for the run's ref as a refusal that cancels the run, instead of leaving it to the server's waiting deadline (review of W3, round 6).
- CLI: read the server's references and push in one remote-helper session; a push costs three HTTP requests today (review of W3, round 6).
- CLI: a 1008 close that arrives inside a fragmented message is retried instead of being final; classify close errors on all three read paths of `internal/follow` (review of W3, round 9).
- CI: the hot path cap is hit when runners queue and the image builds cold (558 s and 610 s against 540 s on two pull requests); give the image build a cache that survives between runs.
- Dispatcher test: `internal/service/execution_test.go:630` starts its worker with `go work()`, which can run after the stop already refuses new workers, so the regression test for the startup hang can pass without exercising it; call `work()` synchronously (review of W2, round 7).
- CI template: the Go build cache misses on the self-hosted runners ("Cache not found for input keys"), so every run compiles cold (about 40 to 60 s) and the time budgets depend on runner load (seen on two repositories on 03.12.2026).
- Settings check (`cmd/server/configuration_test.go`): a changed fixed value in compose (`LISTEN_ADDRESS`) or a composed expression (`${RUNS_AT_ONCE:-4}0`) passes, and a documented default written without backticks parses as empty; validate fixed settings and reject unexpected forms (review of pull request #10).
- Merge of W5a (B74) with W17 (B75): the answer's transaction must hold the source run's `run_files` row (`FOR SHARE`) and require `pruned_at IS NULL`, and `LockPrunableRuns` must skip a run that answered another within the retention (W17).
