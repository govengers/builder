# builder: design

builder is a specialised build and test server. It does not replace a CI system; it sits beside
one and answers one question as fast as possible: is this tree green? A CI pipeline, a person's
checkout and a coding agent all ask it the same way. It supports Go, TypeScript on Bun and
Playwright, with PostgreSQL, Redis and S3 as fixtures, and nothing else. The speed comes from that
narrowness.

Every decision below has a number (B1, B2, ...). Code and reviews cite them. A decision changes
by editing its row and saying so in the pull request, never by contradicting it in code.

## Parts

| Part | What it is |
|------|------------|
| `builder-server` (`cmd/server`) | The orchestrator. API and live engine, git remote, scheduler, build cache server, embedded UI. PostgreSQL is its record. |
| `builder` (`cmd/builder`) | One static binary with the verbs of the CLI (`run`, `watch`, `log`, ...), of the agent (`agent`), of the runner inside a sandbox (`runner`) and the Go cache program (`cache program`). Mounted read-only into every sandbox, so no image is rebuilt for it. |
| agent | Runs on a build or test host. Dials the server, keeps sandboxes ready, runs units, holds the host's local cache. In version 1 it runs on the server's host; from the start it sits behind an interface, so version 2 only adds hosts. |
| sandbox | One container per job from the project's image. Used once, then destroyed. |

## Decisions

### Speed (these rank above convenience everywhere)

| # | Decision |
|---|----------|
| B1 | Nothing waits on a timer. Every hop is pushed: WebSockets between CLI, server, agent and runner; PostgreSQL LISTEN/NOTIFY inside the server. A timer is a deadline (lease, timeout, schedule), never a poll. |
| B2 | Nothing happens per job that can happen ahead. A ready sandbox has the runner connected, the fixtures up with a migrated and seeded template, the caches mounted and the default branch checked out. A job applies its diff. |
| B3 | Nothing runs twice. A run whose tree, recipe and image were green before is answered from the record. A unit whose content key has a result is replayed. One build per run; its outputs are shipped to the runners. |
| B4 | Bytes stay local. The cache is content-addressed on the host's disk; on the server's host a hit is a file path. Agents hold the index of clean entries, so a lookup needs no round trip. |
| B5 | PostgreSQL is the record, not the hot path. A cache lookup or a single test event never costs a row; results are reported in batches. |
| B6 | No fail-fast. The first failure reaches the caller at once; every other unit still finishes and reports. Order of units: failed last time, touched by the change, longest. |
| B7 | Stages overlap: sandboxes are reserved while the push runs; a unit starts when its binary exists. |
| B8 | Every stage of a run is timed and has a budget. Measuring uses counters read at span boundaries, not sampling, and costs under 1 % of a run. |

### Intake

| # | Decision |
|---|----------|
| B10 | The server hosts a git remote over smart HTTP, one bare repository per project at `/git/<project>.git`. It accepts a push only to `refs/runs/<run id>`, only once, only with that run's token. Nothing else can be written through it. |
| B11 | `builder run` snapshots the working tree into a commit with an index file of its own (`GIT_INDEX_FILE`): untracked files in, ignored files out, the caller's index and tree untouched. It pushes that commit and follows the run on one WebSocket. A caller whose commit is already on the project's origin passes `--ref <commit>` and pushes nothing. |
| B12 | Trust is computed by the server from the pushed objects, never taken from the caller. A run is `clean` only when its tree equals a commit on a protected branch the server fetched itself. |
| B13 | A recipe (name, command, timeout, kind `check` or `full`) is stored on the server per project. The pushed tree cannot choose the command that judges it. |
| B14 | The verdict of a run is `green`, `red` or `errored`. `red` is a statement about the tree. `errored` is the infrastructure's (the image, the sandbox, memory, a lost host) and is never a red. Exit codes of the CLI: 0 green, 1 red, 2 errored. |

### Execution

| # | Decision |
|---|----------|
| B20 | A sandbox runs one job and is destroyed. It has a network of its own, no credential of a code host, and nothing job-specific in its environment or volumes: the job arrives over the runner's socket. |
| B21 | The checkout sits at the same absolute path in every sandbox (`/workspace`), and so do the caches (`/cache/<name>`). A cache filled under another path does not hit. |
| B22 | Caches are mounted by overlay: the clean caches as the read-only lower layer, a throwaway upper layer per sandbox. |
| B23 | A run is cut into units. Go: the prebuilt test binary of a package (`go test -c -trimpath -buildvcs=false`, one invocation per package because two packages may share a last name). Bun: a test file. Playwright: a spec file. Units are grouped into chunks of about 5 to 10 s of estimated work and handed out from a per-run queue; a free runner is pushed the next chunk. |
| B24 | A unit's result is stored under a content key: for Go the hash of the test binary, its flags, the content hashes of the files and the values of the environment variables in its input log (`-test.testlogfile`), the fixture and the image version. The input list is a sorted set, so its order never changes the key. |
| B25 | A failed test is retried by the server, by default three times (four attempts), alone, in a fresh sandbox, at the top of the queue. The first failure is reported at once, marked as retried. Green on a retry is green with a flaky notice. Red after the last retry is stored; the same key then answers red with that notice until a caller passes `--retry-failed`. |
| B26 | A newer run attaches to a unit of the same key that is still running. Units of a run that is already red rank below units of undecided runs. When a caller sends a newer run, the older run's units whose key the newer one does not contain are cancelled. |

### Cache

| # | Decision |
|---|----------|
| B30 | The server is the build cache server. `builder cache program` is the client (Go's `GOCACHEPROG` protocol): a local directory, read-through to the server, zstd, the body checked against its sha256, failing open. |
| B31 | Entries have a class by their writer: `clean` (a job on a protected branch the server fetched), `job` (a run on a snapshot), `run` (another client's sandbox). A build that decides a verdict reads `clean` only. |
| B32 | Every host keeps a local cache directory and fills it ahead: new clean entries are announced on the agent's socket. |

### Record and measurement

| # | Decision |
|---|----------|
| B40 | The API is declared once in a livewire registry: REST, WebSocket, the generated Go client, the CLI's commands and the OpenAPI document come from it. State travels through livewire; bytes (logs, git packs, cache bodies) travel on plain streams beside it. |
| B41 | Three stores: fact records per run, stage, unit attempt, executed test, sandbox and cache session in day-partitioned tables, written in batches after the verdict; Prometheus for live operation with closed label sets; one OpenTelemetry trace per run. |
| B42 | A flake is the same content key with different outcomes. Every flip is recorded with its context (alone or in its suite, host, pressure, neighbours, shuffle seed, duration against history) and classified. The first-red report carries the test's history. |
| B43 | The UI's pages (Live, Run, Tests, Flakiness, Cache, Fleet, Insights) read through live subscriptions and rollups the server keeps. No page polls. `docs/mockups/live.html` is the visual reference of Live. |

### Versions

| # | Decision |
|---|----------|
| B50 | Version 1: one bare-metal Linux host that runs server, one agent and the sandboxes (Docker-compatible containers). Version 2: one orchestrator, agents on several hosts and clusters, registering architecture and capacity. |
| B51 | Milestones are vertical slices. Each one runs end to end on a real host before the next starts; `docs/plan.md` is the ledger. A slice may implement a decision in a simpler form and says which. |

## The first slice and what it simplifies

M1 proves the path caller, snapshot, push, sandbox, log, verdict. It simplifies:

- B2, B20: a sandbox is created for the run; no pool yet. The job is passed on the container's command line.
- B12, B31: every holder of an API key is trusted; one cache per project, mounted read-write.
- B22: plain bind mounts.
- B23 to B26: a run is one unit, the recipe's command.
- B30: Go's own cache directory on the mounted volume.
- B41 to B43: the run's row with its times, RED metrics, a list of runs.

Each simplification is replaced by the slice that `docs/plan.md` names for it.

## API of M1

Authentication: `Authorization: Bearer <API key>` on every route. The git remote takes the run's
push token as the password of HTTP basic authentication.

| Kind | Name | Meaning |
|------|------|---------|
| resource, list, object | `projects` | name (the path segment of its git remote), image, origin URL (optional), recipes |
| mutation | `createProject`, `updateProject` | an admin's |
| resource, live list, live object | `runs` | project, recipe, state (`waiting` for its push, `queued`, `running`, `finished`, `cancelled`), verdict, commit, tree, exit code, the times of every state change |
| mutation | `requestRun` | project, recipe, optional `ref` commit; answers the run, its ref name and its push token (once) |
| mutation | `cancelRun` | |
| stream | `GET /api/v1/runs/{id}/log` (WebSocket) | the log from its start, then live, then a closing frame with the verdict |
| git | `/git/<project>.git` | smart HTTP, receive-pack limited as B10 says |

## Layout of a host's data

`/var/lib/builder` on the host, mounted at the same path in the server's container:

```
git/<project>.git            bare repository
runs/<run id>/workspace      the checkout, mounted at /workspace
runs/<run id>/log            the log
cache/<project>/<name>       mounted at /cache/<name>
```
