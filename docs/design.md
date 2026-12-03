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

Interim exception to B1: housekeeping schedules run through govengers/jobs, whose idle queue polls; it ends when that library wakes on enqueue (docs/dependencies.md). Nothing on a run's path may use it.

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
| B50 | Version 1: one bare-metal Linux host on linux/amd64 that runs server, one agent and the sandboxes (Docker-compatible containers); the server image is published for that platform only. Version 2: one orchestrator, agents on several hosts and clusters, registering architecture and capacity. |
| B51 | Milestones are vertical slices. Each one runs end to end on a real host before the next starts; `docs/plan.md` is the ledger. A slice may implement a decision in a simpler form and says which. |

## The first slice and what it simplifies

M1 proves the path caller, snapshot, push, sandbox, log, verdict. It simplifies:

- B2, B20: a sandbox is created for the run; no pool yet. The job is passed on the container's command line. The `builder` binary is not mounted into a sandbox yet.
- B12, B31: every holder of an API key is trusted; one cache per project, mounted read-write.
- B22: plain bind mounts.
- B23 to B26: a run is one unit, the recipe's command.
- B30: Go's own cache directory on the mounted volume.
- B41 to B43: the run's row with its times, RED metrics, a list of runs.

Each simplification is replaced by the slice that `docs/plan.md` names for it.

## Contracts of M1

These bind W1 to W4. They come from a review of the design before any code existed.

| # | Contract |
|---|----------|
| B60 | A project's name is a slug (`^[a-z0-9][a-z0-9-]{0,62}$`), unique and immutable. Storage never uses it: paths carry the project's id. The name appears only in the git URL and in the API, and is resolved to the id once per request. |
| B61 | A run copies its recipe (command, timeout, kind) and the project's image when it is requested. A later change of the project does not change what judges a tree that was already submitted. The executor records the image's digest when it starts the sandbox. |
| B62 | States: `waiting` (for its push), `queued`, `running`, `finished`, `cancelled`. Every transition is one guarded statement (`UPDATE ... WHERE state = <expected>`), so a terminal state never changes and a cancel that races a start wins or loses cleanly. A launch that finds its run cancelled removes whatever it created. `cancelled` has no verdict. |
| B63 | Verdict: exit status 0 is `green`; any other exit status and a recipe that ran into its timeout are `red` (summary "timed out after N s"); a missing image, a container that did not start, a kill for memory, a lost container and a server restart under the run are `errored`. The server asks the runtime for the container's state after the command and reads the container's oom and die events from a stream it opens before the container starts; an exit status alone does not decide, and nothing the sandbox prints does. An oom event is `errored` whatever the exit status; a stream that ends before the die event is `errored` ("lost the runtime's events"). CLI exit codes: 0 green, 1 red, 2 errored, 3 cancelled, 4 the CLI could not do its work (usage, transport, authentication, a failed snapshot or push, output it cannot write, an interrupt that leaves the run going). |
| B64 | API routes take `Authorization: Bearer <API key>`. The git routes are outside that middleware and take HTTP basic authentication: user name the run's id, password the run's push token. Only two git routes exist: `GET /git/<project>.git/info/refs?service=git-receive-pack` and `POST /git/<project>.git/git-receive-pack`. Upload-pack and every other path answer 404. |
| B65 | A push is taken by git's own receive-pack on the project's bare repository (quarantine and connectivity check included). A hook the server owns, outside the repository, rejects the whole push unless it holds exactly one command that creates `refs/runs/<the authenticated run's id>` (old id zero, new id non-zero) for a run in `waiting`. Deletes and updates of any ref are refused. `receive.maxInputSize` bounds a pack (500 MiB by default). |
| B66 | The push token is valid while the run is `waiting`; discovery and a retried push may use it several times. A run still `waiting` ten minutes after its request is cancelled with the summary "no push received". After a successful receive-pack the server reads commit and tree from the repository itself and moves the run to `queued`; that transition is idempotent. At startup the server reconciles before it dispatches: every container and network labelled with a run and with this installation's id (a UUID the server writes once into `<data>/installation-id`), and every workspace, is removed by its id (none runs yet); a queued run whose leftover is still being removed waits for it; a `running` run, and a `queued` one whose setup failed, is finished with the verdict its execution wrote beside the log (`runs/<run id>/outcome.json`, written before the record and kept until the record has it), else `errored` ("the server restarted"), and the file stays until the record holds the end, its write retried; a `waiting` run whose ref exists is queued, a `queued` run is dispatched. A push that begins (is authenticated) after the run's deadline is refused. A push that began before it may complete within the push duration (30 minutes, room for a pack of 500 MiB); at its final admission, inside the run's lock, a push that began after the deadline or ran over its duration is refused, its ref deleted and the run cancelled "no push received" by a transition from `waiting` only; admission is checked again under the run's lock. A push registers against its run's deadline at its authentication, before any byte of its body is read; a deadline that meets a registered push is decided when that push ends, an event, not a timer. A push that landed before the deadline but was not taken (its client went) is taken at the latest by the deadline, instead of the cancel; that recovery is bounded and ends with the server. A leftover the runtime does not remove keeps one slot taken and is retried on a timer; dispatch uses the free slots only, and readiness reports the held slots. The sandbox is removed before the verdict is written; a verdict write is bounded per attempt and retried with backoff while the server lives; the run keeps its slot meanwhile. |
| B67 | A snapshot of tree T is P(T): the commit without a parent with a fixed author, committer and time, so equal trees give equal commits and none of the caller's history is uploaded. P(T) is exactly the commit object `tree <T>`, `author builder <snapshot@builder.invalid> 946684800 +0000`, `committer builder <snapshot@builder.invalid> 946684800 +0000`, an empty line and the message `builder snapshot` with one line break; no encoding header, no signature (what `git commit-tree -m "builder snapshot" <T>` writes with those identities and dates). The CLI builds T with an index of its own, seeded from `HEAD`, staged from the repository's root with `git add --sparse -A`: untracked files in, ignored files out, deletions recorded; `HEAD`, the caller's index and the working tree stay untouched; P(T) is written into the caller's object store. The commit pushed has tree T: P(T) itself, or, when the server advertises a base (B68) that the caller holds as a P (its bytes are a P's) and that is not P(T), the commit with tree T, the same identity, time and message, and that base as its only parent. A tree with submodules is refused with a clear message. Files kept by an LFS filter arrive as their pointers (stated limit). |
| B68 | The server keeps a bounded set of base refs `refs/bases/<run id>` (at most 50, the newest accepted runs), each pointing at P(T) of the run's tree T, which the server writes itself by B67's recipe, never at a pushed commit; it hides `refs/runs/*` from the advertisement. git leaves objects out of a pack only along commit ancestry, so the CLI reads the advertisement with git's own transport and parents its commit on the newest base it holds: a push of a tree that differs in one file sends a pack in proportion to the change. Every chain is at most two commits deep, so both sides can prune old snapshots. receive-pack refuses to update a hidden ref, so `refs/runs/*` is kept out by moving an accepted push at once to the hidden `refs/accepted/<run id>`; `refs/runs/*` holds only pushes not accepted yet. A test proves it. The server's hook refuses a parent that is not an advertised base with the message `the parent of a snapshot must be one of the advertised base refs`; a base can be pruned between the CLI's read of the advertisement and its push, so on that refusal the CLI reads the advertisement again and pushes once more. A base that leaves the newest 50 is retired to the hidden `refs/retired/<unix seconds>/<run id>`, not deleted: a push that passed the hook leaning on it may still be moving its objects in; housekeeping deletes it after 2 hours (B75). The accept of a queued run is tried again until it succeeds, and the next start finishes one a stopped server left. |
| B69 | The workspace of a run is a repository of its own, fetched shallow from the bare repository by the server with an empty git configuration (no global or system configuration, no hooks), checked out without submodules and without any attribute-driven transformation (no `ident`, no filter, no end-of-line conversion: attributes come neither from the tree nor from any configuration or system file), so the workspace holds exactly the tree's blobs; a tree with a submodule entry is `errored`. It has no link to the bare repository. A run with `ref` uses a commit the repository already has; an unknown commit is `errored` ("the commit is not in the project's repository"). |
| B70 | The sandbox of M1: `--cap-drop ALL`, `no-new-privileges`, a process limit, CPU and memory limits from the server's configuration, user 1000:1000, a network of its own per run, no Docker socket, no host namespaces. Mounts: the workspace at `/workspace` (read-write) and one directory per cache at `/cache/<name>` (`go-build`, `go-mod`, `bun`, `golangci-lint`; one list in the code) (read-write, created by the server for uid 1000). The image's entry point is overridden: the recipe's command is the argument list, run in `/workspace`, as PID 1: no init in M1, so the runtime's own error and the container's state say that a command did not start or was killed, never the sandbox's output. The runner of a later milestone is PID 1 and reaps; zombies inside a short-lived container are a stated limit of M1. Environment, fixed by the server: `HOME=/home/builder`, `GOCACHE=/cache/go-build`, `GOMODCACHE=/cache/go-mod`, `BUN_INSTALL_CACHE_DIR=/cache/bun`, `GOLANGCI_LINT_CACHE=/cache/golangci-lint`, `CI=true`, `BUILDER_RUN_ID`. The container carries the label `builder.run=<run id>`. Stated limit of M1: egress is open, so a deployment must not publish its database or other private services where a sandbox can reach them. |
| B71 | Limits: runs executing at once (4 by default; the rest wait `queued`, oldest first), the recipe's timeout (enforced by the server), the log (16 MiB): the log is live for its first fifteen mebibytes; after that a line that says how much was cut and the last mebibyte are written when the run ends. A live log is the product (a failure must reach the caller at once), and a failing test prints its reason at the end, so a tail stays. The file stays append-only with exact offsets. A checkout: at most 2 GiB of files and 200 000 files (the sizes of the tree, summed before anything is written; a larger tree is `errored`), since a small pack of compressible blobs or deltas unpacks huge. The bound counts the files' contents only: the workspace's disk use adds the fetched pack and the file system's overhead per file, so plan about twice the bound per run executing. The bounds of M1 are the pack's size, the tree's size and its file count; there is no file-system quota, so the data directory belongs on a volume of its own. |
| B72 | The log is an append-only file with byte offsets. `GET /api/v1/runs/{id}/log?offset=N` is a WebSocket: binary frames carry log bytes from `offset`, then every byte as it is written to the file; when the run has ended and every byte was sent, one text frame `{"type":"end","state","verdict","exitCode","offset"}` follows and the server closes. A client never reads a verdict from a closed connection. A reader that falls behind its bounded buffer is dropped and resumes by offset. The server sends a ping every 30 s. An offset beyond the end of an ended log is closed with 1008 and the reason `offset beyond the log`, which a client does not ask again. |
| B73 | The sandbox image of a Go or Bun project provides user `builder` (uid 1000, home `/home/builder`), git, the Go toolchain, just and Bun. `docker/sandbox.Dockerfile` is the one this repository's `just check-sandbox` passes in, PostgreSQL for the tests included, without Docker inside. A sandbox runs `check-sandbox`, not `check`: `check` includes `openapi-check`, which compares the OpenAPI document with the base branch, and a run's workspace has no history to compare with (B67: a snapshot is a commit without a parent; B69: the workspace is a shallow repository of it). `openapi-check` stays a CI job. |
| B75 | Housekeeping keeps the data directory bounded; it never deletes a row of the record. **Retention:** a run that ended (finished or cancelled) more than `RUN_RETENTION_DAYS` (30) ago by the database's clock loses its files, the whole `runs/<run id>/` with its log and outcome file, and its refs `refs/accepted/<run id>`, `refs/runs/<run id>` and `refs/pins/<run id>`. Never removed: a base ref (B68); anything of a run that is `waiting`, `queued` or `running` (its outcome file, not yet in the record, B66, included); the files and refs of a run whose commit an open run of its project checks out, until that run ended. **Pins:** a run with `ref` (B69) holds its commit with the hidden `refs/pins/<run id>`, written at the request under the run's id before its row exists, after a collection of that repository running in this process was stopped and its processes gone; the commit is checked after the pin is written, and a commit that is gone gives B69's `errored`. A ref of a run id the record does not know goes once the id (a UUIDv7) is an hour old. **Record:** the end of every run is written into `run_files` by the database itself (a trigger on the transition to `finished` or `cancelled`), and the mark `run_files.pruned_at`, shown on the run as `filesPrunedAt`, lives there too: `run_files` is not live, so a pass that marks thousands of runs costs the dispatcher nothing, and a subscriber sees the mark with the run's next change or read. **Order:** the mark comes first, in a transaction that locks the oldest prunable rows of `run_files` (`FOR UPDATE SKIP LOCKED`) and marks them by a second statement whose snapshot follows the locks; the files and refs go after the commit. After the mark the pass ends every open follower of that log with 1008 and the reason `the log was pruned: the run ended longer ago than the retention`, and the log stream refuses new ones the same way: it reads the run after it registered the follower, a stream that finds the log marked mid-way sends not a byte more; a client does not ask again, and `builder log` prints the reason and exits 4. A crash after the mark leaves files that the next pass removes; no run ever lacks its files without its record saying so. An answer from the record (B74) names its source only in a transaction that holds the source's `run_files` row (`FOR SHARE`) and sees it unmarked, and the marking skips a source that answered within the retention (the merge with B74 adds both), so no answer points at a log that is going away. **Orphans:** a directory under `runs/` named by a run id without a run goes, unless a container of this installation may still mount it; the workspace of an ended run goes unless the run executes on this server or a container of this installation (B66's labels) exists for it; while the runtime cannot be asked, nothing a container could mount goes. The caches of a project id without a project go. **Paths:** every removal works on directory handles (`os.Root`) opened from the data directory: an entry is inspected, opened only when the opened directory is the inspected one, emptied through its own handle and removed by name from its parent's; a link is removed itself, never followed, and a link in place of `runs/` or `cache/` stops that sweep. Only names that parse as the ids the server writes are touched; nothing in a workspace is run. Removals and measurements stop when the pass's time ends. **git:** per project, the refs of marked runs go and the retired bases older than 2 hours (`RetiredBaseLife`: longer than any push lives, B66's 30 minutes, with a margin); then `git gc --prune=<now minus GIT_PRUNE_GRACE_HOURS (24)>` without ref packing runs with the hardened environment of B69, in a process group of its own that is killed whole and gone before the collection ends, at most 10 minutes, under an `flock` of `builder-gc.lock` in the repository that a second process does not wait for but skips. Refs are packed in a step of their own that never waits for `packed-refs.lock` (intake may hold it; a pack that did not happen is tried at the next pass), and housekeeping's ref deletions never wait for it either. The grace keeps whatever a push in flight (its quarantine, at most 30 minutes old) and a workspace's fetch still need; the retired bases keep what a push that passed the hook leaning on a base still needs. receive-pack keeps every push as a pack (`receive.unpackLimit=1`): a prune removes empty `objects/<xx>` directories, and quarantined loose objects moving into one at that moment fail the push; the accept's one loose write, P(T), is tried again when that happens. Repositories collected longest ago go first. **Schedule:** a pass is a job of govengers/jobs on a queue of its own (the interim exception to B1), daily at `HOUSEKEEPING_AT` (03:30 UTC) and requested once at every start; it waits for the startup reconciliation (B66), and stops waiting when the dispatcher ends without it; it runs beside dispatching, never holding a lock the dispatcher or a push waits for. An admin requests one with the mutation `runHousekeeping`; a worker starts it within a minute (the queue's poll), and it acts as that admin in the audit. A pass marks at most 10 000 runs in batches of 100 and runs at most 30 minutes, its measuring included; the next pass continues with the oldest left. A pass in which a part failed does the rest and then fails, so the job tries again. **Measured:** what it removed per kind (`log`, `workspace`, `ref`, `orphan`, `cache`) in count and bytes, its duration by result (`completed`, `limited`, `partial`, `failed`, `stopped`), the time of the last success, the size of `git`, `runs` and `cache`, and the age of the oldest retained run, as metrics and on the pass's wide event. Housekeeping works on the data directory of the server that runs the pass: one server per database in version 1 (B50). |

## API of M1

Authentication: `Authorization: Bearer <API key>` on every route. The git remote takes the run's
push token as the password of HTTP basic authentication.

| Kind | Name | Meaning |
|------|------|---------|
| resource, list, object | `projects` | name (the path segment of its git remote), image, origin URL (optional), recipes |
| mutation | `createProject`, `updateProject` | an admin's |
| resource, live list, live object | `runs` | project, recipe, state (`waiting` for its push, `queued`, `running`, `finished`, `cancelled`), verdict, commit, tree, exit code, the times of every state change |
| mutation | `requestRun` | project, recipe, optional `ref` commit (B69); answers the run, its ref name and its push token (once) |
| mutation | `cancelRun` | |
| stream | `GET /api/v1/runs/{id}/log` (WebSocket) | the log from its start, then live, then a closing frame with the verdict |
| git | `/git/<project>.git` | smart HTTP, receive-pack limited as B10 says |

## Layout of a host's data

`/var/lib/builder` on the host, mounted at the same path in the server's container:

```
git/<project id>.git         bare repository
hooks/                       the hooks the server owns (B65)
runs/<run id>/workspace      the checkout, mounted at /workspace
runs/<run id>/log            the log, until housekeeping takes it (B75)
cache/<project id>/<name>    mounted at /cache/<name>
```
