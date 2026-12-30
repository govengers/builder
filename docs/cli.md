# builder CLI

`builder` asks a builder server whether a tree is green. This page is the whole reference: a
person or a coding agent can use the CLI from it alone.

```sh
export BUILDER_URL=https://builder.example.com
export BUILDER_API_KEY=...            # never in a repository file
builder run check                      # snapshot, push, follow; exit code = verdict
builder run check --json               # the same as JSON events, one per line
```

The CLI runs the `git` on `PATH`, which must be git 2.35 or newer (for `git add --sparse`). The
server's repositories use SHA-1 in this version: a SHA-256 repository is refused before anything
is pushed ("this server's repositories use sha1; a sha256 repository cannot push to it yet",
exit 4); the CLI's own SHA-256 support waits for the server's.

## Exit codes

Every verb exits with one of these (design B63, B132):

| Code | Meaning |
|------|---------|
| 0 | green: the recipe exited 0 (for `run` and `log`); success (for the other verbs) |
| 1 | red: the recipe failed; a statement about the tree |
| 2 | errored: the infrastructure failed (image, sandbox, memory, a lost host, a server restart); never a statement about the tree, run it again |
| 3 | cancelled: the run was cancelled, by `builder cancel`, `--cancel-on-interrupt`, an interrupt before the push ended, or the server ("no push received") |
| 4 | the CLI could not do its work: usage (also no verb), configuration, network, authentication, a failed snapshot or push, output it could not write (a full disk, a closed pipe), or an interrupt that left the run going |
| 5 | try again later: from W17b, the project's repository is under maintenance (its object collection, design B117) until a time the CLI prints, later than its push could wait; the run ends `errored` with that time |
| 6 | timed out: the recipe ran into its timeout (design B132). The verdict is `red`, a statement about the tree; the CLI prints "timed out" for it. A CLI or server older than B132 exits 1 |

The verdict is read only from the server's end frame, never guessed from a closed connection.

**A server that goes away while a run is followed** (`run` once the run exists, `log`, also of a
part, and the reads `log --part` and `log --source` need first), as while it is replaced, is not
the run's end: the CLI tries again after growing waits of at most about 5 seconds, longer if the
server asks for it (`Retry-After` on the log stream), and resumes the log where it stopped. It says
one line on standard error when the server gives no answer (no connection, a proxy's 502, 503 or
504, or an answer that stopped on its way) and one when it is back, also with `--json`. Ctrl-C
works during a wait and a handshake. A refusal (401, 403, 404) ends at once, and so does a name
that does not resolve or a certificate the CLI does not trust before the stream ever opened. A
certificate that does not verify is such a setting only until the command has once reached the
server with one that did: after that it is waited out like a server that is away, as of a proxy
that answers before it has loaded the server's certificate. Nothing is sent on such a connection,
and what is verified stays the same. It is waited out for a minute at most, counted from the first
such failure with no other in between: a proxy loads its certificate within seconds, and a setting
that stays wrong, as a git that does not trust what the CLI trusts, should not take the whole
patience. This holds for the follow, the reads, the request of a run and the push. The push is git's
own connection, with git's trust store: a certificate authority that only the CLI knows of (git
does not read `SSL_CERT_FILE`) is named to git with `GIT_SSL_CAINFO`. The follow ends after 5 minutes without progress, whatever the server answered in them,
and after 6 answered attempts without progress (the attempts without an answer are not counted).
After a failure, a stream on which the server gives no sign of life is given up with those 5
minutes too. Progress is a byte of the log, its end, or a stream that stayed open for 5 seconds;
one given up as silent counts only if the server was heard on it for longer than 15 seconds. The
CLI then exits 4 and prints the run's id with the command that follows it again; the run itself is
not touched.

**Before the run exists,** the request of `builder run` rides out a server that is away in the same
way: it is sent again after growing waits of at most about 5 seconds, for 5 minutes, and however
often it is sent, exactly one run is made (design B131): every attempt carries the same request id.
A request, or a read of `builder log`, that was sent and has no answer within 5 seconds is sent
once more beside the first, and the first answer counts; and while no connection to the server is
there, another attempt to connect starts every 2 seconds. A `git push` that has no connection
after 5 seconds is started again, and waits twice as long each time (design B181).
It says one line on standard error at the first failure, with what failed, and one when an answer
came, also with `--json`. It is tried again when the server gives no answer (no connection, an
attempt without an answer for 30 seconds, a proxy's 502, 503 or 504), and up to 6 times when an
answer came that is neither the run nor a refusal. Any other refusal ends at once (a refused key),
and so does a wrong server URL (a name that does not resolve, a certificate the CLI does not trust
before the command has verified one, a TLS handshake it refuses, a redirect, of which only the
target's scheme and host are said, a port that speaks another protocol than HTTP, a port beyond
65535, a proxy that refuses the tunnel with 401, 403 or 407). A wait the server asks for
(`Retry-After`) is kept, as far as the 5 minutes reach. Ctrl-C lets an attempt on its way finish,
one without a connection for a second at most, and ends the wait before the next one. Where the
server may have made the run already (its answer was lost), the CLI says so and goes on for up to
30 seconds to learn it; the same when the snapshot failed. The learned run is cancelled when it is
one that is pushed to, or with `--cancel-on-interrupt`, also with `--no-follow`; a `--ref` run
without that flag is named and goes on. A second Ctrl-C ends the CLI at once. A `--ref` run with
`--no-follow` that was interrupted is named and ends with exit 4, not 0 (B63). Whenever the request
ends while the server may have made the run (after the 5 minutes without an answer, or after an
interrupt), the CLI exits 4, says why and says that a run may have been made: one that waits for
its push ends by its push deadline, one of `--ref` runs.

## Configuration

Each setting comes from the first of these that has it:

1. a flag: `--url`, `--api-key`, `--project`
2. the environment: `BUILDER_URL`, `BUILDER_API_KEY`, `BUILDER_PROJECT`
3. `.builder.toml` in the repository: the nearest one from the working directory up to the
   repository's root (the directory with `.git`); keys `url` and `project`. It is committed, so it
   must not hold `api_key`: the CLI refuses a file that does.
4. the user's file `$XDG_CONFIG_HOME/builder/config.toml`, by default
   `~/.config/builder/config.toml`; keys `url`, `api_key`, `project`

```toml
# .builder.toml, committed
project = "builder"
```

```toml
# ~/.config/builder/config.toml, private
url = "https://builder.example.com"
api_key = "..."
```

Unknown keys in either file are an error. Prefer `BUILDER_API_KEY` or the user's file over
`--api-key`: a flag is visible in the process list.

## Flags of every verb

| Flag | Meaning |
|------|---------|
| `--url <url>` | the server's base URL, `http` or `https`, without query or fragment; a user or password in it is dropped |
| `--api-key <key>` | the API key |
| `--project <name>` | the project (`run`, `runs`) |
| `--json` | write JSON events to standard output instead of text (see below) |

Flags may stand before or after the verb's argument: `builder run check --json`.

## Verbs

### `builder run <recipe>`

Judges the working tree with the project's recipe `<recipe>`:

1. snapshots the working tree into a commit (design B11, B67) while it requests the run;
2. pushes the commit to the server's git remote as `refs/runs/<run id>`;
3. follows the log live to the verdict and exits with its code.

The snapshot holds what `git add -A` would stage from the repository's root: tracked and
untracked files, deletions, never ignored files. In a sparse checkout every file in the working
tree counts, inside the cone or not; a file left out by sparseness keeps the content of `HEAD`. It is built with an index of its own, so `HEAD`,
the index and the working tree stay untouched. It is a commit without a parent with a fixed
author and time (design B67), so equal trees give equal commits and none of the repository's
history is uploaded. The push puts the tree onto the newest base the server offers that the
repository holds (an earlier snapshot, itself parentless), so the pack carries only the change.
Refused: a tree with a submodule or an embedded git
repository. Files kept by an LFS filter arrive as their pointers. The push ignores the caller's
git configuration (credential helpers, `url.*.insteadOf`, hooks) and keeps the push token out of
the process list, the configuration files and every output.

| Flag | Meaning |
|------|---------|
| `--ref <commit>` | judge this commit instead of the working tree: a revision of the repository in the working directory (`HEAD`, a branch, a short id) or a full commit id. Nothing is snapshot or pushed when the server has it; see below otherwise. |
| `--no-follow` | stop after the push (exit 0) and print how to follow the run |
| `--cancel-on-interrupt` | on Ctrl-C, cancel the run (exit 3) instead of leaving it running |
| `--fresh` | execute the recipe even when the record could answer the run |
| `--first` | go first among the project's waiting runs; see below |
| `--last` | run only while no other work is on its way; see below |
| `--no-supersede` | keep the runs of this worktree and branch that have not started |

A run without `--ref` names where you work: a hash over an id that `builder` writes once into the
worktree's git directory (`builder-line`) and the current branch. Once such a run is queued, the
earlier runs of the same API key, project, recipe and line that have not started are cancelled,
their summary naming the run that replaced them, and a command still following or pushing one of
them exits 3. A run that is executing is never touched. With `--no-follow` the run is read once
after its push: when that read fails, the command says that the run's state is unknown and exits 4. A server of an earlier release does not
know the line: the run is requested without it and replaces nothing.

A run with `--first` goes first within its project (design B174): when a slot is the project's,
its waiting work (the parts and units of the run included) goes before the project's other waiting
work, several such runs oldest first. It passes work that has waited less than 30 minutes when the
run is queued, never older work. It stops nothing that runs. Between projects each counts with the
age of what it would start next, so a project that uses `--first` may wait longer for its turn than
its oldest run would have. While slots are handed out, another project loses at most one tie for
each run or unit that jumped ahead. As slots free, the order may differ further from the one without
`--first`; between projects it is still made by who executes fewest.
A server of an earlier release refuses the request.

A run with `--last` is for work nobody waits for, a long suite beside the day's checks (design
B174). It is given out only while no other work is on its way among the projects of the agent
that would take it: no run without `--last` waits in the queue or for its source, and none runs
that is split into parts or units. It also goes behind all other waiting work. A run queued, or
running split into parts, for over an hour, and one that waits for its source for over ten
minutes, holds it back no longer; a running units run holds it back for up to 24 hours. After that
a `--last` run may wait longer behind such a run, or take a slot between two of its offers.
Otherwise it waits without a bound. It stops nothing: a part of it that runs keeps
its place until it ends. `--last` cannot be combined with `--first`, and the two do not reach
equally far: `--first` moves a run ahead within its own project only, `--last` puts it behind
every project. It is refused for a recipe that declares units, with a 400 before anything is
pushed. A server of an earlier release refuses the request.

- A run without `--ref` is replaced, while it has not started, by the next run of the same key,
  recipe, worktree and branch, one without `--last` included. Request a yielding run that must
  last with `--ref HEAD` (it names no line).
- The project's `maximumRunning` counts yielding work like any other. A yielding run that fills
  the limit makes the project's next check wait until one of its parts ends.
- `--first` is about the project's own queue, `--last` about everybody's: `--first` never gets a
  run ahead of another project's, `--last` always puts it behind all of them.

A recipe split into parts may give a part `inputs`, for example `["go.mod", "go.sum", "internal/..."]`.
That part then sees only the files they name, so a change elsewhere answers it from the record. A
file the list forgets is missing in its sandbox: a command that names it fails, but one that finds
its files itself (`go test ./...`, `vitest`) does not see it and can be green without it. Give
`inputs` only to a part whose whole input the patterns cover.

A run whose tree, recipe and image were green in an earlier run of the project, at most seven
days ago by default and with no red run of them since, is answered from the record (design B74): it finishes green at once, without a
sandbox, and the summary names the run that answered it and the time it saved. A recipe of kind
`full` and a run with `--fresh` always execute; a recipe whose result depends on anything but the
tree, the image and the server's limits (the run's id, the clock, the network) must be `full`.
`--fresh` passes over the record only: Go's caches stay in use, so `go test` in the recipe may still
answer a package from them (`go test -count=1` runs everything).

**A commit the server does not have.** For a run with `--ref` of a commit the server does not
have, in a project with an origin, the server first fetches the origin and the run waits for it
(design B113). The CLI follows the run
on its live connection: a run that still waits after 5 seconds is said once, with the time since it waits,
and once why the fetch failed, should it fail. A commit that is on no branch of the origin, or a
project without an origin, ends the run `errored`, "the commit is not in the project's
repository"; a run whose origin could not be fetched within the waiting deadline (10 minutes)
ends with that and the reason behind a colon. When the repository in the working directory holds that commit, the
CLI says so and requests another run, pushes the commit's tree to it as a snapshot and follows
that: its verdict and exit code are the CLI's. The working tree plays no part. The checkout in the
sandbox is then the snapshot's commit, not `<commit>`, so a recipe that reads the history
(`git describe`) sees the difference. A commit whose tree
holds a submodule, or lacks objects here (a partial clone), is not pushed: the CLI says why and the
first run's verdict stands. The CLI looks for submodules up to the server's default bound of files
and directories; a larger tree is pushed, and the server judges it, submodules included. With `--no-follow` the CLI returns before the server looked
for the commit, so nothing is pushed.

Both steps of a push, the read of the server's references and `git push`, ride out a change of
leader: while no leader answers (HTTP 502, 503 or 504, a connection that is refused, reset or
stalled, an answer cut on its way or ended in the middle of git's protocol) a step is tried again with backoff for 5 minutes from its first
such failure, and one line on standard error says so; a leader's own failure that may pass (HTTP
500 or 429) is tried three times. A read of the server's references
that is not answered within 10 s counts as unanswered. A server's last word is not tried again,
also where the connection broke behind it: a pack over the server's bound, a line of the
server's (`remote: builder: ...`, the receive hook's among them), a 4xx other than 429. One such
line is the opposite: where it says `, push it again`, the server could not take the push now,
and the CLI sends it again within the same 5 minutes. Before every further attempt the CLI reads the run: one that left
`waiting`, because an attempt whose answer was lost landed or because someone cancelled it, is not
pushed again, and the CLI goes by what it read there should its next read fail. No attempt begins
once the 5 minutes are over. An answer cut after `git` was told "ok" counts as unknown, not as success. Where the
run names a window of the server's object collection that refused the push (design B117: the server
answers 503 with `Retry-After` and `Builder-Maintenance-Until` after 20 s; git may report it only
as a broken connection, so the CLI reads the run), the CLI instead pushes again at the window's end when that lies within 30 minutes of
the push's start, and otherwise stops at once with "the project's repository is under maintenance
until <time> at the latest" and exit 5.

A transfer whose rate stays below 1 byte per second for 60 s in a
row is given up (libcurl's low-speed rule, git's `http.lowSpeedLimit=1` and `http.lowSpeedTime=60`:
the rate is averaged over the last 5 s, sent and received bytes together; git has no idle deadline
of its own). The server sends a keepalive every second while it checks the pack and runs its hook;
after its report it stays silent while it counts, accepts and queues the push, at most 40 s plus
milliseconds (up to 10 s for the recovery of a stale ref lock that kept the push's ref out, B75,
then one recovery window, B66), under the 60 s of the low-speed rule, so a busy server is no stall. A server with standbys sends
its report only once the push is stored for them, and its recovery window is 15 s longer, so it is
silent for up to 55 s. Where the server first waits for the end of the push's body (at most 3 s),
that time comes out of the recovery window, so both bounds hold. A retried push that waits
behind the same run's earlier push before the server reads it is bounded only by the push
duration (30 min) and is given up after about 60 s of silence. If the
snapshot fails, the CLI cancels the run it requested and exits 4. Every push starts with a read of
the server's references (the pre-flight); if that fails (no leader answers for those 5 minutes, or the server refuses
the push token), git push is not started, and the CLI cancels the run and exits 4. Once git push
has started, a pack may have reached the server whatever git reports, so the CLI never cancels
then: it reads the run once, follows it when it left `waiting` with the snapshot's tree (only the
push's answer was lost), and otherwise (still `waiting`, the read failed, another state) leaves
it alone and exits 4 with `builder log <run id>` to follow it; a run that never got its push is
cancelled by the server after ten minutes (B66). Ctrl-C while
following stops following, prints `builder log <run id>` to re-attach, and exits 4; the run goes
on. Ctrl-C before the push ended asks the server to cancel the run (exit 3); if the server had
already taken the push, that cancels a run that is queued or running.

Text output: progress lines and the summary go to standard error, the log to standard output, so
`builder run check > log.txt` keeps the log alone. Among the progress lines, `following run <id>`
says the log stream connected, and `following run <id> again from byte N (attempt K)` each resume
after a dropped or silent connection. After a server that was away, the two lines of "Exit codes"
say it instead.

A run an agent executed as one command also has its load (design B133), one line under the
summary line: the CPU used, the share of the scheduler's periods in which the CPU limit throttled
the command, how long it waited for a CPU (its own limit included), for memory and for IO, the
most other executions on the agent meanwhile and the memory peak. Throttled often with no
neighbours is the command's own limit; rarely throttled with a long wait beside neighbours is a
shared host. A run that is not green (red, timed out, errored) always says it; a green one only
when it was throttled in more than 10 % of its periods or one of the waits took more than 10 % of
the command's time. `--json` always carries it. A run split into units has no load line.

```
load: cpu 18.5s (limit 2 cpus)  throttled in 45% of periods  waited for cpu 300ms, memory 0s, io 400ms  neighbours 2  memory peak 1.5 GiB of 4.0 GiB
```

The summary line, with the CLI's own times, and under
it the server's stage table (design B8: where the time between the request and the verdict went):

```
red  exit 1  run 0195f2a4-...  snapshot 41ms  push 180ms  queue 220ms  run 1m12.4s  total 1m13s  exit status 1
  stage           time
  request        1.21s
  push           160ms
  intake          12ms
  queue            4ms
  slot             3ms
  checkout       180ms
  prepare          2ms
  image           38ms
  network         95ms
  container      140ms
  events          31ms
  start            5ms
  launch           1ms
  command     1m10.08s
  remove         230ms
  record           6ms
  verdict     1m12.22s
```

A run answered from the record:

```
green  exit 0  run 0195f2b7-...  snapshot 40ms  push 9ms  total 80ms  saved 1m12s  answered from run 0195f2a4-..., green 3 min ago
```

A split run (a recipe with parts, design B135) has after its summary line, and after the stage
table, one line for each of its parts, in the order the recipe declares them, shards by number:
its verdict (`timed out` for a red by the part's timeout; the state while there is none), the
seconds of its command, the seconds it waited for a slot, the agent that ran it (the column is
there only when an agent ran one) and `from the record` for a part that was answered and not
executed. The log of a split run holds one line for each ended part, and the log of each part that
is not green (design B138). When the parts cannot be read, the CLI says so on standard error and
the run's verdict and exit code stand.

```
  part    verdict    command  waited
  lint    green          41s     3ms
  unit/1  green            -       -  from the record
  unit/2  red          1m58s    1.2s
  e2e     timed out      10m      0s
```

### `builder log <run id>`

Follows a run's log from its start to its verdict and exits with the verdict's code; works for a
running and for an ended run. `--offset <bytes>` starts later in the log. Ctrl-C stops (exit 4).
`--source` follows, for a run answered from the record, the log of the run that answered it
(design B74); the log of the answered run itself is one line that names that run.
`--part <name>` follows the log of one part of a split run instead, with that part's verdict and
exit code: `<name>` for a part of one shard, `<name>/<shard>` (from 1) for one of a part in shards.
A name the run does not have exits 4 and lists the names it has. The parts exist once the split
run is queued, not while it waits for its push. With `--source` it follows the run that answered
that part. Following a split run that has ended prints the table of its parts too.

`--unit <import path or directory>` (a directory as `b`, `./b` or `b/`) follows the log of one unit
of a units run (design B128), the newest attempt or the one `--attempt` names, and exits with that
attempt's verdict. A unit that waits for an agent has no log yet; a compile red answers its
compiler output. `--build` follows the whole log of the run's build, which the run's own log holds
the first mebibyte and the last 256 KiB of; it ends with the build's verdict. Both exit 4 against a
server that has no such log. Both end as timed out, exit 6, for an execution its timeout ended.
Without `--attempt` the newest attempt is resolved once: a reconnect asks for the same one. When
that attempt was taken again by another agent meanwhile, its log began anew: one line says so and
it follows from its beginning.

The log of a units run itself, what `builder log <run id>` and `builder check` follow, is the
server's own (B128): the build's log, then one line per unit in the order they end, and after
a red or flaky unit's line its log, so the first failure shows as soon as it is decided. It holds
fifteen mebibytes: a log that does not fit is cut to its end or left out, the line saying so, and
`--unit` has it whole. While `builder log <run id>` or
`builder check` follows, the first red unit and its failed tests are also said once, on standard error,
as soon as the run names them (B124).

### `builder runs`

Lists the newest runs (at most 50), of `--project` when given or configured. `--state <state>`
keeps one state: `waiting`, `queued`, `running`, `finished`, `cancelled`. One line per run:
id, state, verdict (`-` while there is none), project, recipe, request time and, for a run an agent took, the
agent's name (the name of its key). A waiting run's line ends with what it waits for: "for its
push", or "for commit <id>".

### `builder cancel <run id>`

Cancels a run that is `waiting`, `queued` or `running`. A finished run cannot be cancelled
(exit 4).

### `builder version`

Prints the CLI's version.

### `builder runner`

Not for people: the entry point of every sandbox, PID 1 under the agent (design B87). It refuses
to start as any other pid and on any system but Linux.

### `builder units build`

Not for people: the one job of a run's build (design B120), started by the runner in a sandbox. It
reads `/opt/builder/inputs/plan.json`, lists its candidates in `/workspace` with the image's `go`
under the frozen Go environment, compiles each listed package once and writes each test binary,
each package's compiler output and `report.json` into `/opt/builder/outputs`. It needs no agent and
runs only the toolchain, never code of the tree. A failure of its own (no plan, no toolchain) writes
no report, which the leader reads as "the build did not report".

### `builder agent`

Not for people: the agent of a host (design B80), a service of its own beside the server. It keeps
`<data>/agent` (`DATA_DIRECTORY`, default `/var/lib/builder`), whose lock admits one agent per data
directory: a second one waits as a standby until the first ends, and a standby stopped while it
waits ends without an error. Its instance id is written once into `<data>/agent/instance-id`, its
session is new at every start (B82). It dials the server's agents' socket at `BUILDER_URL` with
its key `BUILDER_AGENT_KEY` (an API key of the role `agent`), takes a run's objects from the server's
repositories below its data directory (`OBJECTS_FROM=directory`, the default, on the server's host) or from the
server's upload-pack routes (`OBJECTS_FROM=server`, an agent on another host, design B134), says hello with its slots
(`RUNS_AT_ONCE`, default 4) and its sandboxes' limits (`SANDBOX_CPUS` 4, `SANDBOX_MEMORY_MEBIBYTES`
8192, `SANDBOX_PROCESSES` 4096, a tmpfs at `/tmp` of `SANDBOX_TMPFS_MEBIBYTES` 4096, at most half of the memory) and its architecture (its own `GOARCH` with `UNIT_GOAMD64`, default
`v1`, or `UNIT_GOARM64`, default `v8.0`, the level unit runs' binaries are built for; it refuses to
start on a level its processor lacks, naming both, B130), copies at most `UNIT_OUTPUTS_MAXIMUM_GIBIBYTES` (default 4) of a unit run's build's outputs (B123; past it the build ends errored), and speaks the container runtime's Engine API on `DOCKER_SOCKET`
(default `/var/run/docker.sock`). It pulls the projects' images its host lacks, from the registries their references
name, with the login `REGISTRY`, `REGISTRY_USER` and `REGISTRY_PASSWORD` for that one registry (B145,
docs/deployment.md, "Images the agents pull"), and `DOCKER_VOLUME_DIRECTORY`, optional, a directory on the volume of Docker's images whose free space bounds the pulls too. `PROJECTS`, optional, names the only projects it takes work of, separated by commas (B158). It is the agent's own wish: what its key may take, an admin
sets on the server (`builder api set-key-projects`, design B175). Before it offers a slot it removes what an earlier process left,
bounds each project's image caches to `CACHE_PROJECT_MAXIMUM_GIBIBYTES` (default 10, B70) every 15 minutes, proves the runtime's cgroups with a probe of its own image (`AGENT_IMAGE`, required) read below
`CGROUP_ROOT` (default `/sys/fs/cgroup`, the host's, read-only), and refuses to start when they
are not the systemd driver on cgroup v2 (B88). `METRICS_ADDRESS` (default `:9091`) serves
`/metrics`, `/api/health` and `/api/ready`: ready once its socket is up, its runtime answers and
it holds no leftover (B101); an unready agent says why on the wide event `health.check`.
`builder agent probe` asks `/api/ready` and exits 0 when the agent is ready, 1 otherwise, for a
container's healthcheck. It executes each assignment in a cold sandbox (B86 to B90). A server that
executes the runs itself (`EXECUTION=server`) refuses its hello with 4410; the agent dials again at its
backoff and says so once a minute.

An agent that could not prepare two sandboxes in a row, of different runs, offers no slot for 30 s, then one, the
wait doubling to 5 minutes until one is prepared (design B176). Failures at the caches, a workspace that does not
match its tree and a changed input never count; two fetches or checkouts of one tree, or two containers of one image,
count only where one ran out of time. A command run whose sandbox could not be prepared goes to another agent once; its
report then says on standard error `moved from agent <name>, which could not prepare its sandbox: <reason>`. A build or a unit of a split run does not move: it ends
errored.

Three settings bound what the agent takes of its disk (B172), all in GiB, all 0, off, by default.
`DISK_LOW_GIBIBYTES`: while the data directory's volume has less free, the agent offers no slot, begins no pull and
removes what no sandbox uses and none used for an hour, the longest unused first across all projects: entries of image
caches, and a project's downloads as a whole. Once a tenth above the mark is free it stops, offers its slots and pulls
again. Runs under way go on. The volume may be shared: where nothing of the agent's is left to take it stays without
slots. `DISK_FLOOR_GIBIBYTES`, under the former: below it everything no run uses may go, however shortly unused, each
whole: caches, object stores and unit test binaries, again the longest unused first and until there is room.
`CACHE_TOTAL_MAXIMUM_GIBIBYTES`: every 15 minutes the same entries and downloads go, the longest unused first, until
those left take no more than this, all projects together. What is mounted or was used within the hour does not count, so
the caches can take more than the setting while runs use them. The agent removes no image.

`RUNTIME` (default `docker`) says what runs the sandboxes. `kubernetes` is for an agent that is itself a
pod (design B156, `docs/deployment.md`, "An agent in a cluster"): it reads `AGENT_NODE`, `AGENT_CLAIM`,
`AGENT_POD_NAME` and `AGENT_POD_UID` (all required), `SANDBOX_PULL_SECRET` and `SANDBOX_PRIORITY_CLASS`
(empty for none), `SANDBOX_CPU_REQUEST` (default `0.1`: the processors each sandbox's pod requests, from
0.001 to `SANDBOX_CPUS`, its limit; with another value the agent does not start) and the registry's login `REGISTRY`, `REGISTRY_USER` and `REGISTRY_PASSWORD` (all three
or none), and refuses to start with `DOCKER_SOCKET` or `CGROUP_ROOT` set. Its start check asks for the
rights on pods and runs one command in a sandbox instead of the probe of the cgroups.

## JSON events

With `--json` every line on standard output is one JSON object; `event` says which. Nothing else
is written to standard output. A command line the CLI cannot parse is an `error` event when
`--json` stands before the fault, and text on standard error otherwise (exit 4 either way).
Whatever ends the CLI with exit 4 also gives one line of text on standard error, as without
`--json`: the `error` event's message, the `detached` event's re-attach command, or the summary of
an `end` event whose `exit` is 4. Later versions may add events and fields: a consumer ignores
an `event` or a field it does not know.

| `event` | Fields | When |
|---------|--------|------|
| `snapshot` | `commit` (parentless; `pushed` names the commit that went), `tree`, `durationMs` | the snapshot exists |
| `requested` | `run`, `project`, `recipe`, `state` | the server accepted the run |
| `pushed` | `run`, `ref`, `commit` (the commit pushed: the snapshot itself, or its tree on a base), `durationMs` | the snapshot reached the server |
| `pushingRef` | `run`, `commit`, `summary` | the server does not have the commit of `--ref`; its tree is pushed to another run now |
| `maintenance` | `until` (RFC 3339, UTC) | the server's object collection refused the push (design B117); the CLI pushes again at `until` |
| `following` | `run`, `offset` (the log byte the stream reads from; a line begun before it may still come as a `log` event after it), `attempt` (the connection's number in this follow, from 1; a failed connection or a retried unavailable answer counts too, while a refused one ends the follow) | the log stream connected: once at the start, then at each resume after a dropped or silent connection, or once the server is back |
| `log` | `run`, `text` | one line of the log, without its line break; a line over 64 KiB comes in parts cut at a character boundary. `text` is UTF-8: log bytes that are not valid UTF-8 arrive as U+FFFD; `builder log` without `--json` gives the exact bytes |
| `unitEnd` | `run`, `unit`, `state` (as in `end`), `verdict` (null for an attempt without one), `timedOut`, `exit`, `attempt`, `generation` (which log was read: the attempt, and how often its log had begun anew) | the last event of `builder log --unit` |
| `buildEnd` | `run`, `state`, `verdict`, `timedOut`, `exit`, `generation` | the last event of `builder log --build` |
| `firstFailure` | `run`, `firstFailure` (`unit`, `attempt`, `tests`) | once, while the log of a units run is followed and it names its first red unit |
| `part` | `run` (the part's own run, which `builder log <run id>` follows), `parentRun`, `part`, `shardIndex` and `shardTotal` (null for a part of one shard without `targetSeconds`), `state`, `verdict` (as in `end`), `exitCode`, `timedOut`, `summary`, `commandMs` and `queueMs` (the command's time and the wait for a slot; null when the part did not get there), `agent` (the agent that ran it, or null), `replayed`, `sourceRun`, `stages` (as in `end`) | a split run ended: one per part, in declared order, before its `end` |
| `end` | `run`, `state`, `verdict` (`green`, `red`, `errored` or null), `exitCode` (the recipe's, or null), `timedOut` (a `red` by the recipe's timeout, design B132), `summary`, `exit` (the CLI's exit code), `durationsMs` {`snapshot`, `push`, `queue`, `run`, `total`; null when unknown}, `replayed` (answered from the record, design B74), `sourceRun` (the run that answered it, or null), `savedSeconds` (the execution time the answer saved, or null), `stages` (the server's stage times of design B8: a list of {`stage`, `milliseconds`} in the order a run passes them, each from the previous boundary the run reached to its own, so they add up to `verdict`, last, from the request to the verdict; empty for a run that reached none), `load` (the load on the command, design B133: {`cpuSeconds`, `cpuLimit`, `throttledPercent`, `cpuWaitSeconds`, `memoryWaitSeconds`, `ioWaitSeconds`, `memoryPeakBytes`, `memoryLimitBytes`, `neighbours`}, each null when unknown; `load` itself null when unknown) | the run ended |
| `detached` | `run`, `reattach` (the command that follows it again) | the CLI stopped following, the run goes on |
| `cancelled` | `run`, `state`, `summary` | the run was cancelled: by the CLI, or under it, as when a newer run of its line replaced it |
| `run` | the run: `id`, `project`, `recipe`, `state`, `verdict`, `commit`, `tree`, `exitCode`, `timedOut` (absent unless true), `summary`, `createdAt`, `queuedAt`, `startedAt`, `finishedAt`, `cancelledAt`, `stageDurations` (the server's stage times, as in `end`'s `stages`) (absent when empty), `agent` (the name of the agent that took the run; absent when none did), `replayed`, `sourceRun`, `savedSeconds`, `load` (as in `end`; absent when unknown), `waitingFor` (`push` or `commit`; absent unless the run waits) | one per run of `runs` |
| `waiting` | `run`, `waitingFor`, `commit`, `since`, `failure` (null when no fetch failed) | a followed run with `--ref` waits for its commit; a second one says a failure that came later |
| `version` | `version` | `version` |
| `error` | `message`, `exit` (4, or 5 for a push refused past its budget) | the CLI could not do its work |

A run, as an agent reads it:

```json
{"event":"snapshot","commit":"9f1c...","tree":"4ab2...","durationMs":38}
{"event":"requested","run":"0195f2a4-...","project":"builder","recipe":"check","state":"waiting"}
{"event":"pushed","run":"0195f2a4-...","ref":"refs/runs/0195f2a4-...","durationMs":170}
{"event":"following","run":"0195f2a4-...","offset":0,"attempt":1}
{"event":"log","run":"0195f2a4-...","text":"ok  github.com/govengers/builder/internal/cli  1.5s"}
{"event":"end","run":"0195f2a4-...","state":"finished","verdict":"green","exitCode":0,"timedOut":false,"summary":"","exit":0,"durationsMs":{"snapshot":38,"push":170,"queue":210,"run":64000,"total":64500},"replayed":false,"sourceRun":null,"savedSeconds":null,"load":null,"stages":[{"stage":"request","milliseconds":1210},{"stage":"push","milliseconds":160},{"stage":"record","milliseconds":6},{"stage":"verdict","milliseconds":72220}]}
```

Decide on the exit code or on the `end` event's `verdict`: `red` means the change broke
something, `errored` means try again.

## Splitting a check

A recipe with `parts` instead of a `command` runs them as runs of their own, as many at once as
slots are free (design B135 to B138). It is one of the project's recipes, as the API of projects
takes them:

```json
{
  "name": "check",
  "kind": "check",
  "timeoutSeconds": 1200,
  "parts": [
    {"name": "cli", "command": ["hack/shard-tests.sh", "./internal/cli", "-count=1"], "shards": 3, "timeoutSeconds": 600},
    {"name": "model", "command": ["go", "test", "./internal/model", "./internal/runlog"]},
    {"name": "lint", "command": ["just", "lint"]}
  ]
}
```

`kind` and `timeoutSeconds` are required, and a part without a `timeoutSeconds` of its own has the
recipe's. A `command` is a list of arguments and runs without a shell: nothing in it is expanded.

Make a part of what needs nothing another part made: every part starts from the same tree in a
sandbox of its own, and nothing one writes reaches another. Every part ends, whatever the others
said, and the run is green when all of them are. Declare the longest first: parts start in the
declared order. A part that was green for the same tree is answered from the record, so a tree
submitted again after a red run executes only what was not green.

A part with `shards` of 2 or more runs its command that many times, with `BUILDER_SHARD_INDEX`
(from 1) and `BUILDER_SHARD_TOTAL` in the environment. The command does the dividing. Some tools
take the two as they are and need no script, only a shell that puts them in:

```json
["sh", "-c", "bunx playwright test --shard=$BUILDER_SHARD_INDEX/$BUILDER_SHARD_TOTAL"]
```

With `"targetSeconds"` on such a part, `shards` is the most it may have, and the server chooses
the count when the run is queued, from how long the longest shard of the part's green runs of
the last 30 days took with the same command: the fewest shards that meet the target. The same
tree keeps the count it had, so it is still answered from the record, unless a shard of that run
timed out or was killed for memory. It is at least half of the count of the last green run, and
above the highest count of which a shard of this command ever timed out or was killed for
memory: a hang in one branch keeps the count higher for all of them, at most at `shards`, until
the server drops that run. That count stays remembered after the machines got more memory or the
part more time, and a changed `shards` or `timeoutSeconds` leaves it too: only another command,
or another name of the recipe or the part, begins anew. A part never run green yet gets
`shards`, and the project's limit of runs at once bounds the count too. Such a part has both
variables also where the server chooses one shard (1 of 1), so its command needs no special
case.

```json
{"name": "cli", "command": ["hack/shard-tests.sh", "./internal/cli"], "shards": 8, "targetSeconds": 45}
```

For the tests of one Go package, `hack/shard-tests.sh` of this repository is a script to copy into
yours:

```
hack/shard-tests.sh <package directory> [go test flags]
```

It gives the flags to `go test`, so a package whose tests are behind a build tag takes `-tags`
with it. With 2 shards or more it refuses `-run` and `-skip`, which it needs for the division
itself. It asks the compiled package for its tests (`go test -list`) and says on standard error
how many of them the shard selected; a package without any test fails every shard.

Which shard runs what has to follow from the tree and the two variables alone, never from recorded
times: a shard is answered from the record by its index and total, and a division that moves would
answer for tests that never ran.

Splitting the tests of one package changes what they may assume:

- `TestMain` runs in every shard, twice with the script (once to list the tests), so a database it
  starts is one per shard.
- A test that needs what another left behind fails once they land in different shards;
  `go test -shuffle=on` finds that before the split does.
- Subtests stay with their test: a package whose time sits in one test does not get faster.
- A coverage threshold over the whole package cannot be judged by one shard.

## Building a thing once for several parts

A part may name, in `needs`, parts declared before it that have `outputs` (design B168). It is
queued once they ended green, and finds their files read-only below
`/opt/builder/inputs/<part>/`. Only an agent of a release with this gets such a part; while every
connected one is older, the part ends `errored` after a wait. Before going back to an older server
take `needs` out.

```json
{
  "name": "check",
  "kind": "check",
  "timeoutSeconds": 1200,
  "parts": [
    {"name": "build", "command": ["go", "test", "-c", "-race", "-ldflags=-s -w", "-o", "sandbox/service.test", "./internal/service"], "outputs": ["sandbox/service.test"]},
    {"name": "service", "command": ["hack/run-tests.sh", "/opt/builder/inputs/build/sandbox/service.test"], "shards": 3, "needs": ["build"], "inputs": ["go.mod", "go.sum", "hack/run-tests.sh", "internal/service/..."]},
    {"name": "lint", "command": ["just", "lint"]}
  ]
}
```

A needed part has one shard and no `needs` of its own, a part needs at most 4, and the closing
part neither needs nor is needed. A needed part's files go to the parts that need it, not to the
closing part. If it is not green they never run and the run is not green; the log says why, and the table after `builder run` names each with what kept it.

Prepare a thing this way when all three hold:

1. building it takes at least 20 s and at least three runs would build the same;
2. it is few files, at most about 200 MB together;
3. the run is not later by more than a few seconds: the parts that need it start when it has been
   built and handed over, so it adds about 4 s to their path, less what each of them saves beyond
   the build itself.

It saves slot and processor time, so it helps where runs wait; on an idle fleet a run gets no
faster. A program run directly is never answered from Go's test cache: declare `inputs` on the
parts that need it, so that a tree which changes neither them nor the files is answered from the
record. The command must fail when a file is missing, never build it itself.

## Talking to the server

What the CLI sends, for the server's side (design "API of M1", B64, B72):

- Every request of the CLI names its release, `builder/<version>` in `User-Agent`, also those of
  `builder api`, of the log's handshake and of git (`git/builder builder/<version>`); the server
  writes it on the request's event (`request.user_agent`). Nothing is refused for it. Only the
  socket of a followed run does not (docs/dependencies.md).
- API (through the generated client, `pkg/apiclient`): `Authorization: Bearer <API key>` on `POST /api/v1/runs` (body `project`, `recipe`,
  optional `ref`), `GET /api/v1/runs/{id}`, `POST /api/v1/runs/{id}/cancel` and
  `GET /api/v1/runs?filter=...&limit=50`; mutations carry an `Idempotency-Key`.
- Git: `<url>/git/<project>.git`, HTTP basic authentication with the run id as the user and the
  push token as the password, one ref `refs/runs/<run id>` created. Before the push the CLI reads
  the receive-pack advertisement once more, through git's own transport, for
  `refs/bases/<run id>` (B68), and parents its commit on the newest base it holds locally; run
  ids are UUIDv7, so the greatest is the newest. If the server refuses the push because that base
  was pruned in the meantime, the CLI reads the references again and pushes once more. Only a base with a canonical UUIDv7 name, a full
object id and one commit, held locally as P(T) of B67 (no parent, the fixed identity, time and
message), is used; anything else is ignored, so no commit of the repository's history is
uploaded.
- Log: a WebSocket at `/api/v1/runs/{id}/log?offset=N` with the bearer key; binary frames are log
  bytes, a text frame `{"type":"end",...}` ends it. A close with code 1008 (an offset beyond the log, or a log housekeeping pruned, B75) is
  final: the CLI reports its reason and exits 4. A server that says nothing for 5 s is pinged, and
  until a ping was answered in this follow it is pinged every 5 s whatever it says; a connection that gives no sign of
  life for 15 s (no data, no ping, no pong), as to a dead or frozen server, or that dropped, is
  resumed at the offset reached, within the bounds of "Exit codes". The 15 s count once a ping of
  the CLI was answered in this follow: the way to the server has to pass pings and pongs end to end
  for the fast bound, and until one came a connection has 75 s. The time a stopped terminal or a
  full pipe holds the CLI's output is no silence. The CLI sends pongs of its own every 5 s, so that
  the server keeps the connection while the output blocks, in one long write or in many short ones.

## `builder api`: every route of the API

`builder api ...` is the command tree generated from the API's declaration (`pkg/command`): one
command per read and mutation (`builder api runs list --sort -createdAt`, `builder api runs item
--id <run id>`, `builder api create-project --body '{...}'`, `builder api create-key ...`).
`builder api --help` lists them. It writes the server's JSON as it is. It exits 0 on success and
4 on every failure, so its exit never reads as a verdict; the message on standard error names the
generated command's own code (1 the server failed or could not be reached, 2 usage, 3 the server
refused with 4xx).
`set-key-projects --id <key id>` binds an agent key to projects (design B175) with `--body
'{"projects":["one","two"]}'`, or widens it with `--body '{"everyProject":true}'`; `create-key` takes `projects` too,
left out for every project.

A body with a secret, such as `update-project`'s `originCredential`, goes on standard input rather than as
`--body`, which keeps it out of the process list.
It reads `BUILDER_BASE_URL` (the base URL with `/api/v1`), which defaults to `BUILDER_URL` plus
`/api/v1`, and `BUILDER_API_KEY`; the configuration files do not apply to it.
