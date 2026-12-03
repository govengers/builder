# M3 contracts: review rounds

The findings of the review rounds of pull request #14 and the proofs its contracts rest on. This file lives only while the pull request is reviewed and is deleted in its last commit before the merge; the pull request's body keeps a copy.

## Review findings (Codex, round 1, read at `66717fb`)

| # | Finding | Change or refutation |
|---|---------|----------------------|
| 1 | BLOCKER: a changed seed replays Go test results | B93: every fixture coordinate (database name and password, Redis password, S3 key and buckets) carries the fixture key, so Go's input log changes for exactly the tests that read it; stated limit for variables read by child processes or `os.Environ`, with a proof; B95: actions namespaced by the image's digest; fallback stated (namespace by fixture key). |
| 2 | BLOCKER: two servers on one database | B81: the database bound to one installation id (another never leads), the data directory's flock (one process per directory), an advisory lock with a fixed key and an epoch per acquisition; round 2 dropped the epoch check from the writes (no former leader can live beside a leader in version 1, argued in B81) and replaced fail-stop on database loss by a pause. Package W8b. |
| 3 | BLOCKER: SIGABRT to PID 1 | B87: every catchable signal taken and discarded (PID 1 receives from inside only what it handles), non-dumpable; W8a tests 1 to 64; fallback a uid of its own with its cost. B86: a runner death the runtime did not cause is `errored` and not retried. |
| 4 | Lease bounds and restart | B85: agent stops 40 s after its last frame from the leader, leader waits 60 s (at least 55) from the connection's end or its own acquisition, with the argument for both cases; deadlines from the record after a restart. |
| 5 | Half-open connection of the same session | B82: `agents.generation` raised at each hello; only the current generation delivers frames, changes capacity or arms deadlines. |
| 6 | Duplicate delivery launches twice | B83: state machine per {run, fence}; a known pair starts nothing (decided: `finished` again). |
| 7 | Delayed `assign` after `settled` | B83: one ordered send queue per agent in commit order, `assign` never after its `settled`; tombstones on the agent. |
| 8 | Outcome lost to slow cleanup | B86: the agent sends `hello` with its durable outcomes and `free` 0 before it removes anything. |
| 9 | Slot freed before removal; double counting | B84: occupied until `released`; the agent's `capacity` is the authority, the server subtracts nothing. |
| 10 | Log truncated by cancel | B89: log completion apart from the verdict, fence-checked, until `logEnd` or 60 s. |
| 11 | Detached descendant holds the pipe | B87: `kill(-1, SIGKILL)` after the command's exit, then a drain bounded by 5 s; `cut` reported. |
| 12 | Image health check runs in a ready sandbox | B90: `--no-healthcheck`, no exec in a sandbox; B93 for fixtures; W8a/W9a test it. |
| 13 | Deleted paths stay in the index | B92: `update-index --force-remove`, empty directories removed, kind changes removed first, over-long names `errored`, `.git` components refused twice. |
| 14 | Base objects pruned under a ready sandbox | B92: objects copied into the agent's store and pinned per sandbox and run; W17 (B75) can no longer reach them. |
| 15 | Tag moves between preparation and claim | B91: ready sandboxes match by the digest the agent holds now; image events remove stale ones; `finished.digest` and B74's key name the same immutable image. |
| 16 | Fixture declaration changes after the request | B83: the run copies it at its request (B61 extended); its hash is in B74's fingerprint and in the pool's match. |
| 17 | A fixture killed for memory makes a red | B88: fixtures' counters and die events watched through the run; such a run is `errored`, above any status. |
| 18 | No limits on fixture and prepare containers | B93: process, memory and CPU limits on every container; B91: a memory budget over all states with a reserve for claims, at most 2 preparations at once. |
| 19 | `settled` deletes artifacts before ingest | B95: `settled` only after a durable ingest and promotion decision; the agent keeps session and upper until then (24 h at most); a repeated `finished` decides again (with Opus A5). |
| 20 | Shared object unlinked; protection by row state | B95: reference count per object; protection until every sandbox occupied at that moment is released (B84), restart included. |
| 21 | Bound escapes by pinned bytes and tiny actions | B95: reservation before ingest or upload, 4 KiB per action file and temporary files counted, dropped and counted when no room; 507 on upload. |
| 22 | Sandbox sees other keys' entries; object GET not authorized | B95: classes in their own directories, sandboxes mount `job` only; B97: object GET only from the classes the key may read. |
| 23 | Revoked agent key keeps reporting | B82: revocation through the change feed closes the socket at once and finishes its runs `errored`; later handshakes refused. |
| 24 | Cache auth queries PostgreSQL per request | B97: in-memory index of `cache` keys kept by the change feed; a warmed request makes no query (tested in W10b). |
| 25 | `GOCACHEPROG` before its program | B90: caches by package (M1's directories in W8f, overlay in W9c, the program only from W10a); plan rows say so. |
| 26 | B74 absent, W5b without a place | Plan: W5a and W7 before M3; W5 row and the M3 preface place W5b and the discarding of the interim state; B83 and B91 use B74's key with its fingerprint. |
| 27 | Facts after removal in `finished` | B84, B100: `released` carries them, replayed until acknowledged, once per sandbox id. |
| 28 | Unbounded goroutines in the program | B96: sequential decoding, at most 64 in work, one writer, `close` after the work; zero-length bodies; tests in W10a. |
| 29 | 141 ms unproved; boundary vague | B99: the workload is defined (100 files, 1 MiB, ready sandbox, equal fixture key, free slot), `started.at` defined as an upper bound by microseconds, the target is measured before it is claimed, other workloads are reported, not budgeted; proofs 11, 14, 15. |
| 30 | Earlier rows not amended | B2, B7, B21, B22, B30, B31, B32, B41, B63, B71, B72 now carry their M3 marking. |

## Review findings (Opus, round 1, read at `66717fb` and `4ab8beb`)

| # | Finding | Change or refutation |
|---|---------|----------------------|
| A1 | BLOCKER: stale green after a migration-only change | As Codex 1: B93 fixture key in every coordinate, B95 namespace by image digest; W9d's test changes a migration and keeps the binary. |
| A2 | Signals to PID 1; `red` branch races the die event | B87: every catchable signal taken by `signal.Notify` (not `signal.Ignore`, which would lose the command's status through SIGCHLD), W8a tests 1 to 64 and reaping after each; B88: decided only after the die event, the `red` branch dropped, a runner's death before `exited` is `errored`. |
| A3 | Grace armed per agent | B82: armed only when the current connection ends; a newer hello replaces the older connection without arming. |
| A4 | `welcome.assignments` against "not held" | B83, B86: session recorded per assignment; not held in the same session is redelivered, after a session change `errored`. |
| A5 | Session and upper gone before ingest and promotion | B88, B95: containers removed at once, session and upper kept until `settled`, which follows the durable ingest and promotion decision; a repeated `finished` triggers both again. |
| A6 | Another caller's base readable in `.git` | B91: the base is the default branch's head (W5b); projects without an origin get empty workspaces and the cold fill; `snapshotBase` by flag with its exposure stated and `.git` refilled from P(T) (B92); W9b depends on W5b; Done-when 5 checks `.git`. |
| A7 | Drain waits for a descendant's pipe | B87: command's end, kill of every other process, drain bounded by 5 s, then `exited`. |
| A8 | Fixture failures counted as red | B93: readiness by event with a deadline (`errored`); B88: fixtures' counters and die events through the run outrank the status; limits on every container, budget over every state (B91); proof 17. |
| A9 | Slot formula | B84: one formula, stated once; occupancy ends at `released`. |
| A10 | Self-fence counted from socket down; long absence | B85: counted from the last frame received; `abandoned` reported, summary "lost the agent"; Done-when 4 states the 30 s bound. |
| A11 | `assign` and `settled` unordered | B83: one ordered send queue per agent, in commit order. |
| A12 | No state for following a base | B91: state `following` (fixtures prepared again when their key changes); a claim never takes it. |
| A13 | W17 against alternates; pool failures `errored` | B92: objects copied and pinned by the agent (no alternates); B91: a failure of the pool's own goes cold. |
| A14 | Rows not edited; audit row; `agents` resource | B2, B63, B71 edited; B83 counts the audit row; B82 and the API say the resource shows the table only. |
| A15 | zstd window; one LRU; job's `used` list | B97: 8 MiB window both ways; B95: floor per project, quota per key, `used` from the trusted writer only. |
| A16 | W8c too large; no trust check; Done-when 2 from job statistics | Plan: W8e (process and socket) and W8f (execution and evidence); Done-when 5 is a trust check; Done-when 2 counts the trusted writer's `used` list and says what cannot be counted. |
| A17 | Missing proofs and fallbacks | Proofs 2 (signals, reaping), 17 (fixture readiness and tmpfs memory), 18 (`work/` removal), 19 (volume removal keeps the upper); alternates are gone (no proof needed); every proof names its fallback. |
| B1 | A tree over the bounds becomes the pool's base; submodules not in the totals | B92: the base ref is written only after the count and only for a tree within the bounds (B68's code path changes in W8c); `tree_submodules` stored; the walk is the fallback when the parent's run is unknown. With the default branch as the pool's base the exposure is the flagged case only. |
| B2 | Digests after a lost stream; `load`, `import`; one stream or two | B91: one Engine API stream for images and the agent's containers; on its end it is reopened, every digest read again, every container inspected; B88: a run is `errored` for lost events only when its container's end cannot be established. |
| B3 | Proof 13 as a gate | B99 and W8d: a gate before W8d with its fallback (claim and apply on the `objects` hint). The instance's 1.0 to 5.6 s is M1's coarse stage from queued to running. |

## Review findings (Opus, round 2, read at `7a89fe8`)

| # | Finding | Change or refutation |
|---|---------|----------------------|
| 1 | Stale green through `os.Environ` and child processes | B93, B95, B96: Go's test entries (both forms Go accepts for a replay: the input log and the output) live in a namespace with the fixture key, verified against Go 1.26.11's `cmd/go/internal/test`; compile actions stay shared; W10a's test per Go version binds it; fallback per toolchain: the fixture key in every action's namespace. |
| 2 | A short leader absence kills every run (backoff, fail-stop on database loss, keepalive defaults) | B82: redial at least every second while runs are held; B81: a lost database pauses the leader (sockets and pings kept), only a changed epoch stops it; keepalives and `client_connection_check_interval` set; B85: a leader ready again within 20 s of its end loses no run (5 s ping, 30 s self-fence, 1 s redial, 4 s margin); Done-when 4 uses 20 s and adds a 60 s PostgreSQL restart. |
| 3 | Leadership not bound to the data directory | B81: flock per data directory on a local file system, the installation id in the `leadership` row (another id never leads), a fixed lock key per database; failover is a restart on the same data directory; no former leader can write beside a leader in version 1, so the epoch check leaves the writes; the epoch stays for agents; the forbidden copy is the stated limit, W16 revisits it. |
| 4 | Slot formula races | B84: free = the frame's `free` minus the runs assigned, not released and not in its `occupied` list; an `assign` without a slot waits in `received`. |
| 5 | Fixture rebuild needs two sets | B91: a rebuild removes the old fixtures first; the reserve is sandbox, largest set and one `prepare`; cold preparations and rebuilds count against `PREPARE_AT_ONCE` and get the next free one first. |
| 6 | cgroup v1; exec against B90 | B88: the agent refuses cgroup v1 and reads the counter once, after `exited` (it counts the cgroup's whole life); B90: an exec only after `exited`, if proof 3 needs it. |
| 7 | FOR SHARE on a hot row | Gone with the epoch check (B81). |
| 8 | W8b's fail-stop over M1's executor | B81: fail-stop only on a changed epoch; the pause applies to M1's executor too; W8b's tests include a 60 s database restart under a running run. |
| 9 | Fallbacks of proofs 7 and 13 cannot work | Both rewritten: 7 is now a measurement of a contract, 13 depends on the keepalive settings, not the grace. |
| A14 | B2's marking contradicts B91 | B2's row now says what B91 says. |

## Review findings (Codex, round 2, read at `7a89fe8`)

| # | Finding | Change or refutation |
|---|---------|----------------------|
| R1-1 | Fixture changes replay Go test successes (not fixed) | B96: both entry forms Go replays (input log, output) kept per fixture key, the form decided on the whole body; verified against Go 1.26.11; W10a's guard test per Go version, with credentials read through `os.Environ` and in a child process; fallback: the fixture key in every action's namespace. |
| R1-4 | Lease expires before execution stops (not fixed) | B85: connections ended by a reset (no delayed frame after the end), the guarantee stated for a completed reconnection with its arithmetic; a stopped agent's runs are given away, never twice, and nothing it holds is reclaimed on the grace alone. |
| R1-9 | Occupancy (not fixed) | B84: an assignment sequence per connection generation; `capacity` carries `seenSeq`; the leader subtracts every assignment above it. |
| R1-15 | Mutable image reference (not fixed) | B83: the run's manifest of resolved digests (image, fixture images, prepare images) is in B74's fingerprint, carried in `assign` and bound to the execution; `stale` makes the leader resolve again; the answer path's window is stated and closed by digests in the project. |
| R1-20 | Reachability with a lost lease (not fixed) | B95: protection ends only with the agent's release, its reconciling hello or the admin's `forgetAgent`; the bound may be exceeded meanwhile, counted. |
| R1-29 | First instruction bound (not fixed) | B87, B99: `started.at` is the runner's acknowledgement of exec; the target is defined there; no bound on the first instruction is claimed. |
| 1 | BLOCKER: indirect credentials; W9d before W10a | B96 as R1-1; plan: W9d depends on W10a, so no merge lets fixtures reach a sandbox without the namespaces. |
| 2 | BLOCKER: a fixture or prepare image's tag moves | B83: their resolved digests are in the manifest and B74's fingerprint; the execution runs exactly those digests. |
| 3 | SIGSTOP agent; delayed frames | B85, B95 as R1-4 and R1-20; mutation `forgetAgent` in the API. |
| 4 | Asynchronous database failover | B81: version 1's prerequisite (no lost acknowledged commit; restore procedure with agents stopped first), in docs/deployment.md by W8b; B86: a run held at hello that the record does not show `running` under that fence and session is stopped and reported (`agent.unknown_run`). |
| 5 | Capacity against an assignment in flight | B84 as R1-9. |
| 6 | Moved tag with a delayed `pool` frame | B83 as R1-15. |
| 7 | Credentials of k1 after a rebuild with k2 | B87: the fixtures' coordinates travel in the trusted `job` frame and the runner sets them for the command; B90: none in the container's environment; B20's row says so. |
| 8 | Reconnect arithmetic | B82, B85: a dial abandoned after 2 s without `welcome`, one at least every second; a leader ready within 20 s of its end completes the reconnection by end + 23 s against a self-fence at end + 25 s or later. |
| 9 | `HEAD=C` against `.git` with P(T)'s objects | B92: `HEAD` at P(T) on every path, as pull request #11 now records it; W9a tests parented pushes on the cold and the snapshot-base path. |
| 10 | First instruction | As R1-29. |
| 11 | B2 against B91 | B2's row says what B91 says. |
| Note | The epoch check could stay on existing transitions | Dropped by ruling: no former leader can live beside a leader in version 1 (B81's argument); the forbidden copy is the stated limit, W16 revisits it. |

## Review findings (Opus, round 3, read at `0ff1121`)

| # | Finding | Change or refutation |
|---|---------|----------------------|
| 1 | MAJOR: `BUILDER_CACHE_TEST_NAMESPACE` in the container's environment (a ready sandbox is created at the base's key) | B87, B90, B95: it travels in the `job` frame beside the fixture coordinates; B90 states that nothing in the container's environment derives from the run, its tree, fixtures or manifest (`BUILDER_CACHE_NAMESPACE` is the sandbox's image digest, fixed at creation and matched by the manifest); W9d's test claims a ready sandbox of another key. |
| 2 | MAJOR: `cgroup.procs` shows pids of the reader's namespace | B88: the agent keeps its own pid namespace and counts entries: exactly one, read while the runner's connection is open; argued why that entry is PID 1 (one pid namespace, `kill(-1)`, reaping, no exec, a dead runner ends the container); proof 3 reads from inside the agent's container. |
| 3 | MINOR: fixtures' state from a late die event | B88: each fixture's `cgroup.procs` and `oom_kill` read in the same step. |
| 4 | MINOR: resume after a pause | B81: the hub is rebuilt from the record as at a start, unaccepted `running` runs delivered again, in-flight writes kept and retried. |
| 5 | MINOR: `forgetAgent` against a connected agent | B85: refused while connected; the forgotten session is recorded and reconciled at its later hello. |

## Review findings (Codex, round 3, read at `cc83e5f`)

| # | Finding | Change or refutation |
|---|---------|----------------------|
| R1-15 | Mutable image reference (refuted, accepted) | Unchanged: B83 states the window, digests in the project close it. |
| 1 | BLOCKER: an over-long `ok` line under `-cover` filed as shared | B96: no length limit; the program tracks the first bytes of the current and the previous line while it spools and applies Go's own check (the line the final line break ends begins with `ok  \t`) whatever its length; compiled objects stay shared; the guard test runs the sequence K2/A, K1/B, K2/B with `-cover` and an over-long line. |
| 2 | A statement of a dead server commits after the takeover | B81: every session carries its installation and process in `application_name`; the new leader raises the epoch, ends every session of its installation that is not its own process's with `pg_terminate_backend(pid, 5000)` and checks none remains before it reconciles (else it does not lead); after Opus round 4 the resume path drains nothing. |
| 3 | A `stale` answer lost with the socket | B83: the rejection is remembered per {run, fence}, sent again on the duplicate `assign`, retired by a higher fence. |
| 4 | A hello ends the store's protection | B85, B95: protection per sandbox until its `released` (sent for every removal, a start's leftovers included) or `forgetAgent`; a hello only reconciles which sandboxes exist. |
| 5 | One anonymous entry and an open socket do not prove PID 1 | B87, B88: after the reads the agent sends `probe {nonce}` and decides only on the runner's echo (alive after the reads, so the one entry was PID 1); no echo within 1 s: the slow path; an exec fallback expects two entries. |
| 6 | The uid-999 fallback cannot signal the job | B87: the fallback is uid 0 with only CAP_KILL, CAP_SETUID, CAP_SETGID for the runner, the job as uid 1000 with empty capability sets, SETUID and SETGID dropped after the start; B90's `--user` then 0:0; tested for termination and resistance; only if proof 2 fails. |
| 7 | Proof 8's fallback with hard links | Independent copies or reflinks, verified by an in-place write (proof 8). |
| 8 | Done-when 2 with `cacheWriter` against W5b before W9b | Done-when 2 uses the `clean` writer of W5b. |

## Review findings (Opus, round 4, read at `88d0db7`)

| # | Finding | Change or refutation |
|---|---------|----------------------|
| 1 | MAJOR: the drain ends the new leader's own sessions (they carry the previous epoch or none): a loop | B81: sessions named by installation and process, `builder:<installation id>:<process id>` (57 bytes, within PostgreSQL's 63); after Codex round 4 the drain excludes the lock session by its backend pid and runs at takeover and resume alike; direct connections are a stated prerequisite (a pooler shares sessions, renames `application_name` and breaks the session advisory lock). |

## Review findings (Codex, round 4, read at `abc8c76`)

| # | Finding | Change or refutation |
|---|---------|----------------------|
| 1 | MAJOR: a coverage profile can decide a verdict and was shared | B96: a closed list of the four entries `saveOutput` stores per test id, with their source lines in Go 1.26.11 (input log, output, coverage profile beginning `mode: `, empty sentinel); all four go to the fixture-key namespace; the guard test covers the coverage sequence for both test ids. |
| 2 | MAJOR: an assignment in flight commits after the resume's reconciliation | B81: one drain for takeover and resume: the lock on a connection opened first, the pool discarded (resume) or not yet open (start), every session of the installation but the lock session ended by backend pid, checked, then the pool and the reconciliation; it cannot end its own lock, so it cannot loop. |

## To prove on Linux before the package starts

Each with its experiment and the fallback if it fails; none of these is stated as fact in the contracts beyond what the experiment confirms.

1. W8a, B87: `connect()` to a unix socket on a read-only bind mount and the host-side unlink (a container with `-v <dir>:/run/builder:ro`, `socat - UNIX-CONNECT:/run/builder/agent.sock` connects; after the unlink a second connect fails with ENOENT). Fallback: the agent dials the runner instead, over a socket the runner creates in a per-sandbox directory the agent alone can reach from outside.
2. W8a, B87: non-dumpable PID 1 under `--cap-drop ALL --user 1000:1000` (`strace -p 1`, `/proc/1/mem`, `/proc/1/environ` from a sibling fail with EPERM); every signal 1 to 64 from a sibling (`kill -<n> 1`) leaves the Go runner alive, SIGABRT, SIGQUIT, SIGSEGV, SIGBUS, SIGURG, SIGPROF and the real-time signals included, and a child started afterwards is still reaped with its status. Fallback: the split of B87 (container as uid 0 with only CAP_KILL, CAP_SETUID, CAP_SETGID; the job as uid 1000 with empty capability sets; the runner keeps CAP_KILL), tested for termination of the job and resistance to its signals.
3. W8f, B88: the cgroup's reads (host measurement of 160 runs on Docker 29.6.1 received: the runtime's `oom` event and `OOMKilled` held there, CI's Docker 28.0.4 missed 3 to 4 of 15 to 20, so the counter stays the rule; the die event is late, so the verdict does not wait for it). Still to prove, read from inside the agent's container (its own pid namespace, the host's `/sys/fs/cgroup` read-only): the sandbox's `cgroup.procs` holds exactly one entry right after the runner's kill and reap, two while a process lingers in uninterruptible sleep, on the systemd and cgroupfs drivers; the `probe` echo's time after the reads; a fixture's `cgroup.procs` and `memory.events` read the same way; the counter: containers under `--memory 16m` whose PID 1 waits and whose child or grandchild allocates past it, 50 times; `memory.events` `oom_kill`, read after the child ended through the host's `/sys/fs/cgroup` mounted read-only into another container, is above 0 every time (the runtime's event and `OOMKilled` noted beside it), kills in the first instants after the start included; the cgroup path from the container id under the systemd and the cgroupfs drivers. Fallback: the read through the Engine API's exec into the sandbox, made only after `exited`.
4. W8e, B80: Engine API call times against the CLI on the deployed daemon (create, start, inspect, kill, remove, network create, image inspect; an event's latency on an open stream). Fallback: none needed for correctness; the budget of the cold path is restated.
5. W9a, B92: apply time and equality on a 50 000-file tree for 1, 100 and 5 000 changed files with deletions and kind changes; `git status --porcelain` empty and `git diff --exit-code` passes without rehashing. Fallback: a larger `apply` budget, taken from the margin.
6. W9a, B92: content-derived times and Go's test cache: in two workspaces of the same tree, `go test ./...` in the second shows `(cached)` for a package that opens testdata; after a same-size change of a testdata file it runs again. Fallback: the times of B92 stay (they cost nothing); the cross-sandbox replay of tests that open files is then stated as lost.
7. W10a, B96: Go's test entries per fixture key, for every Go version a sandbox image carries: real `go test` twice through the program (same binary, changed fixture key: runs; equal key: replays; the URL read only in a child process: runs after a key change; a failing test then a pass: nothing replayed from the failure; `-count=1`, `-run` subsets and `-cover`: no replay across them; compile actions still hit). Fallback: the fixture key in every action's namespace for that toolchain's images.
8. W9c, B94: overlay volume of the local driver at `/cache/go-mod` as uid 1000 (reads of the lower layer, writes and a copy-up in the upper, the lower unchanged by checksum; mount time; a hard-linked lower; rootful, userns-remap, and rootless if the deployment uses it). Fallback: per-sandbox independent copies of the layer (reflinks, `cp --reflink=always`, on a file system that has them, else full copies) instead of overlay, at a preparation cost the pool absorbs, verified by an in-place write in a sandbox that leaves the published layer unchanged; never hard links, which would let a sandbox chmod and overwrite the published layer.
9. W10a, B96: `GOCACHEPROG` with `DiskPath` on a read-only mount (no write, chmod or utime on the store under `strace -e trace=file` for `go build`, `go vet`, `go test`); a `DiskPath` removed between answer and use is a miss for the go command; the program's command line is split into arguments. Fallback: hits copied into the session (no longer a path; B4 then holds for the agent's host only).
10. W10a, B95: a hard link from `<data>/agent/sandboxes/.../session` to `<data>/cache/store/...` inside the server's container (one bind mount) succeeds; across two bind mounts EXDEV. Fallback: the copy path B95 already names.
11. W8d gate, B99: the server's stages from receive-pack's end to the `assign` frame over 100 runs of an idle instance with W7's fine stages deployed (intake with the bounds, B74's lookup, the guarded move, NOTIFY, the frame). Fallback: the claim and apply on the `objects` hint (B99).
12. W9d, B93: PostgreSQL template on tmpfs with this repository's migrations: `CREATE DATABASE ... TEMPLATE` time with `FILE_COPY` and `WAL_LOG`; it fails while a session is on the template and succeeds once `prepare` exited; the minimal capabilities of the official image's entry point under `--cap-drop ALL`. Fallback: the fixture runs with the capabilities found, stated in the declaration's default.
13. W8b, B81: cut the leader's lock connection by a firewall drop: the database ends the session within about 20 s with the keepalive settings and `client_connection_check_interval` of B81; the leader pauses and keeps its agent sockets; after the cut is healed it takes the lock again and goes on with its epoch. Fallback: shorter keepalive values; none of this depends on the grace.
14. W9b, B99: launch with a ready sandbox for 1, 100 and 1 000 changed files, for 1 MiB and 20 MiB of changed bytes, with and without the `objects` hint. Fallback: B99's workload is narrowed to what holds.
15. W9a, B92: the cold fill's time for this repository's tree and a 50 000-file tree against M1's checkout. Fallback: projects without an origin keep it as their claim cost, stated.
16. W8f, B90: an image with a `HEALTHCHECK` that writes into `/workspace`, created with `--no-healthcheck`: the workspace stays unchanged while the sandbox is ready. Fallback: the agent removes the image's health check by overriding it with `NONE` explicitly.
17. W9d, B93: fixture readiness and memory: the official PostgreSQL, Redis and an S3-compatible image print their ready lines as declared (counts included) under `--cap-drop ALL`; the memory of a migrated template plus the run's copy on tmpfs for this repository's migrations, and under `FIXTURE_MEMORY_MEBIBYTES`. Fallback: the health event of the image, or a larger default memory.
18. W9c, B94: after a container's crash, uid 1000 removes an overlay's `work/` (the kernel leaves `work/work` owned by root with mode 000). Fallback: removal through a one-shot container of the builder image as root with only `CAP_DAC_OVERRIDE` and `CAP_FOWNER`, on that directory alone.
19. W9c, B88, B95: removing a local overlay volume leaves its upper and work directories on disk. Fallback: the agent creates the overlay volumes over directories it renames into place and keeps a hard-linked copy of the upper before the removal.
