# W5b contracts: review rounds

The proofs the contracts B110 to B116 rest on, and the findings of the review rounds of their pull request. This file lives only while the pull request is reviewed and is deleted in its last commit before the merge; the pull request's body keeps a copy.

## To prove on Linux before the package starts

Each with its experiment and the fallback if it fails.

1. W5b1, B111: the scratch fetch's limits. `server limit-exec` with RLIMIT_FSIZE 64 MiB, RLIMIT_AS 512 MiB, RLIMIT_CPU 30 s, RLIMIT_NOFILE 1024 and the scratch configuration of B111 (reftable, `pack.threads=1`, the pack window and delta cache caps, `MALLOC_ARENA_MAX=2`) running the scratch fetch (`--atomic`, `fetch.unpackLimit=1`) of a repository whose pack is 200 MiB, of one whose small pack resolves into large blobs, of one with 50 objects of 100 MiB each, and of an origin advertising a million branches: each fails on its limit or at the count, the scratch directory's inode count stays bounded, the scratch directory is removed, the project's repository and its refs are unchanged; a commit whose tree names an object only the project's store holds, omitted from the pack, is rejected by the reachability check; `--negotiation-tip=refs/seed/*` keeps the other refs' ids out of the request (a packet trace); the import of the one pack (linked, pack before index) is seen by `git cat-file` at once. The positive case, with the production limits (RLIMIT_AS 4 GiB): a history of several GiB fetched into a scratch repository that borrows a project store of several GiB, on the deployed host's 32 cores, succeeds. Fallbacks: for the negative cases, the scratch directory on a file system of bounded size (a size-limited tmpfs); for the positive case, RLIMIT_AS raised to 16 GiB, and if a legitimate history still fails, RLIMIT_AS dropped and the server container's memory limit left to bound it.
2. W5b1, B110: `http.curloptResolve` in the image's git (2.37 or later): `git fetch` of `https://github.com/...` with the host pinned to a checked address verifies the certificate for the host name and connects only to that address. Fallback: a CONNECT proxy inside the server whose dialer applies `safehttp`'s policy, given to git as `http.proxy` on loopback.
3. W5b1, B110: `http.followRedirects=false` against this repository's canonical URL on GitHub: the fetch works; a non-canonical one fails with a message the status shows. Fallback: none needed; the admin gives the canonical URL.
4. W5b1, B111: the image's git (Alpine's 2.49) reports a collision-detecting SHA-1 in `git version --build-options` (the exact line the start check reads), receive-pack and fetch refuse the published SHAttered pair, and `git init --ref-format=reftable` works in it. Fallback: none; without it the server mirrors nothing and gives no trust (a prerequisite, not a fallback).
5. W5b2, B114: one streamed walk of 50 000 commits (`git rev-list --format=%T`) on this repository and on a large public history: time, the server's memory for 200 000 entries, and the update for a push of 10 commits. Fallback: lower caps; coverage beyond them reads `snapshot`.
6. W5b1, B111: the publication's transaction (`update-ref --stdin` with old values) moves, creates and deletes only refs under `refs/origin/heads/`, and fails whole when one old value changed. Fallback: none needed (git's documented transaction).
7. W5b1, B112: from a webhook delivery's arrival to the publication of a push of 1 to 10 commits to this repository, on the deployed host with no other fetch running and the interval elapsed, 20 pushes: median and worst, for "Done when" 1. Fallback: the bound in "Done when" is restated from the measurement, and the fetch's own time (negotiation, pack, validation, import) is what to shorten.

## Review findings (Opus, round 1, read at `9e8fc95`)

| # | Finding | Change or refutation |
|---|---------|----------------------|
| 1 | MAJOR: the trust index fails open during a rebuild and after a pattern's removal | B114: the rule "removals before the change, additions after it": a force push's or deletion's entries are dropped before the refs move, a removed or narrowed pattern's before the setting takes effect, fast-forward entries added after; one lock; a verified GitHub delivery with `forced: true` drops the branch's entries before its fetch starts; W5b2's test: a force push that removes a commit makes a run of that tree `snapshot` from the forced delivery on (else from the staging fetch's end). |
| 2 | MAJOR: the credential follows a changed `originUrl` | B110: sealed with the origin's scheme, host and port in its associated data and cleared by any change of them; the API answers `originCredential: {set: false, clearedAt, reason}`. |
| 3 | MAJOR: `fetch.unpackLimit` and non-atomic ref updates | B111: `fetch.unpackLimit=1`; after Codex 1 the atomic fetch goes into a scratch repository of its own (no staging namespace in the project's), counted there, published by one `update-ref --stdin` transaction with old values checked; proof 1 extended. |
| 4 | MINOR: no `waiting` to `finished` move; the waiting deadline cancels | B62 and B113: the guarded move for a run with `ref`, the deadline answers it by B113; B113 is one path with W8c's intake step (#19): request, `waiting`, resolve (fetch if missing), count, `queued` or `errored`. |
| 5 | MINOR: negotiation sends callers' snapshot ids | B111: `--negotiation-tip=refs/origin/heads/*`. |
| 6 | MINOR: cost and existence oracle of the webhook | B112: secrets in the leader's memory kept by the change feed, 401 for every authentication failure, 60 deliveries a minute per path before the body is read. |
| 7 | MINOR: executions from before W5b answer clean runs | B115: W5b2 raises B74's execution-policy version. |
| 8 | MINOR: pull requests' commits | B11 and B113: every branch is fetched, only protected ones give trust; a pull request's merge ref or a fork's head is not fetched in version 1 and is run as a snapshot; `docs/deployment.md` says so with W5b1. |
| Note | SSRF: name the policy | B110 names `safehttp`'s address policy with its list. |

## Review findings (Codex, round 1, read at `9e8fc95`)

| # | Finding | Change or refutation |
|---|---------|----------------------|
| 1 | MAJOR: fsck does not quarantine | B111: every fetch in a scratch repository of its own, validated completely there, then one controlled import; a rejected fetch leaves nothing in the shared store. |
| 2 | MAJOR: RLIMIT_FSIZE alone | B111: file size, address space, CPU time and descriptors through `limit-exec`, a wall-clock kill of the process group, a quota on the scratch directory; proof 1 extended. |
| 3 | MAJOR: non-atomic refs, count after publication | B111: `--atomic` into the scratch repository, names and count validated there, one `update-ref --stdin` transaction with old values. |
| 4 | MAJOR: repository configuration and `protocol.file` | B111: the scratch repository's configuration is written whole by the server (no include, `insteadOf` or helper; https only, maintenance off); every child gets a minimal environment; M1's builder changes. |
| 5 | MAJOR: the credential follows `originUrl` | B110: bound to the origin's scheme, host and port, cleared by a change, the API's answer stated. |
| 6 | MAJOR: a fetch of the old configuration publishes after a change | B110, B111, B114: the origin generation; a fetch publishes only under the generation it started with. |
| 7 | MAJOR: a running git process and leadership | B111: publication is the server's step; a surviving child writes only into its scratch directory; a pause kills the fetch's group and the resume fetches again; leftovers removed at start. |
| 8 | MAJOR: publication against the index | B114: one admission boundary for publication, index changes and lookups; the index carries the generation and its completeness; start, resume and a failed build read `snapshot` until rebuilt. |
| 9 | MAJOR: unsigned delivery headers | B112: the kind from the signed payload's shape, GitHub's deduplication by the signed body's hash, bounded replay state; restart and rotation stated. |
| 10 | MAJOR: coalescing does not bound work | B112: one fetch per project, an interval between starts, one pending flag, a global bound in order. |
| 11 | MAJOR: lost deliveries and failed refreshes | B112: an owned failed fetch is retried 4 times, then stale with a gauge and an alert; a fetch at start and resume; the deployment docs name what a lost delivery needs. |
| 12 | MAJOR: the state machine and the pin | B113 with B62, B66, B75: `waiting_for` and the requested commit recorded, the pin when the object exists or after the import, recovery and expiry by the reason, one path with W8c's intake step. |
| 13 | MAJOR: an unchecked default head as pool base | B115: a base only after B92's count without a submodule; otherwise cold with the reason in the status. |
| 14 | MAJOR: the cache cutover | B115: generation-fenced: late interim promotions refused, ready sandboxes rebuilt, a generation deleted only unmounted, B74's version raised, W9c before W10a covered. |
| 15 | MAJOR: automatic maintenance | B111: `gc.auto=0`, `maintenance.auto=false` in the scratch repository; an import counts toward B75's consolidation; W17b's windows cover imports and builds. |
| 16 | MAJOR: unbounded walks | B114: a streamed walk per head capped at 50 000, 200 000 per project, one build at a time; coverage beyond reads `snapshot`; proof 5 restated. |
| 17 | MAJOR: the separate-repository fallback is no defence | B111: collision detection is a prerequisite checked at start; without it no mirror and no trust; the fallback is gone. |
| 18 | MAJOR: warm intent lost in a crash | B115: last warmed head per project and recipe recorded, idempotent requests by (project, head, recipe), reconciled at start and resume. |
| 19 | MINOR: environment of children | B111: a minimal environment for every child; B116 says who can read a fetch's credential. |
| 20 | MINOR: warm runs without a protected default branch | B110: `warmRecipes` only while the default branch matches a protected pattern. |
| 21 | MINOR: B98 | B98: never in `clean` before W5b; from W5b only a `clean` run's. |
| 22 | MINOR: dependencies | Plan: W5b1 depends on W8b, W5b2 on W5b1 and W8c's intake step; leadership, admission and cutover tests in the rows. |
| 23 | MINOR: what "Done when" 1 measures | "Done when" 1 measures delivery to publication with no fetch running and the interval elapsed; proof 7 measures that. |

## Review findings (Opus, round 2, read at `b4d5460`)

| # | Finding | Change or refutation |
|---|---------|----------------------|
| 1 | MAJOR: RLIMIT_AS 4 GiB against legitimate large mirrors | B111: `pack.threads=1`, `core.packedGitWindowSize=32m`, `core.packedGitLimit=256m`, `core.deltaBaseCacheLimit=96m`, `MALLOC_ARENA_MAX=2`; the row says the limit bounds reservations, not use; proof 1 gains the positive case with its fallback (16 GiB, then the container's memory limit). |
| 2 | MAJOR: one ref file per branch before the count | B111: the scratch repository is reftable; git 2.45 or later is a prerequisite checked at start (the image ships 2.49); proof 1 adds a million advertised branches. |
| 3 | MINOR: the borrowed objects as an oracle | B111: every object reachable from the new heads and not from the seeds must be in the new pack, else rejected; the reason stated. |
| 4 | MINOR: the lock on the hot path | B114: builds outside the lock into a new map; under it only the swap (generation unchanged), the removals and the lookup; a lookup never waits for a build. |
| 5 | MINOR: the rate limit before verification | B112: verify first; only failed authentications are limited, by path and source address; a verified delivery is never refused for rate. |
