# W5b contracts: review rounds

The proofs the contracts B110 to B116 rest on, and the findings of the review rounds of their pull request. This file lives only while the pull request is reviewed and is deleted in its last commit before the merge; the pull request's body keeps a copy.

## To prove on Linux before the package starts

Each with its experiment and the fallback if it fails.

1. W5b1, B111: the file size limit. `server limit-exec` with RLIMIT_FSIZE of 64 MiB running the staging fetch (`--atomic`, `fetch.unpackLimit=1`) of a repository whose pack is 200 MiB, and of one with 50 objects of 100 MiB each: `index-pack` dies on SIGXFSZ, the fetch fails, no staging ref and no ref of `refs/origin/heads/*` changed, no partial pack left as a valid one; `--negotiation-tip` keeps the other refs' ids out of the request (a packet trace). Fallback: the fetch goes into a scratch repository on a file system of bounded size (a size-limited tmpfs), and the project's repository fetches from it by path.
2. W5b1, B110: `http.curloptResolve` in the image's git (2.37 or later): `git fetch` of `https://github.com/...` with the host pinned to a checked address verifies the certificate for the host name and connects only to that address (a second, different DNS answer is ignored). Fallback: a CONNECT proxy inside the server whose dialer applies the address rules, given to git as `http.proxy` on loopback.
3. W5b1, B110: `http.followRedirects=false` against this repository's canonical URL on GitHub: the fetch works; a non-canonical one (another case, `.git` missing) fails with a message the project's status shows. Fallback: none needed; the admin gives the canonical URL.
4. W5b1, B111: the image's git is built with sha1dc (`git version --build-options` shows a collision-detecting SHA-1), and both receive-pack and fetch refuse the published SHAttered pair. Fallback: a separate mirror repository (choice 1's rejected alternative).
5. W5b2, B114: the index's build time and memory for a history of 100 000 commits (`git rev-list --format=%T`) and its update for a push of 10 commits. Fallback: a lower `TRUST_MAXIMUM_COMMITS`.
6. W5b1, B111: `--prune` with the refspec `+refs/heads/*:refs/origin/heads/*` removes only refs under `refs/origin/heads/` that the origin no longer has, and never a run's, pin's or base's ref. Fallback: the deletions computed from the fetch's ref listing and applied by `update-ref --stdin` within `refs/origin/heads/`.
7. W5b1, B112: GitHub's delivery time for this repository's pushes (push to delivery, median and worst over 20 pushes), for the 10 s of "Done when" 1. Fallback: the bound in "Done when" is restated from the measurement.

## Review findings (Opus, round 1, read at `9e8fc95`)

| # | Finding | Change or refutation |
|---|---------|----------------------|
| 1 | MAJOR: the trust index fails open during a rebuild and after a pattern's removal | B114: the rule "removals before the change, additions after it": a force push's or deletion's entries are dropped before the refs move, a removed or narrowed pattern's before the setting takes effect, fast-forward entries added after; one lock; a verified GitHub delivery with `forced: true` drops the branch's entries before its fetch starts; W5b2's test: a force push that removes a commit makes a run of that tree `snapshot` from the forced delivery on (else from the staging fetch's end). |
| 2 | MAJOR: the credential follows a changed `originUrl` | B110: sealed with the origin's scheme, host and port in its associated data and cleared by any change of them; the API answers `originCredential: {set: false, clearedAt, reason}`. |
| 3 | MAJOR: `fetch.unpackLimit` and non-atomic ref updates | B111: `fetch.unpackLimit=1`; an atomic fetch into a staging namespace per fetch, counted there, moved by one `update-ref --stdin` transaction with old values checked; staging deleted on failure; proof 1 extended. |
| 4 | MINOR: no `waiting` to `finished` move; the waiting deadline cancels | B62 and B113: the guarded move for a run with `ref`, the deadline answers it by B113; B113 is one path with W8c's intake step (#19): request, `waiting`, resolve (fetch if missing), count, `queued` or `errored`. |
| 5 | MINOR: negotiation sends callers' snapshot ids | B111: `--negotiation-tip=refs/origin/heads/*`. |
| 6 | MINOR: cost and existence oracle of the webhook | B112: secrets in the leader's memory kept by the change feed, 401 for every authentication failure, 60 deliveries a minute per path before the body is read. |
| 7 | MINOR: executions from before W5b answer clean runs | B115: W5b2 raises B74's execution-policy version. |
| 8 | MINOR: pull requests' commits | B11 and B113: every branch is fetched, only protected ones give trust; a pull request's merge ref or a fork's head is not fetched in version 1 and is run as a snapshot; `docs/deployment.md` says so with W5b1. |
| Note | SSRF: name the policy | B110 names `safehttp`'s address policy with its list. |
