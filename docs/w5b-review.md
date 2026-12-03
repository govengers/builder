# W5b contracts: review rounds

The proofs the contracts B110 to B116 rest on, and the findings of the review rounds of their pull request. This file lives only while the pull request is reviewed and is deleted in its last commit before the merge; the pull request's body keeps a copy.

## To prove on Linux before the package starts

Each with its experiment and the fallback if it fails.

1. W5b1, B111: the file size limit. `server limit-exec` with RLIMIT_FSIZE of 64 MiB running `git fetch` of a repository whose pack is 200 MiB: `index-pack` dies on SIGXFSZ, the fetch fails, no ref changed, no partial pack left as a valid one. Fallback: the fetch goes into a scratch repository on a file system of bounded size (a size-limited tmpfs), and the project's repository fetches from it by path.
2. W5b1, B110: `http.curloptResolve` in the image's git (2.37 or later): `git fetch` of `https://github.com/...` with the host pinned to a checked address verifies the certificate for the host name and connects only to that address (a second, different DNS answer is ignored). Fallback: a CONNECT proxy inside the server whose dialer applies the address rules, given to git as `http.proxy` on loopback.
3. W5b1, B110: `http.followRedirects=false` against this repository's canonical URL on GitHub: the fetch works; a non-canonical one (another case, `.git` missing) fails with a message the project's status shows. Fallback: none needed; the admin gives the canonical URL.
4. W5b1, B111: the image's git is built with sha1dc (`git version --build-options` shows a collision-detecting SHA-1), and both receive-pack and fetch refuse the published SHAttered pair. Fallback: a separate mirror repository (choice 1's rejected alternative).
5. W5b2, B114: the index's build time and memory for a history of 100 000 commits (`git rev-list --format=%T`) and its update for a push of 10 commits. Fallback: a lower `TRUST_MAXIMUM_COMMITS`.
6. W5b1, B111: `--prune` with the refspec `+refs/heads/*:refs/origin/heads/*` removes only refs under `refs/origin/heads/` that the origin no longer has, and never a run's, pin's or base's ref. Fallback: the deletions computed from the fetch's ref listing and applied by `update-ref --stdin` within `refs/origin/heads/`.
7. W5b1, B112: GitHub's delivery time for this repository's pushes (push to delivery, median and worst over 20 pushes), for the 10 s of "Done when" 1. Fallback: the bound in "Done when" is restated from the measurement.
