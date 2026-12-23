#!/usr/bin/env bash
# Tests of `just browser-select` (TST-020): a path compiled into the journeys' binaries, go.mod
# among them, selects every journey, since a server change reaches the journeys; a test file,
# testdata, a package the binaries do not compile, the docs and the e2e suite select the smoke
# journeys only; a spec selects itself; a path a spec claims adds that spec, and a compiled one still selects every
# journey (a claim never narrows); a go list that fails selects every journey.
# Run by `just script-test` from the repository's root.
set -euo pipefail

# the nightly sets FULL=true for the whole job, which would select every journey for every path below
unset FULL

failures=0
expect() {
    local path="$1" want="$2" got
    got="$(just browser-select "$path" 2> /dev/null)"
    if [ "$got" != "$want" ]; then
        echo "FAIL $path: want '$want', got '$got'" >&2
        failures=$((failures + 1))
    fi
}

expect internal/service/run.go all
expect internal/controller/registry.go all
expect internal/database/migrations/00001_schema.sql all
expect cmd/server/main.go all
expect test/fakedocker/main.go all
expect test/fakeagent/main.go all # compiled (browser_binaries), so claimed by fleet.spec or not: all
expect internal/authentication/authentication.go all # claimed by session.spec, and compiled: a claim never narrows
expect ui/src/pages/Fleet/FleetPage.vue '@smoke|fleet\.spec\.ts' # claimed, not compiled: its spec
expect go.mod all
expect internal/service/run_test.go @smoke
expect test/runnerjob/main.go @smoke # a program of its own, compiled into no journey's binary on any system
expect docs/design.md @smoke
expect test/e2e/main_test.go @smoke
expect ui/e2e/fleet.spec.ts '@smoke|fleet\.spec\.ts'
FULL=true expect docs/design.md all

# a go list that fails selects every journey (fail closed), even for paths that alone select @smoke
expect_failing() {
    local name="$1" got
    shift
    got="$(env "$@" just browser-select docs/design.md internal/service/run.go 2> /dev/null || true)"
    if [ "$got" != all ]; then
        echo "FAIL go list failing ($name): want 'all', got '$got'" >&2
        failures=$((failures + 1))
    fi
}
# go list -m fails: a vendor mode without a vendor directory
expect_failing vendor GOFLAGS=-mod=vendor
scratch="$(mktemp -d)"
trap 'rm -rf "$scratch"' EXIT
# go list -deps fails: offline with an empty module cache
mkdir "$scratch/cache"
expect_failing offline GOPROXY=off GOFLAGS=-mod=mod GOMODCACHE="$scratch/cache"
# go list -deps succeeds and names no package: a go whose list -m is the real one and that lists nothing else
mkdir "$scratch/bin"
# shellcheck disable=SC2016 # $2 and $@ belong to the written script
printf '#!/bin/sh\nif [ "$2" = -m ]; then exec %q "$@"; fi\n' "$(command -v go)" > "$scratch/bin/go"
chmod +x "$scratch/bin/go"
expect_failing empty PATH="$scratch/bin:$PATH"

if [ "$failures" -gt 0 ]; then
    exit 1
fi
echo "browser-select: ok"
