#!/usr/bin/env bash
# Tests of `just browser-select` (TST-020): a path compiled into the journeys' binaries, go.mod
# among them, selects every journey, since a server change reaches the journeys; a test file,
# testdata, a package the binaries do not compile, the docs and the e2e suite select the smoke
# journeys only; a spec selects itself, and a path a spec claims selects that spec, compiled or not.
# Run by `just script-test` from the repository's root.
set -euo pipefail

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
expect test/fakeagent/main.go '@smoke|fleet\.spec\.ts' # a claim is matched first: its spec alone
expect go.mod all
expect internal/service/run_test.go @smoke
expect test/runnerjob/main.go @smoke # a program of its own, compiled into no journey's binary on any system
expect docs/design.md @smoke
expect test/e2e/main_test.go @smoke
expect ui/e2e/fleet.spec.ts '@smoke|fleet\.spec\.ts'

if [ "$failures" -gt 0 ]; then
    exit 1
fi
echo "browser-select: ok"
