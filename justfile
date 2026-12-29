set shell := ["bash", "-euo", "pipefail", "-c"]

# builder's recipes, from the govengers service template (govengers/standards templates/service), with the UI's
# recipes (docs/ui.md).
# Tools are pinned in go.mod (TCH-002): go get -tool gotest.tools/gotestsum@v1.13.0 golang.org/x/vuln/cmd/govulncheck@v1.11.0
# github.com/sqlc-dev/sqlc/cmd/sqlc@v1.31.1 github.com/govengers/postgrestest/cmd/postgrestest@v0.1.0 github.com/oasdiff/oasdiff@v1.38.0

image := "ghcr.io/govengers/builder"
version := `git describe --tags --always --dirty 2>/dev/null || echo dev`
gotestsum := "go tool gotestsum"
# Go compiles without debug data (DWARF) in every recipe: it is a fifth of the build cache, go test leaves it out of its
# binaries anyway, and failures, panics and races name file and line without it. For a debugger, build outside of just
export GOFLAGS := trim(env("GOFLAGS", "") + " -gcflags=all=-dwarf=false")
# One PostgreSQL for the whole run, at an address stable per checkout (TST-016, TST-019)
# The launcher, behind hack/postgrestest.sh: it makes the tmpfs target of the sandbox image's link first (B70, B90)
postgrestest := "hack/postgrestest.sh"
coverage_threshold := "80"
coverage_excluded := "/cmd/|/internal/repository/internal/sqlc/|/internal/testdatabase/|/internal/testapplication/|/internal/testissuer/|/internal/testprocess/|/internal/runner/runnertest/|/test/|/pkg/"
# Per-test budget: a test over it is reported with a warning, never failed (TST-017)
test_budget := "5s"
e2e_inputs := "test/e2e hack/e2e-suite.sh"
# The end-to-end server counts what the suite covers of it; part-takeover, whose figure nothing reads, builds without,
# set by the environment so that the recipes its build starts see it too
e2e_cover := env("E2E_COVER", "-cover")
# The browser journeys (TST-020): the specs, the Go programs the journeys execute (the server and every program the
# harness runs; the record's key fingerprints them), the workers and the selected run's global timeout
browser_specs := "ui/e2e"
browser_programs := "./cmd/builder ./test/scratchdb ./test/fakedocker ./test/fakeagent ./test/fakeissuer github.com/govengers/postgrestest/cmd/postgrestest"
browser_binaries := "./cmd/server " + browser_programs
browser_workers := "2"
browser_budget_ms := "180000"
# Paths whose change needs no journey beyond @smoke. Only Go code and embedded files, which the binaries fingerprint,
# and files no journey process reads: the record's key leaves them out, except a path a spec claims (TST-020)
browser_unaffected := "cmd internal pkg test docs docker .github sqlc.yaml openapi.yaml README.md"
# Generated files, committed; generate-check fails when they differ from what generate writes (TCH-003)
generated := "internal/repository/internal/sqlc pkg/apiclient pkg/command openapi.yaml ui/src/api deploy/kubernetes/overlays/example-server/database-probe.yaml"

default:
    @just --list

# Regenerate the sqlc code and the API clients (pkg/apiclient, pkg/command, ui/src/api, openapi.yaml) from the livewire registry
generate:
    go tool sqlc generate
    go run ./cmd/generate

# The packages of the generated Go files
generated_packages := "./internal/repository/internal/sqlc ./pkg/apiclient ./pkg/command"

# Fail when a generated file is not what generate writes, changed or new (TCH-003, DAT-016)
generate-check: generate
    git diff --exit-code -- {{generated}}
    test -z "$(git status --porcelain -- {{generated}})"

# golangci-lint takes one lock per user (golangci-lint.lock in the temporary directory, whatever
# the cache directory), so a second checkout's lint at the same time failed with "parallel
# golangci-lint is running": --allow-serial-runners waits for that lock instead.
# The linter runs go vet's analyzers itself (govet), on test files and with the tag e2e too, but reports nothing in
# generated code: only the packages that hold some are vetted here (test/recipes), and what other tags build.
# Vet and lint with the govengers baseline (.golangci.yml, copied from govengers/standards)
lint: lint-vet lint-golangci

# The two halves of `lint`, apart so that part-rest-beside runs them side by side
lint-vet: sandbox-versions
    go vet {{generated_packages}}
    go vet -tags docker ./test/docker/...
    go vet -tags kubernetes ./test/kubernetes/...
    go vet -tags outage ./internal/service/...
    go vet -tags outputsheap ./internal/agent/execute/...

lint-golangci:
    golangci-lint run --allow-serial-runners ./...

# The PostgreSQL the sandbox image bakes in belongs to the postgrestest of go.mod: a bump of one without
# the other would make every run download and unpack PostgreSQL again (design B73). The Go minor version of
# both Dockerfiles' bases is go.mod's (the sandbox's Debian and the server's Alpine image)
sandbox-versions:
    #!/usr/bin/env bash
    set -euo pipefail
    module="$(go list -m -f '{{{{.Version}}' github.com/govengers/postgrestest)"
    image="$(sed -n 's/^ARG POSTGRESTEST_VERSION=//p' docker/sandbox.Dockerfile)"
    if [ "$module" != "$image" ]; then
        echo "docker/sandbox.Dockerfile bakes postgrestest $image, go.mod requires $module: set POSTGRESTEST_VERSION=$module" >&2
        exit 1
    fi
    promtool="$(sed -n 's/^version=//p' hack/promtool.sh)"
    baked="$(sed -n 's#^FROM prom/prometheus:v\([0-9.]*\).*#\1#p' docker/sandbox.Dockerfile)"
    if [ "$promtool" != "$baked" ]; then
        echo "docker/sandbox.Dockerfile bakes promtool ${baked:-none}, hack/promtool.sh pins $promtool: set its version and hack/promtool.sha256" >&2
        exit 1
    fi
    go_minor="$(awk '/^go / { split($2, parts, "."); print parts[1] "." parts[2] }' go.mod)"
    for dockerfile in docker/sandbox.Dockerfile docker/server.Dockerfile; do
        base="$(sed -n 's#^FROM .*golang:\([0-9]*\.[0-9]*\).*#\1#p' "$dockerfile")"
        if [ "$base" != "$go_minor" ]; then
            echo "$dockerfile builds with Go ${base:-none}, go.mod says $go_minor" >&2
            exit 1
        fi
    done

# Migrations and queries, offline: squawk, sqlc generate, build (DAT-006, DAT-016)
db-lint:
    bunx squawk-cli@2.66.0 --pg-version 18 --assume-in-transaction internal/database/migrations/*.sql
    go tool sqlc generate
    go build ./...

# Migrations, then sqlc vet against the migrated schema (DAT-016). The launcher starts a throwaway PostgreSQL for
# this recipe alone (unset POSTGRESTEST_URL: a long-lived test server must not get the schema), so the migrations
# go into its maintenance database
db-check: db-lint
    env -u POSTGRESTEST_URL {{postgrestest}} bash -c 'DATABASE_URL="$POSTGRESTEST_URL" go run ./cmd/migrate && SQLC_DATABASE_URL="$POSTGRESTEST_URL" go tool sqlc vet'

# Fail on a breaking change of the OpenAPI document since the branch left base, a git ref (default: the pull
# request's base branch in CI, otherwise origin/main); a missing ref fails, a base without the document passes
openapi-check base="":
    #!/usr/bin/env bash
    set -euo pipefail
    base="{{base}}"
    base="${base:-origin/${BASE_REF:-main}}"
    if ! git rev-parse --quiet --verify "$base^{commit}" > /dev/null; then
        echo "openapi-check: $base is not a commit" >&2
        exit 1
    fi
    # the merge base: what main gained after the branch left it is not a change of the branch
    fork="$(git merge-base "$base" HEAD)"
    if ! git cat-file -e "$fork:openapi.yaml" 2>/dev/null; then
        echo "openapi-check: $base had no openapi.yaml when the branch left it"
        exit 0
    fi
    mkdir -p sandbox
    git show "$fork:openapi.yaml" > sandbox/openapi-base.yaml
    go tool oasdiff breaking sandbox/openapi-base.yaml openapi.yaml --fail-on ERR --err-ignore openapi-breaking.ignore

# Unit tests of changed and affected packages on one PostgreSQL; the Go test cache replays the rest (TST-014, TST-016).
# Fails below the coverage threshold (TST-010); reports the slowest tests and those over the budget (TST-017)
test *flags:
    mkdir -p sandbox
    {{postgrestest}} {{gotestsum}} --format testname --jsonfile sandbox/unit.json -- -race -coverprofile=sandbox/unit.raw.cover {{flags}} ./...
    grep -v -E '{{coverage_excluded}}' sandbox/unit.raw.cover > sandbox/unit.cover
    go tool cover -func=sandbox/unit.cover > sandbox/unit.func
    awk -v threshold={{coverage_threshold}} '/^total:/ { found = 1; sub("%", "", $3); print "coverage " $3 "%"; if ($3 + 0 < threshold) { print "coverage is below " threshold "%"; exit 1 } } END { if (!found) { print "no coverage total"; exit 1 } }' sandbox/unit.func
    "{{just_executable()}}" test-budget sandbox/unit.json

# In GitHub Actions also a table in the job summary and a warning annotation per test over the budget. A slow test
# never fails the run: the hot path cap is the one time limit (TST-018).
# Report the ten slowest tests of the go test JSON and every test over the budget, cached ones too (TST-017)
test-budget report:
    #!/usr/bin/env bash
    set -euo pipefail
    slowest="$({{gotestsum}} tool slowest --jsonfile {{report}} --threshold 1ms --num 10)"
    slow="$({{gotestsum}} tool slowest --jsonfile {{report}} --threshold {{test_budget}})"
    printf 'slowest tests in %s:\n%s\n' "{{report}}" "${slowest:-none over 1ms}"
    if [ -n "$slow" ]; then
        printf 'tests over the %s budget (TST-017), a warning, not a failure:\n%s\n' "{{test_budget}}" "$slow"
        if [ "${GITHUB_ACTIONS:-}" = true ]; then
            while read -r package test elapsed; do
                echo "::warning title=TST-017 slow test::$package $test took $elapsed, over the {{test_budget}} budget"
            done <<< "$slow"
        fi
    fi
    if [ -n "${GITHUB_STEP_SUMMARY:-}" ] && [ -n "$slowest" ]; then
        {
            printf '### Slowest tests in %s (budget %s, TST-017)\n\n| Package | Test | Time |\n|---|---|---|\n' "{{report}}" "{{test_budget}}"
            while read -r package test elapsed; do printf '| `%s` | `%s` | %s |\n' "$package" "$test" "$elapsed"; done <<< "$slowest"
        } >> "$GITHUB_STEP_SUMMARY"
    fi

# Every unit test, uncached and shuffled: the nightly run and before a release (TST-014, TST-005)
test-all: (test "-count=1" "-shuffle=on")

# The parts of the project's own `check` recipe (hack/recipes.json, design B135), each a run of its own. Together
# with test-typescript they are what check-sandbox runs, `test` divided between the first two; vulncheck is a recipe of
# its own, and the coverage threshold stays with `test`, which sees the whole suite. test/recipes holds the division.
# internal/service, the longest package, divided among the part's shards by test name
part-service:
    mkdir -p sandbox
    {{postgrestest}} {{gotestsum}} --format testname --jsonfile sandbox/service.json --raw-command -- hack/shard-tests.sh ./internal/service -json -race
    "{{just_executable()}}" test-budget sandbox/service.json

# The tests of internal/service built once, for the shards of part-service-built (design B168). Without the symbols
# (-s -w), which go test leaves out by itself and go test -c does not
part-build:
    mkdir -p sandbox
    go test -c -race -ldflags="-s -w" -o sandbox/service.test ./internal/service

# How many tests of internal/service part-service-built runs at once: they mostly wait, for the database,
# a process or a time, and leave most of a sandbox's processors idle at one test a processor, go's own number
service_parallel := "16"

# part-service by the program the part `build` left, which is where the part that needs it finds it. The tree of such a
# part will hold only hack/service-inputs: a shard whose tests open another file of the repository is red, and the file is
# added there. part-service stays until the project's recipe on the server needs `build`
# GOGC=200: the test binary collects half as often. Over two alternating pairs of whole checks the service shards took
# 1124 instead of 1164 processor seconds (the test binary 422 instead of 451), with at most 2 GiB of memory a shard,
# 0.1 GiB more on average; the wall time of a check did not change
part-service-built binary="/opt/builder/inputs/build/sandbox/service.test":
    mkdir -p sandbox
    {{postgrestest}} {{gotestsum}} --format testname --jsonfile sandbox/service.json --raw-command -- env GOGC=200 hack/shard-tests.sh -binary "{{binary}}" -inputs hack/service-inputs ./internal/service -json -test.parallel={{service_parallel}}
    "{{just_executable()}}" test-budget sandbox/service.json

# Every other package's unit tests. `go test` starts the test binaries in the order of its arguments, so the
# packages whose tests take the longest come first, the longest first: the part ends with its last package, and
# one that starts late ends late. The list after them names these again, which `go test` takes once
slow_packages := "./internal/leadership ./internal/client/git ./internal/push ./internal/units ./internal/repository"

part-unit:
    mkdir -p sandbox
    {{postgrestest}} {{gotestsum}} --format testname --jsonfile sandbox/unit.json -- -race {{slow_packages}} $(go list ./... | grep -v -x "$(go list ./internal/service)")
    "{{just_executable()}}" test-budget sandbox/unit.json

part-takeover:
    E2E_COVER= "{{just_executable()}}" test-takeover

# golangci-lint on its own: it was the longest of what ran beside the end-to-end suite, and they took processors from
# each other
part-lint: lint-golangci

# The recipes of part-rest-beside that run side by side (hack/side-by-side.sh): none writes a file another one reads. The
# shortest first, since their output comes in this order.
side_by_side := "alerts-test lint-vet script-test test-e2e"

# generate-check and db-check write the generated files again, which every compiler reads: a part of their own, on a
# tree of its own, so that nothing beside them waits for them
part-generated: generate-check db-check

# The end-to-end suite beside lint and the short checks, on the generated files as committed, which part-generated
# holds to what `just generate` writes; each command with the time it began at, since their output comes only at each
# one's end
part-rest-beside:
    JUST_TIMESTAMP=true JUST="{{just_executable()}}" hack/side-by-side.sh {{side_by_side}}

# Both in one part, for a project whose recipe on the server does not have the part `generated` yet: it goes when the
# live recipe has it
part-rest: generate-check db-check part-lint part-rest-beside

# The database away for 60 s of wall time under a running run (build tag outage, design B81, plan W8b): a minute
# long, so not in `test`; run it before a change of internal/leadership or the pause is merged
test-outage *flags:
    {{postgrestest}} go test -tags outage -race -count=1 -run SixtySecondOutage {{flags}} ./internal/service/...

# The database's probe of the example overlay against a PostgreSQL of the example's image, in a container of it
test-database-probe runtime="docker":
    {{runtime}} run --rm --user 26 \
        -v "{{justfile_directory()}}/deploy/kubernetes/overlays/example-server:/probe" -v "{{justfile_directory()}}/hack:/hack" \
        "$(sed -n 's/^  imageName: \([^ ]*\).*/\1/p' deploy/kubernetes/overlays/example-server/database.yaml)" \
        bash /hack/database-probe_test.sh /probe/database-probe.sh

# The sandboxes on a real Docker daemon (build tag docker): verdicts, cancel, the restart reconciliation and the runner as
# PID 1 (B87); CI's Docker workflow runs it, or a Linux host with Docker before a change of internal/client/docker is merged
test-docker *flags:
    {{postgrestest}} go test -tags docker -race -count=1 {{flags}} ./test/docker/...

# The pod runtime on a real kubelet (build tag kubernetes, design B151): needs the cluster of hack/kind-cluster.yaml,
# its kubeconfig named by BUILDER_KIND_KUBECONFIG (skipped without) and /tmp/builder-kind, which the node mounts; CI's
# Kubernetes workflow runs it
test-kubernetes *flags:
    @test -n "${BUILDER_KIND_KUBECONFIG:-}" || { echo "BUILDER_KIND_KUBECONFIG names no kind cluster's kubeconfig: no test would run" >&2; exit 1; }
    go test -tags kubernetes -count=1 -timeout 30m {{flags}} ./test/kubernetes/...

# The server with standbys on the three nodes of hack/kind-cluster-standbys.yaml (design B160 to B164): what
# needs more than one node. BUILDER_KIND_KUBECONFIG names that cluster's kubeconfig.
test-kubernetes-standbys *flags:
    @test -n "${BUILDER_KIND_KUBECONFIG:-}" || { echo "BUILDER_KIND_KUBECONFIG names no kind cluster's kubeconfig: no test would run" >&2; exit 1; }
    BUILDER_KIND_STANDBYS=1 go test -tags kubernetes -count=1 -timeout 35m -run Standbys {{flags}} ./test/kubernetes/...

# The server, coverage-instrumented but in part-takeover, and the compiled suite, equal bytes for equal code in the same directory: their hash says whether
# the suite has anything new to test (TST-015). Without -trimpath, so they share the build cache with vet, lint and the tests.
# Every program is a recipe of its own, built beside the others (hack/side-by-side.sh), shortest first: a failed build of
# any fails this recipe once all have ended, its output in a block of its own, and no test starts. What an earlier run
# built goes first, so that no program of another tree can stand in for one that was not built
e2e-build:
    rm -rf sandbox/e2e-build
    mkdir -p sandbox/e2e-build
    JUST="{{just_executable()}}" hack/side-by-side.sh {{e2e_programs}}

e2e_programs := "_e2e-fakedocker _e2e-fakeengine _e2e-cli _e2e-suite-binary _e2e-server"

_e2e-server:
    go build {{e2e_cover}} -buildvcs=false -ldflags "-X main.version=e2e" -o sandbox/e2e-build/server ./cmd/server

_e2e-suite-binary:
    go test -c -tags e2e -buildvcs=false -o sandbox/e2e-build/ ./test/e2e/...

_e2e-fakedocker:
    go build -buildvcs=false -o sandbox/e2e-build/fakedocker ./test/fakedocker

_e2e-fakeengine:
    go build -buildvcs=false -o sandbox/e2e-build/fakeengine ./test/fakeengine

_e2e-cli:
    go build -buildvcs=false -o sandbox/e2e-build/builder ./cmd/builder

# The end-to-end suite against the built server, always and shuffled (TST-011, TST-005); the nightly run calls it
test-e2e-all *flags: e2e-build (_e2e-suite flags)

# The end-to-end suite against the server e2e-build built: test-e2e-all and test-e2e build once, then run it. flags
# are go test's test flags (-run, -skip, -parallel, ...), which hack/e2e-suite.sh gives to the test binary
_e2e-suite flags="" report="e2e":
    rm -rf sandbox/coverage && mkdir -p sandbox/coverage
    E2E_BINARY={{justfile_directory()}}/sandbox/e2e-build/server E2E_FAKEDOCKER={{justfile_directory()}}/sandbox/e2e-build/fakedocker E2E_CLI={{justfile_directory()}}/sandbox/e2e-build/builder E2E_FAKEENGINE={{justfile_directory()}}/sandbox/e2e-build/fakeengine GOCOVERDIR={{justfile_directory()}}/sandbox/coverage {{postgrestest}} {{gotestsum}} --format testname --jsonfile sandbox/{{report}}.json --raw-command -- hack/e2e-suite.sh {{justfile_directory()}}/sandbox/e2e-build/e2e.test {{flags}}
    if [ -n "{{e2e_cover}}" ]; then go tool covdata percent -i=sandbox/coverage; fi
    "{{just_executable()}}" test-budget sandbox/{{report}}.json

# The takeover cases of the end-to-end suite, servers with standbys mostly, wait out real timeouts: they are a part of
# their own, which test-e2e leaves out (test/recipes holds the division)
takeover_cases := "^TestTakeover"
# The cases spend their time waiting, so all run at once: the default, one per processor, queues them behind each other
takeover_parallel := "32"

test-takeover: e2e-build (_e2e-suite ("-run " + takeover_cases + " -parallel " + takeover_parallel) "takeover")

# The end-to-end suite without the takeover cases, skipped when server, suite and inputs equal a green run (TST-015); keeps sandbox/e2e.json for CI badges
test-e2e: e2e-build
    #!/usr/bin/env bash
    set -euo pipefail
    key=$({ find sandbox/e2e-build {{e2e_inputs}} -type f -print0 | sort -z | xargs -0 shasum -a 256; echo '{{takeover_cases}}'; } | shasum -a 256 | cut -c1-32)
    passed="sandbox/e2e-passed/$key"
    if [ -f "$passed/e2e.json" ]; then
        echo "e2e skipped: server, suite and inputs equal the green run $key"
        cp "$passed/e2e.json" sandbox/e2e.json
        exit 0
    fi
    "{{just_executable()}}" _e2e-suite "-skip {{takeover_cases}}"
    mkdir -p "$passed"
    cp sandbox/e2e.json "$passed/e2e.json"

# FULL=true (the nightly run) always scans: the vulnerability database changes without the code changing.
# Scan for known vulnerabilities in reachable code, skipped when go.mod, go.sum and Go equal a green scan's (TCH-008)
vulncheck:
    #!/usr/bin/env bash
    set -euo pipefail
    key=$( { shasum -a 256 go.mod go.sum; go env GOVERSION; } | shasum -a 256 | cut -c1-32)
    passed="sandbox/vulncheck-passed/$key"
    if [ "${FULL:-false}" != true ] && [ -f "$passed" ]; then
        echo "vulncheck skipped: go.mod, go.sum and the Go release equal the green scan $key"
        exit 0
    fi
    go tool govulncheck ./...
    mkdir -p sandbox/vulncheck-passed && touch "$passed"

# Build the server with the version from git (DEP-005)
build:
    go build -trimpath -ldflags "-s -w -X main.version={{version}}" -o sandbox/server ./cmd/server

# Build the image like CI does (DEP-002)
docker-build:
    docker build -f docker/server.Dockerfile --build-arg VERSION={{version}} -t {{image}}:{{version}} .

# ---- frontend (ui/) ----

# Backend and frontend for development: open the frontend's dev server, which proxies the API and login routes to the Go server (DEP-001)
dev: ui-install
    #!/usr/bin/env bash
    set -euo pipefail
    trap 'kill 0' EXIT
    go run ./cmd/server &
    cd ui && bun run dev

# The frontend's dependencies, as bun.lock pins them
ui-install:
    cd ui && bun install --frozen-lockfile

# The frontend's production build, which the server embeds (DEP-001)
ui-build: ui-install _ui-bundle

# The bundle of the journeys, without the type check, which test-typescript makes
_ui-e2e-bundle:
    cd ui && bunx vite build

_ui-e2e-programs:
    go build -buildvcs=false -ldflags "-X main.version=e2e" -o sandbox/ui-e2e/ {{browser_programs}}

# The production build on installed dependencies
_ui-bundle:
    cd ui && bun run build

# The frontend's type checks and unit tests, without the build: the edit loop
ui-check: ui-install _ui-checks

_ui-checks:
    cd ui && bunx vue-tsc --noEmit -p tsconfig.json
    cd ui && bun test src

# The frontend's type checks, unit tests and build; CI's TypeScript job (bun-version in ci.yml)
test-typescript: ui-check _ui-bundle

# Changed paths: the arguments, one each, or else git's: with BASE_SHA (CI) its diff against the checkout, without it
# the merge base with origin/${BASE_REF:-main} against the working tree plus untracked files. A spec selects itself and
# is selected by a path at or below one it claims (a `// covers: <path> ...` line, the path must exist); before any
# claim, a path the journeys run through, which is at or below a package the binaries of browser_binaries compile on
# this system (go list -deps, not a _test.go file or testdata), or go.mod and go.sum, selects all: a server change
# reaches every journey, and a claim adds, never narrows; a go list that fails selects all; any other path below
# browser_unaffected adds nothing; FULL=true, CI without BASE_SHA, a base that is not a commit of a full clone,
# or any other path: all.
# The browser journeys a change needs (TST-020): prints `all` or the --grep pattern `@smoke|<spec>\.spec\.ts|...`
[positional-arguments]
browser-select *paths:
    #!/usr/bin/env bash
    set -euo pipefail
    set -f # claims and paths are words, never globs
    specs_directory="{{browser_specs}}"
    every() { echo "browser-select: $1: every journey" >&2; echo all; exit 0; }
    specs=$(cd "$specs_directory" && find . -type f -name '*.spec.ts' | sed 's#^\./##' | LC_ALL=C sort)
    # one line per claim: the spec, a tab, the claimed path
    claims=""
    while IFS= read -r spec; do
        [ -n "$spec" ] || continue
        spec_claims=$(sed -n 's#^[[:space:]]*// covers:##p' "$specs_directory/$spec" | tr -d '\r')
        for claim in $spec_claims; do
            claim="${claim%/}"
            if [ ! -e "$claim" ]; then
                echo "browser-select: $specs_directory/$spec claims $claim, which does not exist" >&2
                exit 1
            fi
            claims+="$spec"$'\t'"$claim"$'\n'
        done
    done <<< "$specs"
    if [ "${FULL:-false}" = true ]; then every "FULL=true"; fi
    if [ "$#" -gt 0 ]; then
        changed=$(printf '%s\n' "$@")
    else
        shallow=$(git rev-parse --is-shallow-repository)
        [ "$shallow" = false ] || every "a shallow clone has no reliable base"
        if [ -n "${BASE_SHA:-}" ]; then
            git cat-file -e "$BASE_SHA^{commit}" 2> /dev/null || every "BASE_SHA $BASE_SHA is not a commit of this clone"
            # a direct comparison also sees a push that moved the branch back; --no-renames lists old and new path
            changed=$(git diff -z --name-only --no-renames "$BASE_SHA" | tr '\0' '\n')
        elif [ -n "${CI:-}" ]; then
            every "CI is set and BASE_SHA is empty"
        else
            base="origin/${BASE_REF:-main}"
            fork=$(git merge-base "$base" HEAD 2> /dev/null) || every "no merge base of HEAD with $base"
            changed=$(git diff -z --name-only --no-renames "$fork" | tr '\0' '\n')
            untracked=$(git ls-files -z --others --exclude-standard | tr '\0' '\n')
            changed+=$'\n'"$untracked"
        fi
    fi
    # the directories of this module's packages the journeys' binaries compile, read once a path needs them
    journey_packages=""
    journey_packages_read=false
    runs_through() {
        case "$1" in go.mod | go.sum) return 0 ;; *_test.go | testdata/* | */testdata/*) return 1 ;; esac
        if [ "$journey_packages_read" = false ]; then
            # a go list that fails selects every journey: no answer is no proof that the journeys are unaffected
            # defence in depth: whenever this fails, go list -deps fails too
            module=$(go list -m) || every "go list -m failed"
            listed=$(go list -deps -f '{{{{if .Module}}{{{{if eq .Module.Path "'"$module"'"}}{{{{.Dir}}{{{{end}}{{{{end}}' {{browser_binaries}}) || every "go list -deps of the journeys' binaries failed"
            journey_packages=$(sed -e "s#^$PWD/##" -e '/^$/d' <<< "$listed")
            [ -n "$journey_packages" ] || every "go list -deps named no package of the journeys' binaries"
            journey_packages_read=true
        fi
        while IFS= read -r directory; do
            case "$1" in "$directory"/*) return 0 ;; esac
        done <<< "$journey_packages"
        return 1
    }
    selected=""
    while IFS= read -r path; do
        path="${path#./}"
        [ -n "$path" ] || continue
        # first: a claim adds to the selection, never narrows it
        if runs_through "$path"; then every "$path goes into the journeys' binaries"; fi
        found=""
        spec="${path#"$specs_directory"/}"
        if [ "$spec" != "$path" ] && grep -qxF -- "$spec" <<< "$specs"; then found+="$spec"$'\n'; fi
        while IFS=$'\t' read -r spec claim; do
            [ -n "$claim" ] || continue
            case "$path" in "$claim" | "$claim"/*) found+="$spec"$'\n' ;; esac
        done <<< "$claims"
        if [ -n "$found" ]; then
            selected+="$found"
            continue
        fi
        for unaffected in {{browser_unaffected}}; do
            case "$path" in "$unaffected" | "$unaffected"/*) continue 2 ;; esac
        done
        every "$path is no spec, not claimed and not below browser_unaffected"
    done <<< "$changed"
    pattern=$(printf '%s' "$selected" | sed '/^$/d' | LC_ALL=C sort -u | sed 's/[][\.*^$()+?{}|]/\\&/g' | paste -s -d '|' -)
    echo "@smoke${pattern:+|$pattern}"

# Skipped when the binaries the journeys execute, every file they may read (path, content, executable bit, a symlink's
# target), Bun, the selection and SHARD equal a green run's (TST-015); FULL=true runs every journey and ignores the
# records; flags go to playwright test, and a run with flags neither reads nor writes a record. CI sets SHARD (1/2) and
# CI, which installs Chromium.
# The browser journeys the change needs (browser-select), in parallel, against the server with the frontend (TST-020)
[positional-arguments]
ui-e2e *flags: ui-install
    #!/usr/bin/env bash
    set -euo pipefail
    # equal code in the same directory gives equal bytes (TST-015); without -trimpath, to share the build cache. The
    # frontend and the other programs side by side, then the server, which embeds the frontend
    rm -rf sandbox/ui-e2e && mkdir -p sandbox/ui-e2e
    JUST="{{just_executable()}}" hack/side-by-side.sh _ui-e2e-bundle _ui-e2e-programs
    go build -buildvcs=false -ldflags "-X main.version=e2e" -o sandbox/ui-e2e/ ./cmd/server
    selection=$("{{just_executable()}}" browser-select)
    # the inputs: every path git tracks or does not ignore, outside browser_unaffected, and every path a spec claims even
    # below it (its change selects the spec; claims read as browser-select reads them, one trailing slash dropped)
    pathspec=(.)
    for path in {{browser_unaffected}}; do pathspec+=(":(exclude,literal)$path"); done
    claimed=$(find {{browser_specs}} -type f -name '*.spec.ts' -exec sed -n 's#^[[:space:]]*// covers:##p' {} + | tr -d '\r' | tr -s '[:blank:]' '\n' | sed 's#/$##')
    {
        git ls-files -z --cached --others --exclude-standard -- "${pathspec[@]}"
        if [ -n "$claimed" ]; then (set -f && git --literal-pathspecs ls-files -z --cached --others --exclude-standard -- $claimed); fi
    } | LC_ALL=C sort -zu > sandbox/ui-e2e-inputs
    # each part on its own, so a failing hash fails the recipe instead of shortening the key: the files by path and
    # content (./ so no name reads as an option or as standard input), their executable bit, every symlink's target
    binary_hashes=$(shasum -a 256 -- sandbox/ui-e2e/*)
    file_hashes=$(while IFS= read -r -d '' input; do if [ -f "$input" ]; then printf './%s\0' "$input"; fi; done < sandbox/ui-e2e-inputs | xargs -0 shasum -a 256 --)
    executables=$(while IFS= read -r -d '' input; do if [ -f "$input" ] && [ -x "$input" ]; then printf '%s\n' "$input"; fi; done < sandbox/ui-e2e-inputs)
    links=$(while IFS= read -r -d '' input; do if [ -L "$input" ]; then printf '%s -> %s\n' "$input" "$(readlink "./$input")"; fi; done < sandbox/ui-e2e-inputs)
    bun_version=$(bun --version)
    key=$(printf '%s\n' "$binary_hashes" "$file_hashes" "executable:" "$executables" "links:" "$links" "bun $bun_version" "selection $selection" "shard ${SHARD:-}" | shasum -a 256 | cut -c1-32)
    passed="sandbox/ui-e2e-passed/$key"
    if [ "$#" -eq 0 ] && [ "${FULL:-false}" != true ] && [ -f "$passed" ]; then
        echo "ui-e2e skipped: binaries, files, Bun, selection $selection and shard ${SHARD:-none} equal the green run $key"
        exit 0
    fi
    # an image that holds the browser already (docker/sandbox.Dockerfile, target browser; a run there is uid 1000 and
    # cannot install packages) must hold the lock file's; anywhere else CI installs it
    baked="${PLAYWRIGHT_BROWSERS_PATH:-}/playwright-version"
    if [ -f "$baked" ]; then
        locked=$(hack/playwright-version.sh)
        if [ "$(cat "$baked")" != "$locked" ]; then
            echo "ui-e2e: this image holds Playwright $(cat "$baked")'s Chromium, ui/bun.lock installs $locked: build the browser image again" >&2
            exit 1
        fi
    elif [ -n "${CI:-}" ]; then
        (cd ui && bunx playwright install --with-deps --only-shell chromium)
    fi
    timeout={{browser_budget_ms}}
    if [ "${FULL:-false}" = true ]; then timeout=600000; fi
    playwright=(--fully-parallel --workers={{browser_workers}} --global-timeout="$timeout")
    if [ "$selection" != all ]; then playwright+=(--grep "$selection"); fi
    if [ -n "${SHARD:-}" ]; then playwright+=(--shard="$SHARD"); fi
    echo "ui-e2e: playwright test ${playwright[*]} $*"
    binaries="$PWD/sandbox/ui-e2e"
    # the database starts from this directory, so that in the sandbox it lies on the tmpfs as the tests' does
    hack/postgrestest.sh --prepare-only "$PWD"
    E2E_SERVER="$binaries/server" E2E_SCRATCHDB="$binaries/scratchdb" E2E_FAKEDOCKER="$binaries/fakedocker" E2E_FAKEAGENT="$binaries/fakeagent" E2E_FAKEISSUER="$binaries/fakeissuer" E2E_BUILDER="$binaries/builder" \
        "$binaries/postgrestest" sh -c 'cd ui && exec bunx playwright test "$@"' playwright "${playwright[@]}" "$@"
    if [ "$#" -eq 0 ]; then mkdir -p sandbox/ui-e2e-passed && touch "$passed"; fi

# The check's part on the browser image: what test-typescript and ui-e2e-all run, after one install and side by side.
# The journeys' bundle is test-typescript's production build and _ui-checks makes its type check, each once
part-ui: ui-install
    JUST="{{just_executable()}}" hack/side-by-side.sh _ui-checks _ui-journeys

# Every journey on the dependencies part-ui installed: a second install beside _ui-checks would write what it reads
_ui-journeys:
    FULL=true "{{just_executable()}}" --no-deps ui-e2e

# Every browser journey, never skipped: the nightly run
[positional-arguments]
ui-e2e-all *flags:
    FULL=true "{{just_executable()}}" ui-e2e "$@"

# Each check is short, runs queue for the self-hosted runner pool, and every job takes a runner and a cache restore
# generate-check, db-check, openapi-check and script-test in one job, CI's recipe job (ci.yml `recipes`)
ci-checks: generate-check db-check openapi-check script-test alerts-test

# The alert rules fire and recover as deploy/prometheus/alerts_test.yml says
alerts-test:
    hack/promtool.sh test rules deploy/prometheus/alerts_test.yml

# The decisions of the CI scripts that need no network: hack/fetch-postgres.sh's Retry-After, try budget, modes, and hack/shard-tests.sh
script-test:
    hack/fetch-postgres_test.sh
    hack/postgrestest_test.sh
    hack/browser-select_test.sh
    hack/shard-tests_test.sh
    hack/side-by-side_test.sh
    hack/e2e-suite_test.sh

# Everything CI runs on a change, in one go
check: lint generate-check db-check openapi-check script-test alerts-test test test-e2e test-takeover test-typescript ui-e2e vulncheck

# What a builder sandbox judges (design B73): check without openapi-check, which compares with the base
# branch, while a run's workspace is a shallow repository of a snapshot without history (B67, B69), and without
# ui-e2e: the sandbox image has no browser, so the project's own check runs it as a part on the browser image
# (hack/recipes.json). test-typescript runs: Bun is in the image and its packages come through the mounted /cache/bun.
check-sandbox: lint generate-check db-check script-test alerts-test test test-e2e test-takeover test-typescript vulncheck

# Proof 5 of B99 with W9a's apply: a test binary for the deployed host (GOARCH its architecture),
# run there as internal/workspace/proof_test.go says
proof-apply arch="amd64":
    mkdir -p sandbox
    GOOS=linux GOARCH={{arch}} CGO_ENABLED=0 go test -c -tags proof -trimpath -buildvcs=false -o sandbox/proof-apply.test ./internal/workspace
    echo "built sandbox/proof-apply.test for linux/{{arch}}"
