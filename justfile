set shell := ["bash", "-euo", "pipefail", "-c"]

# builder's recipes, from the govengers service template (govengers/standards templates/service) without the frontend
# recipes and the browser_ variables: there is no UI in M1 (docs/plan.md W6 adds it).
# Tools are pinned in go.mod (TCH-002): go get -tool gotest.tools/gotestsum@v1.13.0 golang.org/x/vuln/cmd/govulncheck@v1.9.0
# github.com/sqlc-dev/sqlc/cmd/sqlc@v1.31.1 github.com/govengers/postgrestest/cmd/postgrestest@v0.1.0 github.com/oasdiff/oasdiff@v1.38.0

image := "ghcr.io/govengers/builder"
version := `git describe --tags --always --dirty 2>/dev/null || echo dev`
gotestsum := "go tool gotestsum"
# One PostgreSQL for the whole run, at an address stable per checkout (TST-016, TST-019)
postgrestest := "go tool postgrestest"
coverage_threshold := "80"
coverage_excluded := "/cmd/|/internal/repository/internal/sqlc/|/internal/testdatabase/|/internal/testapplication/|/internal/runner/runnertest/|/test/|/pkg/"
# Per-test budget: a test over it is reported with a warning, never failed (TST-017)
test_budget := "5s"
e2e_inputs := "test/e2e"
# Generated files, committed; generate-check fails when they differ from what generate writes (TCH-003)
generated := "internal/repository/internal/sqlc pkg/apiclient pkg/command openapi.yaml ui/src/api"

default:
    @just --list

# Regenerate the sqlc code and the API clients (pkg/apiclient, pkg/command, openapi.yaml) from the livewire registry
generate:
    go tool sqlc generate
    go run ./cmd/generate

# Fail when a generated file is not what generate writes, changed or new (TCH-003, DAT-016)
generate-check: generate
    git diff --exit-code -- {{generated}}
    test -z "$(git status --porcelain -- {{generated}})"

# golangci-lint takes one lock per user (golangci-lint.lock in the temporary directory, whatever
# the cache directory), so a second checkout's lint at the same time failed with "parallel
# golangci-lint is running": --allow-serial-runners waits for that lock instead.
# Vet and lint with the govengers baseline (.golangci.yml, copied from govengers/standards)
lint: sandbox-versions
    go vet ./...
    go vet -tags e2e ./test/e2e/...
    go vet -tags docker ./test/docker/...
    go vet -tags outage ./internal/service/...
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

# The database away for 60 s of wall time under a running run (build tag outage, design B81, plan W8b): a minute
# long, so not in `test`; run it before a change of internal/leadership or the pause is merged
test-outage *flags:
    {{postgrestest}} go test -tags outage -race -count=1 -run SixtySecondOutage {{flags}} ./internal/service/...

# The sandboxes on a real Docker daemon (build tag docker): verdicts, cancel, the restart reconciliation and the runner as
# PID 1 (B87); CI's Docker workflow runs it, or a Linux host with Docker before a change of internal/client/docker is merged
test-docker *flags:
    {{postgrestest}} go test -tags docker -race -count=1 {{flags}} ./test/docker/...

# Reproducible, coverage-instrumented server and compiled suite: their hash says whether the suite has anything new to test (TST-015)
e2e-build:
    mkdir -p sandbox/e2e-build
    go build -cover -trimpath -buildvcs=false -ldflags "-X main.version=e2e" -o sandbox/e2e-build/server ./cmd/server
    go test -c -tags e2e -trimpath -buildvcs=false -o sandbox/e2e-build/ ./test/e2e/...
    go build -trimpath -buildvcs=false -o sandbox/e2e-build/fakedocker ./test/fakedocker
    go build -trimpath -buildvcs=false -o sandbox/e2e-build/builder ./cmd/builder

# The end-to-end suite against the built server, always and shuffled (TST-011, TST-005); the nightly run calls it
test-e2e-all *flags: e2e-build
    rm -rf sandbox/coverage && mkdir -p sandbox/coverage
    E2E_BINARY={{justfile_directory()}}/sandbox/e2e-build/server E2E_FAKEDOCKER={{justfile_directory()}}/sandbox/e2e-build/fakedocker E2E_CLI={{justfile_directory()}}/sandbox/e2e-build/builder GOCOVERDIR={{justfile_directory()}}/sandbox/coverage {{postgrestest}} {{gotestsum}} --format testname --jsonfile sandbox/e2e.json -- -tags e2e -trimpath -buildvcs=false -count=1 -shuffle=on {{flags}} ./test/e2e/...
    go tool covdata percent -i=sandbox/coverage
    "{{just_executable()}}" test-budget sandbox/e2e.json

# The end-to-end suite, skipped when server, suite and inputs equal a green run (TST-015); keeps sandbox/e2e.json for CI badges
test-e2e: e2e-build
    #!/usr/bin/env bash
    set -euo pipefail
    key=$(find sandbox/e2e-build {{e2e_inputs}} -type f -print0 | sort -z | xargs -0 shasum -a 256 | shasum -a 256 | cut -c1-32)
    passed="sandbox/e2e-passed/$key"
    if [ -f "$passed/e2e.json" ]; then
        echo "e2e skipped: server, suite and inputs equal the green run $key"
        cp "$passed/e2e.json" sandbox/e2e.json
        exit 0
    fi
    "{{just_executable()}}" test-e2e-all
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

# Each check is short, runs queue for the self-hosted runner pool, and every job takes a runner and a cache restore
# generate-check, db-check, openapi-check and script-test in one job, CI's recipe job (ci.yml `recipes`)
ci-checks: generate-check db-check openapi-check script-test

# The decisions of the CI scripts that need no network: hack/fetch-postgres.sh's Retry-After, try budget, modes
script-test:
    hack/fetch-postgres_test.sh

# Everything CI runs on a change, in one go
check: lint generate-check db-check openapi-check script-test test test-e2e vulncheck

# What a builder sandbox judges (design B73): check without openapi-check, which compares with the base
# branch, while a run's workspace is a shallow repository of a snapshot without history (B67, B69)
check-sandbox: lint generate-check db-check script-test test test-e2e vulncheck
