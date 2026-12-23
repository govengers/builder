#!/usr/bin/env bash
# Runs this repository's `just check-sandbox` in builder-sandbox:ci under a run's conditions (design B70):
# a fresh workspace that is a snapshot without history (B67, B69), the caches under $RUN/cache, the sandbox's
# flags and environment, and an init as PID 1, which collects orphans as builder's runner does in a run (B87).
# Used by .github/workflows/sandbox.yml; $1 names the run in the times table.
set -euo pipefail

name="$1"
workspace="$RUN/workspace-$name"
mkdir -p "$workspace"
git archive HEAD | tar -x -C "$workspace"
git -C "$workspace" init -q -b main
git -C "$workspace" add -A
GIT_AUTHOR_NAME=builder GIT_AUTHOR_EMAIL=builder@example.com GIT_AUTHOR_DATE=2000-01-01T00:00:00Z \
    GIT_COMMITTER_NAME=builder GIT_COMMITTER_EMAIL=builder@example.com GIT_COMMITTER_DATE=2000-01-01T00:00:00Z \
    git -C "$workspace" commit -q -m snapshot
sudo chown -R 1000:1000 "$workspace"

start=$(date +%s)
status=0
docker run --rm --init --user 1000:1000 --cap-drop ALL --security-opt no-new-privileges \
    --pids-limit 4096 --cpus "$(nproc)" --memory 12g --network builder-run-ci \
    --label builder.run="ci-$name" \
    -v "$workspace":/workspace \
    -v "$RUN"/cache/go-build:/cache/go-build -v "$RUN"/cache/go-mod:/cache/go-mod \
    -v "$RUN"/cache/bun:/cache/bun -v "$RUN"/cache/golangci-lint:/cache/golangci-lint \
    -e HOME=/home/builder -e GOCACHE=/cache/go-build -e GOMODCACHE=/cache/go-mod -e BUN_INSTALL_CACHE_DIR=/cache/bun \
    -e GOLANGCI_LINT_CACHE=/cache/golangci-lint -e CI=true -e BUILDER_RUN_ID="ci-$name" \
    -w /workspace --entrypoint "" builder-sandbox:ci just check-sandbox || status=$?
seconds=$(($(date +%s) - start))

if [ ! -f "$RUN/times.md" ]; then
    printf '### just check-sandbox in the sandbox (%s CPUs)\n\n| Run | Exit | Wall time |\n|---|---|---|\n' "$(nproc)" > "$RUN/times.md"
fi
printf '| %s | %s | %s s |\n' "$name" "$status" "$seconds" >> "$RUN/times.md"
echo "check-sandbox $name: exit $status in $seconds s"
exit "$status"
