#!/usr/bin/env bash
# Runs the recipes of the justfile named side by side, each a `just` of its own with its output kept together, and
# prints one block a recipe: the green ones first, in the order given, then the failed ones. A failed recipe cuts
# no other off; the exit status is that of the last block's failed recipe. SIGINT, SIGTERM or SIGHUP ends every
# recipe with all it started, then prints the blocks as far as they came. JUST is the just to run.
set -euo pipefail
set -m # a process group a recipe: one signal reaches everything it started
just="${JUST:-just}"
logs="$(mktemp -d)"
trap 'rm -rf "$logs"' EXIT

block() {
    echo "=== $1"
    if [ -f "$logs/$1" ]; then
        cat "$logs/$1"
        [ -z "$(tail -c 1 "$logs/$1")" ] || echo
    fi
}

pids=()
stop() {
    trap '' INT TERM HUP
    for pid in "${pids[@]}"; do
        kill -TERM -- "-$pid" 2>/dev/null || true # ended already
    done
    wait
    for recipe in "$@"; do
        block "$recipe"
    done
    echo "side-by-side: stopped by a signal" >&2
    exit 143
}
trap 'stop "$@"' INT TERM HUP

for recipe in "$@"; do
    "$just" "$recipe" < /dev/null > "$logs/$recipe" 2>&1 &
    pids+=($!)
done

failed=()
status=0
index=0
for recipe in "$@"; do
    code=0
    wait "${pids[$index]}" || code=$?
    if [ "$code" -eq 0 ]; then
        block "$recipe"
    else
        failed+=("$recipe")
        status=$code
    fi
    index=$((index + 1))
done
if [ "${#failed[@]}" -gt 0 ]; then
    for recipe in "${failed[@]}"; do
        block "$recipe"
    done
    echo "side-by-side: failed: ${failed[*]}" >&2
    exit "$status"
fi
