#!/usr/bin/env bash
# Tests of hack/side-by-side.sh with a just of their own: every recipe runs, each block is whole, the failed ones
# come last. Run by `just script-test`.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"

failures=0
expect() {
    local name="$1" want="$2" got="$3"
    if [ "$got" != "$want" ]; then
        echo "FAIL $name: want '$want', got '$got'" >&2
        failures=$((failures + 1))
    fi
}

scratch="$(mktemp -d)"
trap 'rm -rf "$scratch"' EXIT

# a recipe named red* fails; slow ends after the others, having started first
cat > "$scratch/just" <<'SH'
#!/bin/sh
echo "$1 begins"
case "$1" in slow) sleep 1 ;; esac
# a recipe that goes on in a process of its own, whose id it leaves beside this file
case "$1" in hang) sleep 30 & echo $! > "$0.child"; wait ;; esac
echo "$1 ends" >&2
case "$1" in red*) exit 3 ;; esac
SH
chmod +x "$scratch/just"

status=0
output="$(JUST="$scratch/just" "$here/side-by-side.sh" slow red green 2>"$scratch/errors")" || status=$?
expect "a failed recipe fails it with its status" 3 "$status"
expect "one block each, the failed one last" \
    "=== slow|slow begins|slow ends|=== green|green begins|green ends|=== red|red begins|red ends" \
    "$(printf '%s\n' "$output" | paste -sd '|' -)"
expect "the failed ones are named" "side-by-side: failed: red" "$(cat "$scratch/errors")"

status=0
JUST="$scratch/just" "$here/side-by-side.sh" slow green > /dev/null 2>&1 || status=$?
expect "all green" 0 "$status"

# the script alone is signalled, as by a caller that knows no more than its process
JUST="$scratch/just" "$here/side-by-side.sh" hang > "$scratch/stopped" 2>/dev/null &
script=$!
for _ in $(seq 100); do
    [ -s "$scratch/just.child" ] && break
    sleep 0.1
done
child="$(cat "$scratch/just.child")"
kill -TERM "$script"
status=0
wait "$script" || status=$?
expect "a signal ends it" 143 "$status"
expect "what came is printed" "=== hang|hang begins" "$(paste -sd '|' - < "$scratch/stopped")"
for _ in $(seq 50); do
    kill -0 "$child" 2>/dev/null || break
    sleep 0.1
done
if kill -0 "$child" 2>/dev/null; then
    expect "a signal ends what a recipe started" "gone" "running"
    kill "$child"
fi

if [ "$failures" -ne 0 ]; then
    echo "$failures failures" >&2
    exit 1
fi
echo "side-by-side: ok"
