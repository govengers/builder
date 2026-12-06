#!/usr/bin/env bash
# Tests of hack/postgrestest.sh's preparation: the target of this directory's link is made, other
# directories' links make it say that the database goes to disk, and a machine without links hears
# nothing. Run by `just script-test`.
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
trap 'chmod -R u+w "$scratch"; rm -rf "$scratch"' EXIT
export HOME="$scratch/home"
state="$HOME/.embedded-postgres-go/postgrestest"

prepare() { "$here/postgrestest.sh" --prepare-only "$1" 2>&1; }

expect "no links: silent" "" "$(prepare /workspace)"

mkdir -p "$state"
link="$state/run-$(printf %s /workspace | { sha256sum 2>/dev/null || shasum -a 256; } | cut -c1-16)"
ln -s "$scratch/tmp/postgrestest-run" "$link"
expect "its own link: silent" "" "$(prepare /workspace)"
expect "its own link: the target is made" "yes" "$([ -d "$scratch/tmp/postgrestest-run" ] && echo yes)"

case "$(prepare /workspace/internal)" in
*"not /workspace/internal: the test database goes to disk"*) ;;
*) echo "FAIL another directory: no warning" >&2; failures=$((failures + 1)) ;;
esac

rm -rf "$scratch/tmp"
mkdir -p "$scratch/locked" && chmod a-w "$scratch/locked"
ln -sfn "$scratch/locked/postgrestest-run" "$link"
case "$(prepare /workspace)" in
*"cannot be made: the test database goes to disk"*) ;;
*) echo "FAIL an unmakeable target: no warning" >&2; failures=$((failures + 1)) ;;
esac

if [ "$failures" -gt 0 ]; then
    exit 1
fi
echo "ok hack/postgrestest.sh"
