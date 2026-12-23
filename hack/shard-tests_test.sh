#!/usr/bin/env bash
# Tests of hack/shard-tests.sh on a module of its own: for every number of shards, each test, fuzz target
# and example runs in exactly one of them. Run by `just script-test`.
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

printf 'module example.com/shards\n\ngo 1.24\n' > "$scratch/go.mod"
mkdir "$scratch/pkg"
cat > "$scratch/pkg/a_test.go" <<'GO'
package pkg

import (
	"fmt"
	"os"
	"testing"
)

func TestMain(m *testing.M) { os.Exit(m.Run()) }

func TestAlpha(t *testing.T)    {}
func TestAlphaTwo(t *testing.T) { t.Run("sub", func(t *testing.T) {}) }
func TestBeta(t *testing.T)     {}

func Example_gamma() {
	fmt.Println("gamma")
	// Output: gamma
}
GO
cat > "$scratch/pkg/b_test.go" <<'GO'
package pkg

import "testing"

func FuzzDelta(f *testing.F) {
	f.Add(1)
	f.Fuzz(func(t *testing.T, value int) {})
}

func TestÄpsilon(t *testing.T) {}
func Test_zeta(t *testing.T)   {}

// text that reads like a test is none
const text = `
func Test.*(t *testing.T) {}
`
GO
all="Example_gamma FuzzDelta TestAlpha TestAlphaTwo TestBeta Test_zeta TestÄpsilon"

# ran prints the top-level tests the given shard of the given number ran, one a line
ran() {
    local output
    output="$(cd "$scratch" && BUILDER_SHARD_INDEX="$1" BUILDER_SHARD_TOTAL="$2" \
        GOWORK=off GOFLAGS= "$here/shard-tests.sh" ./pkg -v -count=1)"
    printf '%s\n' "$output" | sed -nE 's/^=== RUN +([^/]+)$/\1/p'
}

sorted() {
    LC_ALL=C sort | paste -sd ' ' -
}

# the shards of one number at once, as a recipe's parts run them: one after the other they take most of this test
for total in 1 2 3 9; do
    for index in $(seq 1 "$total"); do
        ran "$index" "$total" > "$scratch/ran-$total-$index" &
    done
    wait # a shard that failed leaves tests out, which the line below says
    expect "$total shards run each test once" "$all" "$(cat "$scratch/ran-$total-"* | sorted)"
done

expect "without the variables everything runs" "$all" \
    "$(cd "$scratch" && env -u BUILDER_SHARD_INDEX -u BUILDER_SHARD_TOTAL GOWORK=off GOFLAGS= \
        "$here/shard-tests.sh" ./pkg -v -count=1 | sed -nE 's/^=== RUN +([^/]+)$/\1/p' | sorted)"
expect "a surplus shard runs nothing" "" "$(ran 8 9 | sorted)"

# status prints the exit status of the given shard of 2 with the flags after it
status() {
    local index="$1"
    shift
    (cd "$scratch" && BUILDER_SHARD_INDEX="$index" BUILDER_SHARD_TOTAL=2 GOWORK=off GOFLAGS= \
        "$here/shard-tests.sh" ./pkg -count=1 "$@" > "$scratch/output" 2>&1) && echo 0 || echo $?
}

expect "a shard says how many it selected" 0 "$(status 1)"
expect "the count" "shard-tests: shard 1 of 2: 4 of 7 tests of ./pkg" "$(grep '^shard-tests:' "$scratch/output")"
for flag in -run=TestBeta -skip=TestBeta -run -test.run=TestBeta; do
    expect "$flag is refused" 2 "$(status 1 "$flag")"
done
expect "-run is refused behind -args too" 2 "$(status 2 -args -test.run=TestBeta)"

for flag in -json --json -json=true --json=true; do
    expect "$flag is kept from the listing" 0 "$(status 1 "$flag")"
    expect "the count with $flag" "shard-tests: shard 1 of 2: 4 of 7 tests of ./pkg" "$(grep '^shard-tests:' "$scratch/output")"
done

mkdir "$scratch/none"
printf 'package none\n' > "$scratch/none/a.go"
for shard in 1/1 1/2 2/2; do
    expect "a package without tests fails shard $shard" 1 "$(cd "$scratch" && BUILDER_SHARD_INDEX="${shard%/*}" BUILDER_SHARD_TOTAL="${shard#*/}" GOWORK=off GOFLAGS= \
        "$here/shard-tests.sh" ./none > /dev/null 2>&1 && echo 0 || echo $?)"
done

# flags for the test binary leave the package the tested one
mkdir "$scratch/fails"
printf 'package fails\n\nimport "testing"\n\nfunc TestFails(t *testing.T) { t.Fatal("no") }\n' > "$scratch/fails/a_test.go"
failed=0
for index in 1 2; do
    (cd "$scratch" && BUILDER_SHARD_INDEX="$index" BUILDER_SHARD_TOTAL=2 GOWORK=off GOFLAGS= \
        "$here/shard-tests.sh" ./fails -count=1 -args -test.short > "$scratch/output" 2>&1) || failed=$((failed + 1))
done
expect "a failing test fails its shard with -args" 1 "$failed"

if [ "$failures" -ne 0 ]; then
    echo "$failures failures" >&2
    exit 1
fi
echo "shard-tests: ok"
