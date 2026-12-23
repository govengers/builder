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

for total in 1 2 3 9; do
    : > "$scratch/ran"
    for index in $(seq 1 "$total"); do
        ran "$index" "$total" >> "$scratch/ran"
    done
    expect "$total shards run each test once" "$all" "$(sorted < "$scratch/ran")"
done

expect "without the variables everything runs" "$all" \
    "$(cd "$scratch" && env -u BUILDER_SHARD_INDEX -u BUILDER_SHARD_TOTAL GOWORK=off GOFLAGS= \
        "$here/shard-tests.sh" ./pkg -v -count=1 | sed -nE 's/^=== RUN +([^/]+)$/\1/p' | sorted)"
expect "a surplus shard runs nothing" "" "$(ran 8 9 | sorted)"

if [ "$failures" -ne 0 ]; then
    echo "$failures failures" >&2
    exit 1
fi
echo "shard-tests: ok"
