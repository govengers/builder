#!/usr/bin/env bash
# Tests of hack/shard-tests.sh on a module of its own: for every number of shards, each test, fuzz target
# and example runs in exactly one of them. Run by `just script-test`.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
# A program built with -race sleeps 1 s before it exits, for the races of goroutines that go on; the tests here start none
export GORACE=atexit_sleep_ms=0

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

# A binary built once, without its symbols and with the race detector as part-build builds it, runs
# the same tests in the same shards, and nothing is built where it is missing.
build() {
    (cd "$scratch" && GOWORK=off GOFLAGS= go test -c -race -ldflags='-s -w' -o "$2" "$1")
}
# binary_shard runs the given shard of 2 or more of pkg by the built binary with the flags after it
binary_shard() {
    local index="$1" total="$2"
    shift 2
    (cd "$scratch" && BUILDER_SHARD_INDEX="$index" BUILDER_SHARD_TOTAL="$total" "$here/shard-tests.sh" -binary pkg.test ./pkg "$@")
}
build ./pkg pkg.test
for total in 1 3; do
    for index in $(seq 1 "$total"); do
        binary_shard "$index" "$total" -test.v 2> /dev/null | sed -nE 's/^=== RUN +([^/]+)$/\1/p' > "$scratch/binary-$total-$index"
    done
    expect "$total shards of the binary run each test once" "$all" "$(cat "$scratch/binary-$total-"* | sorted)"
done
expect "the events name the package" "example.com/shards/pkg" \
    "$(binary_shard 1 2 -json 2> /dev/null | sed -nE 's/.*"Package":"([^"]*)".*/\1/p' | sort -u)"
expect "a go flag is refused" 2 "$(binary_shard 1 2 -count=1 > /dev/null 2>&1 && echo 0 || echo $?)"
expect "no binary, nothing run" "1 shard-tests: gone.test is no test binary" \
    "$(cd "$scratch" && { "$here/shard-tests.sh" -binary gone.test ./pkg > output 2>&1 && code=0 || code=$?; echo "$code $(cat output)"; })"

printf 'package fails\n\nimport "testing"\n\nfunc TestRaces(t *testing.T) {\n\tvalue, done := 0, make(chan struct{})\n\tgo func() { value++; close(done) }()\n\tvalue++\n\t<-done\n}\n' > "$scratch/fails/b_test.go"
build ./fails fails.test
for flags in "" -json; do
    failed=0
    : > "$scratch/output"
    for index in 1 2; do
        (cd "$scratch" && BUILDER_SHARD_INDEX="$index" BUILDER_SHARD_TOTAL=2 \
            "$here/shard-tests.sh" -binary fails.test ./fails $flags >> "$scratch/output" 2>&1) || failed=$((failed + 1))
    done
    expect "a failing test and a race fail their shards $flags" 2 "$failed"
    expect "the failure names its line $flags" yes "$(grep -q 'a_test.go:5' "$scratch/output" && echo yes || echo no)"
    expect "the race names its line $flags" yes "$(grep -qE 'b_test.go:[0-9]+' "$scratch/output" && echo yes || echo no)"
done

mkdir "$scratch/empty"
printf 'package empty\n\nimport "testing"\n\nfunc helper(*testing.T) {}\n' > "$scratch/empty/a_test.go"
build ./empty empty.test
expect "a binary without tests fails" 1 "$(cd "$scratch" && "$here/shard-tests.sh" -binary empty.test ./empty > /dev/null 2>&1 && echo 0 || echo $?)"

# Every flag that leaves tests of the shard out makes it red, whichever it is (and never silently green).
for flags in -test.list=. -test.count=0; do
    expect "the binary with $flags is red" 1 "$(cd "$scratch" && { "$here/shard-tests.sh" -binary pkg.test ./pkg "$flags" > /dev/null 2>&1 && echo 0 || echo $?; })"
done
for flags in "" -json; do
    for flag in -test.list=. -test.count=0; do
        expect "a shard of the binary with $flag $flags is red" 1 "$(binary_shard 1 2 $flag $flags > /dev/null 2>&1 && echo 0 || echo $?)"
    done
    expect "a shard of the binary is green $flags" 0 "$(binary_shard 1 2 $flags > /dev/null 2>&1 && echo 0 || echo $?)"
done

# A part that needs the one that built the binary sees its inputs alone: a test that reads another file
# and goes on without it is found by what the binary logs.
mkdir -p "$scratch/reads/testdata" "$scratch/elsewhere"
echo listed > "$scratch/reads/testdata/listed"
echo other > "$scratch/elsewhere/other"
cat > "$scratch/reads/a_test.go" <<'GO'
package reads

import (
	"os"
	"path/filepath"
	"testing"
)

func TestReadsItsOwn(t *testing.T) { _, _ = os.ReadFile("testdata/listed") }

func TestListsItsOwn(t *testing.T) { _, _ = os.ReadDir(os.Getenv("READS_DIRECTORY")) }

// TestPutsADirectoryThere turns the file it is given into a directory and lists that.
func TestPutsADirectoryThere(t *testing.T) {
	if file := os.Getenv("READS_REPLACES"); file != "" {
		_ = os.Remove(file)
		_ = os.Mkdir(file, 0o700)
		_, _ = os.ReadDir(file)
	}
}

func TestReadsAnother(t *testing.T) { _, _ = os.ReadFile(filepath.Join("..", os.Getenv("READS_ANOTHER"), "other")) }
GO
build ./reads reads.test
# reads prints the exit status and the unlisted files of one shard that reads below $1, held to the lines after it
reads() {
    local below="$1"
    shift
    printf '%s\n' "$@" > "$scratch/inputs"
    (cd "$scratch" && { READS_ANOTHER="$below" "$here/shard-tests.sh" -binary reads.test -inputs inputs ./reads > output 2>&1 && code=0 || code=$?
        echo "$code $(sed -n '/does not list:/,$p' output | sed 1d | paste -sd ' ' -)"; })
}
expect "a file that is not listed is named" "1 elsewhere/other" "$(reads elsewhere go.mod 'reads/...')"
expect "a file the tree lacks is named too" "1 gone/other" "$(reads gone go.mod 'reads/...')"
expect "listed files leave it green" "0 " "$(reads elsewhere go.mod 'reads/...' elsewhere/other)"
expect "an exact path lists that file alone" "1 reads/testdata/listed" "$(reads elsewhere go.mod elsewhere/other)"
expect "a list without a pattern is refused" "1 " "$(reads elsewhere '# none' '')"
# the directory is above a listed file: it may be asked for, not listed
expect "a directory above a listed file is not listed" "1 reads/testdata" "$(READS_DIRECTORY=testdata reads elsewhere go.mod reads/testdata/listed elsewhere/other)"
expect "a directory is listed below its subtree" "0 " "$(READS_DIRECTORY=testdata reads elsewhere go.mod 'reads/...' 'elsewhere/other')"
expect "an exact line is a file after the tests too" "1 " "$(READS_REPLACES=../elsewhere/other reads elsewhere go.mod reads/testdata/listed elsewhere/other)"
rm -r "$scratch/elsewhere/other" && echo other > "$scratch/elsewhere/other"
for shape in 'reads/*' 'reads/?' 'reads/[a]' 'reads\a' '/reads' 'reads//a' './reads' 'reads/..' reads reads/gone 'gone/...' 'go.mod/...' 'go.mod '; do
    expect "the shape $shape is refused" "1 " "$(reads elsewhere "$shape")"
done
for flag in -test.run=TestReadsItsOwn/none -test.skip=TestReadsAnother; do
    expect "$flag is refused with one shard" 2 "$(cd "$scratch" && { "$here/shard-tests.sh" -binary reads.test ./reads "$flag" > /dev/null 2>&1 && echo 0 || echo $?; })"
done

if [ "$failures" -ne 0 ]; then
    echo "$failures failures" >&2
    exit 1
fi
echo "shard-tests: ok"
