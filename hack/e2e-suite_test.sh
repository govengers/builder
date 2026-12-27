#!/usr/bin/env bash
# hack/e2e-suite.sh with the planted outcomes of hack/testdata/e2e-suite, read by gotestsum as the suite's
# recipe reads it: what is bad ends red and names its test, a run without a test is not green, and the binary
# gets the flags it must. Run by `just script-test`.
set -euo pipefail
cd "$(dirname "$0")/.."
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
go test -c -buildvcs=false -o "$work/suite.test" ./hack/testdata/e2e-suite

failures=0
fail() {
    echo "e2e-suite_test: $1" >&2
    cat "$work/output" >&2
    failures=1
}

# suite runs the planted suite with go test's flags "${@}" and leaves its status, output and events.
suite() {
    status=0
    go tool gotestsum --format testname --jsonfile "$work/events" --raw-command -- \
        hack/e2e-suite.sh "$work/suite.test" "$@" > "$work/output" 2>&1 || status=$?
}

# package_is holds the package's own outcome, which gotestsum's status follows.
package_is() {
    grep -q "\"Action\":\"$1\",\"Package\":\"github.com/govengers/builder/test/e2e\",\"Elapsed\"" "$work/events" ||
        fail "$2: the package's outcome is not $1"
}

# red holds a run to a red end that names the test $1.
red() {
    local name="$1"
    shift
    suite "$@"
    [ "$status" -ne 0 ] || fail "$name: green"
    grep -q "=== FAIL: test/e2e $name " "$work/output" || fail "$name: not named among the failed"
    package_is fail "$name"
}

red TestFail -run '^TestFail$'
red TestSub/inner -run '^TestSub$'
red TestPanic -run '^TestPanic$'
red TestExitZero -run '^TestExitZero$'
red TestExitThree -run '^TestExitThree$'
red TestHang -run '^TestHang$' -timeout 2s
suite -run '^(TestPass|TestFlags)$'
[ "$status" -eq 0 ] || fail "passing tests with the run's own flags: status $status"
package_is pass "passing tests"

# -v would take the marks from the events, by which a test's output is told from a failed test
suite -v -test.v -run '^TestPrintsAFailure$'
[ "$status" -eq 0 ] || fail "a test that prints a failure: status $status"
! grep -q '"Test":"TestGhost"' "$work/events" || fail "with -v, a line of a test's output is taken for a test"

for flags in "-run ^TestNone$" "-run ^TestPass$ -skip ^TestPass$"; do
    # shellcheck disable=SC2086 # the flags are words
    suite $flags
    [ "$status" -ne 0 ] || fail "$flags: green without a test"
    grep -q "no test ran" "$work/output" || fail "$flags: does not say that no test ran"
    package_is fail "$flags"
done

[ "$failures" -eq 0 ] || exit 1
echo "e2e-suite: ok"
