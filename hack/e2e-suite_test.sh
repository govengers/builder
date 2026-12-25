#!/usr/bin/env bash
# hack/e2e-suite.sh against a binary of its own: what the binary gets, and that each way a suite ends is the
# package's outcome and the script's status, the ways without a last line of the binary's included.
set -euo pipefail
cd "$(dirname "$0")/.."
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

cat > "$work/suite" <<'SUITE'
#!/usr/bin/env bash
printf '%s\n' "$@" > "$ARGUMENTS"
printf '\026=== RUN   TestA\n' # a marked line first: test2json then takes marked lines alone for its own
case "$END" in
    pass) printf '\026PASS\n' ;;
    exit) exit 2 ;;
    kill) kill -9 $$ ;;
esac
SUITE
chmod +x "$work/suite"

fail() {
    echo "e2e-suite_test: $1" >&2
    cat "$work/events" "$work/arguments" >&2
    exit 1
}

# ends runs the script over a suite that ends as $1 says and holds its status and the package's outcome.
ends() {
    local status=0
    END="$1" ARGUMENTS="$work/arguments" hack/e2e-suite.sh "$work/suite" -run '^TestA' -v -test.v -parallel=4 \
        > "$work/events" 2> /dev/null || status=$?
    [ "$status" -eq "$2" ] || fail "$1: status $status, not $2"
    grep -q "\"Action\":\"$3\",\"Package\":\"github.com/govengers/builder/test/e2e\",\"Elapsed\"" "$work/events" ||
        fail "$1: the package's outcome is not $3"
}

ends pass 0 pass
ends exit 1 fail
ends kill 1 fail

diff - "$work/arguments" <<'ARGUMENTS' || fail "the flags the binary got"
-test.v=test2json
-test.paniconexit0
-test.count=1
-test.shuffle=on
-test.timeout=10m
-test.run
^TestA
-test.parallel=4
ARGUMENTS
echo "e2e-suite: ok"
