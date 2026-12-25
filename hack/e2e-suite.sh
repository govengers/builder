#!/usr/bin/env bash
# Runs the end-to-end suite by the test binary `just e2e-build` compiled, so that it is not linked a second time, and
# writes the events `go test -json` would write. The first argument is the binary; the others are go test's test
# flags (-run, -skip, -parallel, ...), of which -v is dropped: the binary writes every event anyway, and -test.v
# would take from them what marks them. The binary gets what go test gives one: every test anew and shuffled, a test
# that ends the process with status 0 is a failure, and a suite still running after 10 minutes is ended.
set -euo pipefail
binary="$1"
shift
flags=()
for argument in "$@"; do
    case "$argument" in
        -v | -v=* | -test.v | -test.v=*) ;;
        -test.*) flags+=("$argument") ;;
        -*) flags+=("-test.${argument#-}") ;;
        *) flags+=("$argument") ;;
    esac
done
package=github.com/govengers/builder/test/e2e
cd "$(dirname "$0")/../test/e2e" # go test runs a package's tests in its directory
# The last line is the one `go test` adds, after its mark for a line of its own: without it a suite that panics or
# exits has no outcome of its own. Its status is 1 then, whatever the binary's was
{
    line='ok  \t%s\t%d.000s\n'
    status=0
    "$binary" -test.v=test2json -test.paniconexit0 -test.count=1 -test.shuffle=on -test.timeout=10m \
        ${flags[@]+"${flags[@]}"} 2>&1 || { status=1 line='\026FAIL\t%s\t%d.000s\n'; }
    # shellcheck disable=SC2059 # the format is one of the two above
    printf "$line" "$package" "$SECONDS"
    exit "$status"
} | go tool test2json -t -p "$package"
