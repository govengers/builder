#!/usr/bin/env bash
# Runs one shard of a Go package's tests for a recipe part that declares shards (docs/cli.md, "Splitting
# a check"): BUILDER_SHARD_INDEX (from 1) of BUILDER_SHARD_TOTAL, both 1 when unset.
#
#   hack/shard-tests.sh <package directory> [go test flags]
#
# A test's shard follows from the tree and the two variables alone, never from recorded times. The last
# shard skips what the others name instead of naming its own tests, so a test the listing misses runs
# there and not nowhere. The directory goes before the flags: behind an -args it would be an argument of
# the test binary, and go would test the current directory.
set -euo pipefail

directory="$1"
shift
index="${BUILDER_SHARD_INDEX:-1}"
total="${BUILDER_SHARD_TOTAL:-1}"

# go takes the last -run and the last -skip, so one of the caller's would undo the division
if [ "$total" -gt 1 ]; then
    for flag in "$@"; do
        case "$flag" in
        -run | -run=* | --run | --run=* | -test.run | -test.run=* | --test.run | --test.run=* | \
            -skip | -skip=* | --skip | --skip=* | -test.skip | -test.skip=* | --test.skip | --test.skip=*)
            echo "shard-tests: $flag: -run and -skip divide the tests among the shards and cannot be given" >&2
            exit 2
            ;;
        esac
    done
fi

# The names come from the compiled package, not from its source text. -json would hide them.
listing=()
for flag in "$@"; do
    case "$flag" in
    -json | -json=* | --json | --json=*) ;;
    *) listing+=("$flag") ;;
    esac
done
if ! listed="$(go test "$directory" -list '^(Test|Fuzz|Example)' ${listing[@]+"${listing[@]}"})"; then
    printf '%s\n' "$listed" >&2
    exit 1
fi
names="$(printf '%s\n' "$listed" | { LC_ALL=C grep -E '^(Test|Fuzz|Example)[^[:space:]]*$' || [ $? = 1 ]; } | LC_ALL=C sort -u)"

count="$(printf '%s' "${names:+$names$'\n'}" | awk 'END { print NR }')"
# a wrong directory or a missing tag must not leave every shard green, the only one among them
if [ "$count" -eq 0 ]; then
    echo "shard-tests: $directory has no tests" >&2
    exit 1
fi
if [ "$total" -eq 1 ]; then
    exec go test "$directory" "$@"
fi

# of_shard prints the names of the shard it is given, one a line
of_shard() {
    printf '%s' "${names:+$names$'\n'}" | awk -v i="$1" -v n="$total" 'NR % n == i % n'
}

selected="$(of_shard "$index" | awk 'END { print NR }')"
echo "shard-tests: shard $index of $total: $selected of $count tests of $directory" >&2
if [ "$selected" -eq 0 ] && [ "$count" -ge "$index" ]; then
    echo "shard-tests: no test selected though the package has one for this shard" >&2
    exit 1
fi

if [ "$index" -lt "$total" ]; then
    # a surplus shard has no test: ^()$ matches none
    exec go test "$directory" -run "^($(of_shard "$index" | paste -sd '|' -))\$" "$@"
fi
others="$(printf '%s' "${names:+$names$'\n'}" | awk -v n="$total" 'NR % n != 0' | paste -sd '|' -)"
exec go test "$directory" -skip "^($others)\$" "$@"
