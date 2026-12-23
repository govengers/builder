#!/usr/bin/env bash
# Runs one shard of a Go package's tests for a recipe part that declares shards (docs/cli.md, "Splitting
# a check"): BUILDER_SHARD_INDEX (from 1) of BUILDER_SHARD_TOTAL, both 1 when unset.
#
#   hack/shard-tests.sh <package directory> [go test flags]
#
# A test's shard follows from the tree and the two variables alone, never from recorded times. The last
# shard skips what the others name instead of naming its own tests, so a test this reading of the source
# misses runs there and not nowhere.
set -euo pipefail

directory="$1"
shift
index="${BUILDER_SHARD_INDEX:-1}"
total="${BUILDER_SHARD_TOTAL:-1}"

# names prints the package's top-level tests, fuzz targets and examples, one a line in byte order. A name
# may hold letters outside ASCII, so it ends at the parenthesis or a type parameter list.
names() {
    { grep -hE '^func (Test|Fuzz|Example)[^([]*\(' "$directory"/*_test.go || [ $? = 1 ]; } |
        sed -E 's/^func //; s/[[(].*$//' | { grep -vx TestMain || [ $? = 1 ]; } | LC_ALL=C sort -u
}

if [ "$total" -eq 1 ]; then
    exec go test "$@" "$directory"
fi
if [ "$index" -lt "$total" ]; then
    mine="$(names | awk -v i="$index" -v n="$total" 'NR % n == i' | paste -sd '|' -)"
    # a surplus shard has no test: ^()$ matches none
    exec go test -run "^($mine)\$" "$@" "$directory"
fi
others="$(names | awk -v n="$total" 'NR % n != 0' | paste -sd '|' -)"
exec go test -skip "^($others)\$" "$@" "$directory"
