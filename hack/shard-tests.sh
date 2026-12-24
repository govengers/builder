#!/usr/bin/env bash
# Runs one shard of a Go package's tests for a recipe part that declares shards (docs/cli.md, "Splitting
# a check"): BUILDER_SHARD_INDEX (from 1) of BUILDER_SHARD_TOTAL, both 1 when unset.
#
#   hack/shard-tests.sh <package directory> [go test flags]
#   hack/shard-tests.sh -binary <test binary> [-inputs <file>] <package directory> [-json] [-test.* flags]
#
# With -binary nothing is built: the binary `go test -c` made of the package is run in the package's
# directory, as go test would, for a part that needs the part that built it (design B168). Its flags
# are its own, -test.<name>[=<value>] without run and skip, and -json, which gives the events of `go test -json`.
# Its shard is green only when every test listed for it ran, so no flag can leave it green with nothing run.
#
# With -inputs the files the tests read are held to the patterns of <file>, one a line, below the
# directory this is run in: the tree a part with `inputs` sees (design B141) holds those alone, and a test
# that goes on without a file it lacks would be green. The binary logs what it reads (-test.testlogfile):
# the tests' own reads, not those of a TestMain before they start, nor of a program they run.
#
# A test's shard follows from the tree and the two variables alone, never from recorded times. The last
# shard skips what the others name instead of naming its own tests, so a test the listing misses runs
# there and not nowhere. The directory goes before the flags: behind an -args it would be an argument of
# the test binary, and go would test the current directory.
set -euo pipefail

# check_patterns refuses a list the reads cannot be held to: one without a pattern, and every line but the two
# shapes taken, an exact path, which is a file, and <directory>/... for all below a directory. model.ReadsInput
# knows more (wildcards, classes, escapes); test/recipes holds that the script accepts nothing it does not.
check_patterns() {
    local list="$1" line why patterns=0 failed=0
    while IFS= read -r line || [ -n "$line" ]; do
        case "$line" in
        "" | "#"*) continue ;;
        esac
        patterns=$((patterns + 1))
        why=""
        case "$line" in
        *[*?[\\]*) why="no wildcard is taken" ;;
        esac
        case "/${line%/...}/" in
        *//* | */./* | */../*) why="no path below this directory" ;;
        esac
        if [ -z "$why" ]; then
            case "$line" in
            */...) [ -d "${line%/...}" ] || why="no directory is there" ;;
            *) [ -f "$line" ] || why="no file is there" ;;
            esac
        fi
        if [ -n "$why" ]; then
            echo "shard-tests: $list: $line: $why" >&2
            failed=1
        fi
    done < "$list"
    if [ "$patterns" -eq 0 ]; then
        echo "shard-tests: $list holds no pattern" >&2
        failed=1
    fi
    return "$failed"
}

# unlisted prints what of the test log $1, written in the package's directory $2, the lines of -inputs do not
# hold: every path below this directory that the tests opened or asked for. A directory is listed only below
# <directory>/..., and asked for also above a listed path.
unlisted() {
    LC_ALL=C awk -v root="$PWD" -v real="$(pwd -P)" -v start="$2" '
        function clean(path,    count, part, kept, depth, i, joined) {
            count = split(path, part, "/")
            for (i = 1; i <= count; i++) {
                if (part[i] == "" || part[i] == ".") continue
                if (part[i] == "..") { if (depth > 0) depth--; continue }
                kept[++depth] = part[i]
            }
            for (i = 1; i <= depth; i++) joined = joined "/" kept[i]
            return joined
        }
        function below(path, top) {
            if (path == top) return "."
            if (index(path, top "/") == 1) return substr(path, length(top) + 2)
            return ""
        }
        function listed(name, operation,    i) {
            for (i = 1; i <= patterns; i++) {
                if (subtree[i] != "") { if (name == subtree[i] || index(name, subtree[i] "/") == 1) return 1 }
                else if (name == pattern[i]) return 1
                if (operation != "open" && (name == "." || index(pattern[i], name "/") == 1)) return 1
            }
            return 0
        }
        FILENAME == ARGV[1] {
            if ($0 == "" || $0 ~ /^#/) next
            pattern[++patterns] = $0
            if ($0 ~ /\/\.\.\.$/) subtree[patterns] = substr($0, 1, length($0) - 4)
            next
        }
        FNR == 1 { working = start; next }
        $1 == "open" || $1 == "stat" || $1 == "chdir" {
            path = substr($0, length($1) + 2)
            path = clean(substr(path, 1, 1) == "/" ? path : working "/" path)
            if ($1 == "chdir") working = path
            name = below(path, root)
            if (name == "") name = below(path, real)
            if (name != "" && !listed(name, $1) && !seen[name]++) print name
        }
    ' "$inputs" "$1"
}

# -unlisted <inputs> <test log> <package directory> asks only that, of a log written elsewhere
if [ "${1:-}" = "-unlisted" ]; then
    inputs="$2"
    check_patterns "$inputs" || exit 2
    unlisted "$3" "$PWD/$4"
    exit
fi

binary=""
if [ "${1:-}" = "-binary" ]; then
    binary="$2"
    shift 2
    # never built in its place: a part that needs a binary fails without it
    if [ ! -f "$binary" ] || [ ! -x "$binary" ]; then
        echo "shard-tests: $binary is no test binary" >&2
        exit 1
    fi
    case "$binary" in
    /*) ;;
    *) binary="$PWD/$binary" ;; # it is run in the package's directory
    esac
fi
inputs=""
if [ -n "$binary" ] && [ "${1:-}" = "-inputs" ]; then
    inputs="$2"
    shift 2
    if [ ! -r "$inputs" ]; then
        echo "shard-tests: $inputs cannot be read" >&2
        exit 1
    fi
    check_patterns "$inputs" || exit 1
fi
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

json=""
if [ -n "$binary" ]; then
    for flag in "$@"; do
        case "$flag" in
        -json) json=1 ;;
        # the division is all that selects: a filter that leaves a test's parent run would hide what failed below it
        -test.run | -test.run=* | -test.skip | -test.skip=*)
            echo "shard-tests: $flag: with -binary the division alone selects the tests" >&2
            exit 2
            ;;
        -test.*) ;;
        *)
            echo "shard-tests: $flag: with -binary only -json and -test.* flags can be given" >&2
            exit 2
            ;;
        esac
    done
fi

# ran prints the top-level tests the output of the binary says ran, one a line.
ran() {
    if [ -n "$json" ]; then
        LC_ALL=C sed -nE 's/.*"Action":"run".*"Test":"([^"\/]*)".*/\1/p' "$1"
    else
        LC_ALL=C sed -nE 's/^=== RUN +([^/[:space:]]+)$/\1/p' "$1"
    fi
}

# run_tests runs the tests, all of them or with $1 and $2, "-run" or "-skip" and its expression.
run_tests() {
    local select=()
    if [ $# -gt 0 ]; then
        select=("$1" "$2")
    fi
    if [ -z "$binary" ]; then
        exec go test "$directory" ${select[@]+"${select[@]}"} ${flags[@]+"${flags[@]}"}
    fi
    # go test's own defaults, then the caller's, the last of a flag being the one taken
    local arguments=(-test.paniconexit0 -test.timeout=10m)
    if [ ${#select[@]} -gt 0 ]; then
        arguments+=("-test.${select[0]#-}=${select[1]}")
    fi
    for flag in ${flags[@]+"${flags[@]}"}; do
        [ "$flag" = -json ] || arguments+=("$flag")
    done
    local module package output log status=0
    module="$(awk '$1 == "module" { print $2; exit }' go.mod)"
    package="${directory#./}"
    output="$(mktemp)"
    log="$(mktemp)"
    # shellcheck disable=SC2064 # the two names as they are now
    trap "rm -f '$output' '$log'" EXIT
    if [ -n "$inputs" ]; then
        arguments+=("-test.testlogfile=$log")
    fi
    if [ -n "$json" ]; then
        (cd "$directory" && exec go tool test2json -t -p "$module/$package" "$binary" "${arguments[@]}" -test.v=test2json) | tee "$output" || status=$?
    else
        (cd "$directory" && exec "$binary" "${arguments[@]}" -test.v) | tee "$output" || status=$?
    fi
    [ "$status" -eq 0 ] || exit "$status"

    local missing
    missing="$(LC_ALL=C comm -23 <(of_shard "$shard" | LC_ALL=C sort) <(ran "$output" | LC_ALL=C sort -u))"
    if [ -n "$missing" ]; then
        echo "shard-tests: listed for this shard and not run: $(printf '%s' "$missing" | paste -sd ' ' -)" >&2
        exit 1
    fi
    if [ -n "$inputs" ]; then
        if [ "$(head -n 1 "$log")" != "# test log" ]; then
            echo "shard-tests: the binary logged nothing of what it read" >&2
            exit 1
        fi
        # again: a test may have turned an exact file into a directory, which would then be listed as one
        check_patterns "$inputs" || exit 1
        local outside
        outside="$(unlisted "$log" "$PWD/$package")"
        if [ -n "$outside" ]; then
            printf 'shard-tests: the tests read what %s does not list:\n%s\n' "$inputs" "$outside" >&2
            exit 1
        fi
    fi
    exit 0
}
flags=("$@")

# The names come from the compiled package, not from its source text. -json would hide them.
listing=()
for flag in "$@"; do
    case "$flag" in
    -json | -json=* | --json | --json=*) ;;
    *) listing+=("$flag") ;;
    esac
done
list_tests() {
    if [ -z "$binary" ]; then
        go test "$directory" -list '^(Test|Fuzz|Example)' ${listing[@]+"${listing[@]}"}
    else
        (cd "$directory" && "$binary" -test.list '^(Test|Fuzz|Example)')
    fi
}
if ! listed="$(list_tests)"; then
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

# of_shard prints the names of the shard it is given, one a line
of_shard() {
    printf '%s' "${names:+$names$'\n'}" | awk -v i="$1" -v n="$total" 'NR % n == i % n'
}
shard="$index" # what run_tests holds the output to
if [ "$total" -eq 1 ]; then
    shard=1
    run_tests
fi

selected="$(of_shard "$index" | awk 'END { print NR }')"
echo "shard-tests: shard $index of $total: $selected of $count tests of $directory" >&2
if [ "$selected" -eq 0 ] && [ "$count" -ge "$index" ]; then
    echo "shard-tests: no test selected though the package has one for this shard" >&2
    exit 1
fi

if [ "$index" -lt "$total" ]; then
    # a surplus shard has no test: ^()$ matches none
    run_tests -run "^($(of_shard "$index" | paste -sd '|' -))\$"
fi
others="$(printf '%s' "${names:+$names$'\n'}" | awk -v n="$total" 'NR % n != 0' | paste -sd '|' -)"
run_tests -skip "^($others)\$"
