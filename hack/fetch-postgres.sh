#!/usr/bin/env bash
# Puts the PostgreSQL archive postgrestest runs into its cache (~/.embedded-postgres-go), verified against
# hack/postgres.lock, before a test or the sandbox image's build starts the launcher, which then downloads
# nothing. Nothing is executed: the jar is downloaded, checked against the sha256 pinned in git, and its one
# archive member placed where the launcher looks. For CI and the sandbox image: Linux on amd64 only.
#
#   hack/fetch-postgres.sh        fetch and verify (a cached archive that matches the lock is kept)
#   hack/fetch-postgres.sh check  after the launcher ran: its cache holds exactly the pinned archive, or the
#                                 launcher uses another version than the lock (update hack/postgres.lock)
#
# Bound: the whole script runs under one deadline of 600 s (10 s more to end). The download tries again
# after a transport error, a 408, 429 or 5xx: first after 5 s, doubling up to 120 s, and after a 429 or
# 503 at least as long as the server's Retry-After asks (decimal seconds, up to 120 s; a date or anything
# else counts as no header); it gives up when the next wait and one whole try would end later than 480 s
# after the script's start, so a failure is reported inside the deadline, before the extraction. Each try
# is bounded to 120 s, its connection to 10 s.
#
# hack/fetch-postgres_test.sh sources this file: then only the functions are defined, nothing runs.
#
# FETCH_POSTGRES_FROM names a directory that may hold the pinned archive already (a CI cache handed into an
# image build): it is copied into the launcher's cache and verified like any other; without it, or without
# the archive in it, the jar is downloaded.
#
# Limits: when the lock and the launcher disagree, the launcher downloads and runs its own version, unverified,
# before `check` fails the job: such a run is always red and publishes nothing; a fetch-only mode of the
# launcher would remove it (docs/dependencies.md). On a persistent HOME the tree the launcher unpacked from a
# matching archive is not hashed again.
set -euo pipefail

deadline_seconds=600
if [ "${BASH_SOURCE[0]}" = "$0" ] && [ "${FETCH_POSTGRES_UNDER_DEADLINE:-}" != 1 ]; then
    exec env FETCH_POSTGRES_UNDER_DEADLINE=1 timeout --kill-after=10s "${deadline_seconds}s" "$0" "$@"
fi

here="$(cd "$(dirname "$0")" && pwd)"
lock="$here/postgres.lock"
cache="$HOME/.embedded-postgres-go"
# FETCH_POSTGRES_MAVEN replaces Maven Central's repository with a mirror of it (or a test's server)
maven="${FETCH_POSTGRES_MAVEN:-https://repo1.maven.org/maven2}/io/zonky/test/postgres"

main() {
    platform="$(platform)"
    version="$(locked version)"
    archive="$cache/embedded-postgres-binaries-$platform-$version.txz"
    case "${1:-fetch}" in
        fetch) fetch ;;
        check) check ;;
        *)
            echo "usage: hack/fetch-postgres.sh [fetch|check]" >&2
            exit 2
            ;;
    esac
}

platform() {
    if [ "$(uname -s)-$(uname -m)" != Linux-x86_64 ]; then
        echo "fetch-postgres: hack/postgres.lock pins Linux on amd64 only, this is $(uname -s) $(uname -m)" >&2
        exit 1
    fi
    echo linux-amd64
}

locked() {
    local value
    value="$(sed -n "s/^$1=//p" "$lock")"
    if [ -z "$value" ]; then
        echo "fetch-postgres: hack/postgres.lock has no $1" >&2
        exit 1
    fi
    echo "$value"
}

fetch() {
    local expected_jar expected_archive
    expected_jar="$(locked "$platform.jar")"
    expected_archive="$(locked "$platform.txz")"
    seed_from "${FETCH_POSTGRES_FROM:-}"
    if [ -f "$archive" ]; then
        if [ "$(sha256 "$archive")" = "$expected_archive" ]; then
            # readable for every user, as a fetched one: a seeded copy keeps its source's mode
            chmod 0644 "$archive"
            echo "PostgreSQL $version ($platform) is cached and verified"
            return 0
        fi
        echo "fetch-postgres: the cached archive differs from hack/postgres.lock; fetching it again" >&2
        remove_version
    fi
    # the cache directory first: a HOME that cannot take it fails before anything is downloaded
    mkdir -p "$cache"
    work="$(mktemp -d)"
    staged=""
    trap cleanup EXIT
    trap 'exit 130' INT
    trap 'exit 143' TERM
    local artifact="embedded-postgres-binaries-$platform"
    download "$maven/$artifact/$version/$artifact-$version.jar" "$work/archive.jar"
    if [ "$(sha256 "$work/archive.jar")" != "$expected_jar" ]; then
        reject "the downloaded jar does not match hack/postgres.lock"
    fi
    go run "$here/jarmember.go" "$work/archive.jar" "$work/archive.txz"
    if [ "$(sha256 "$work/archive.txz")" != "$expected_archive" ]; then
        reject "the archive in the jar does not match hack/postgres.lock"
    fi
    # into the cache's file system first, then renamed: the launcher never sees a partial archive
    staged="$(mktemp "$archive.XXXXXX")"
    mv "$work/archive.txz" "$staged"
    mv "$staged" "$archive"
    staged=""
    # readable for every user: a cache of it may be handed to another user (the sandbox image's build)
    chmod 0644 "$archive"
    echo "PostgreSQL $version ($platform) is fetched and verified"
}

check() {
    local others=() candidate name
    for candidate in "$cache"/embedded-postgres-binaries-*.txz; do
        [ -e "$candidate" ] || continue
        if [ "$candidate" != "$archive" ]; then
            others+=("$candidate")
        fi
    done
    if [ "${#others[@]}" -gt 0 ]; then
        name="$(basename "${others[0]}" .txz)"
        echo "fetch-postgres: the launcher uses PostgreSQL ${name##*-}, hack/postgres.lock pins $version: update hack/postgres.lock to ${name##*-}" >&2
        exit 1
    fi
    if [ ! -f "$archive" ]; then
        echo "fetch-postgres: the launcher's cache does not hold the pinned archive $(basename "$archive")" >&2
        exit 1
    fi
    echo "PostgreSQL $version ($platform) is the one the launcher uses"
}

# seed_from copies the pinned archive from a directory that holds it into the launcher's cache, when the
# cache lacks it; fetch then verifies it as any cached archive.
# An archive this user cannot read (another user's cache) is passed over: then the jar is downloaded.
seed_from() {
    local directory="$1" seed
    [ -n "$directory" ] && [ ! -f "$archive" ] || return 0
    seed="$directory/$(basename "$archive")"
    if [ -f "$seed" ] && [ ! -r "$seed" ]; then
        echo "fetch-postgres: $seed is not readable for this user; downloading instead" >&2
        return 0
    fi
    if [ -f "$seed" ]; then
        mkdir -p "$cache"
        cp "$seed" "$archive"
        echo "PostgreSQL $version ($platform) taken from $directory"
    fi
}

# Retries of the download (header comment).
download_budget_seconds=480
first_wait_seconds=5
longest_wait_seconds=120
try_seconds=120

# download fetches url into output, again after a transient failure, within the download budget.
download() {
    local url="$1" output="$2" code wait="$first_wait_seconds" asked
    while :; do
        code="$(curl --silent --show-error --location --connect-timeout 10 --max-time "$try_seconds" \
            --dump-header "$work/headers" --output "$output" --write-out '%{http_code}' "$url")" || code=000
        case "$code" in
            200) return 0 ;;
            408 | 429 | 5?? | 000) ;;
            *)
                echo "fetch-postgres: $url answered $code" >&2
                exit 1
                ;;
        esac
        if [ "$code" = 429 ] || [ "$code" = 503 ]; then
            asked="$(retry_after "$work/headers")"
            if [ -n "$asked" ] && [ "$asked" -gt "$wait" ]; then
                wait="$asked"
            fi
        fi
        if ! try_fits "$wait"; then
            echo "fetch-postgres: $url answered $code; no try left within $download_budget_seconds s" >&2
            exit 1
        fi
        echo "fetch-postgres: $url answered $code, trying again in $wait s" >&2
        sleep "$wait"
        wait="$((wait * 2 < longest_wait_seconds ? wait * 2 : longest_wait_seconds))"
    done
}

# try_fits says whether a try after waiting that many seconds ends within the download budget, so the
# script fails by itself, never by the deadline's kill.
try_fits() {
    [ $((SECONDS + $1 + try_seconds)) -le "$download_budget_seconds" ]
}

# retry_after answers the seconds the last response's Retry-After header asks, at most longest_wait_seconds,
# or nothing: no header, a date, or anything but decimal digits. The header's name is matched whole and in
# any case; the value is read as text and clamped by its length before any arithmetic, so a leading zero is
# no octal and a long number no overflow.
retry_after() {
    local line name value=""
    while IFS= read -r line || [ -n "$line" ]; do
        line="${line%$'\r'}"
        case "$line" in
            HTTP/*) value="" ;; # a later response of a redirect: only the last one counts
            *:*)
                name="${line%%:*}"
                case "$name" in
                    [Rr][Ee][Tt][Rr][Yy]-[Aa][Ff][Tt][Ee][Rr])
                        value="${line#*:}"
                        value="${value#"${value%%[![:space:]]*}"}"
                        value="${value%"${value##*[![:space:]]}"}"
                        ;;
                esac
                ;;
        esac
    done < "$1"
    case "$value" in
        "" | *[!0-9]*) return 0 ;;
    esac
    value="${value#"${value%%[!0]*}"}" # no leading zero
    if [ "${#value}" -gt "${#longest_wait_seconds}" ]; then
        echo "$longest_wait_seconds"
        return 0
    fi
    echo "$((10#${value:-0} < longest_wait_seconds ? 10#${value:-0} : longest_wait_seconds))"
}

# cleanup removes the download directory and an archive staged beside the cache's but not yet renamed,
# ignoring the signals that would cut it short and a removal that fails, and ends with the script's status.
cleanup() {
    local status=$?
    trap '' INT TERM
    rm -rf "$work" || true
    if [ -n "$staged" ]; then
        rm -f "$staged" || true
    fi
    exit "$status"
}

# reject fails at once, a mismatch is not transient, and leaves nothing of this version behind
reject() {
    echo "fetch-postgres: $1" >&2
    remove_version
    exit 1
}

# remove_version removes the cached archive of the pinned version and the tree the launcher unpacked from
# it; the paths are computed under the cache directory and printed before they go
remove_version() {
    local path
    for path in "$archive" "$cache/postgrestest/postgres-$version"; do
        if [ -e "$path" ]; then
            echo "fetch-postgres: removing $path" >&2
            rm -rf -- "$path"
        fi
    done
}

sha256() {
    sha256sum "$1" | awk '{print $1}'
}

if [ "${BASH_SOURCE[0]}" = "$0" ]; then
    main "$@"
fi
