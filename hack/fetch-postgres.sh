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
# Bound: the whole script runs under one deadline of 600 s (10 s more to end). curl retries only what it
# classes as transient (timeouts, 408, 429, 5xx), each try within 120 s.
#
# Limits: when the lock and the launcher disagree, the launcher downloads and runs its own version, unverified,
# before `check` fails the job: such a run is always red and publishes nothing; a fetch-only mode of the
# launcher would remove it (docs/dependencies.md). On a persistent HOME the tree the launcher unpacked from a
# matching archive is not hashed again.
set -euo pipefail

deadline_seconds=600
if [ "${FETCH_POSTGRES_UNDER_DEADLINE:-}" != 1 ]; then
    exec env FETCH_POSTGRES_UNDER_DEADLINE=1 timeout --kill-after=10s "${deadline_seconds}s" "$0" "$@"
fi

here="$(cd "$(dirname "$0")" && pwd)"
lock="$here/postgres.lock"
cache="$HOME/.embedded-postgres-go"
maven="https://repo1.maven.org/maven2/io/zonky/test/postgres"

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
    if [ -f "$archive" ]; then
        if [ "$(sha256 "$archive")" = "$expected_archive" ]; then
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
    curl --fail --silent --show-error --location --connect-timeout 10 --max-time 120 --retry 5 \
        --output "$work/archive.jar" "$maven/$artifact/$version/$artifact-$version.jar"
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

# cleanup removes the download directory and an archive staged beside the cache's but not yet renamed
cleanup() {
    rm -rf "$work"
    if [ -n "$staged" ]; then
        rm -f "$staged"
    fi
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

main "$@"
