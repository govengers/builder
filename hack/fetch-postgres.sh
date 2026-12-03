#!/usr/bin/env bash
# Puts the PostgreSQL that postgrestest runs into its cache (~/.embedded-postgres-go) before a test or a build
# needs it, with retries, and verifies it: its download from Maven Central fails now and then, and the
# library behind the launcher skips the checksum when the .sha256 does not answer (docs/dependencies.md).
# The launcher decides what to fetch, so the version is always the one the postgrestest of go.mod runs;
# nothing reads a version out of a dependency's source. The version for the check comes from the name of
# the archive the launcher cached.
#
#   hack/fetch-postgres.sh                      the launcher of go.mod (go tool postgrestest): CI's workflows
#   hack/fetch-postgres.sh go run <module>@<v>  a launcher outside a module: docker/sandbox.Dockerfile
#
# Bounds: one launcher attempt is killed after 300 s (10 s more for its children to go); 4 attempts with
# waits of 15, 30 and 45 s make at most 1330 s. Each verification download is bounded by curl: 10 s to
# connect, 300 s in all, 5 retries.
set -euo pipefail

attempts=4
attempt_seconds=300
cache="$HOME/.embedded-postgres-go"
maven="https://repo1.maven.org/maven2/io/zonky/test/postgres"

main() {
    local launcher=("$@")
    if [ "${#launcher[@]}" -eq 0 ]; then
        launcher=(go tool postgrestest)
    fi
    fetch "${launcher[@]}"
    verify_archives
}

# fetch runs the launcher once (`true` starts PostgreSQL, which fetches and unpacks it, and stops it) until
# it succeeds. Its failures cannot be told apart from outside (a transient download error looks like a
# compile error), so each is tried again. POSTGRESTEST_URL is unset: with it the launcher would use that
# server and fetch nothing.
fetch() {
    for attempt in $(seq "$attempts"); do
        if env -u POSTGRESTEST_URL timeout --kill-after=10s "${attempt_seconds}s" "$@" true; then
            return 0
        fi
        if [ "$attempt" -lt "$attempts" ]; then
            echo "fetch-postgres: attempt $attempt failed, trying again in $((attempt * 15)) s" >&2
            sleep $((attempt * 15))
        fi
    done
    echo "fetch-postgres: PostgreSQL could not be fetched in $attempts attempts" >&2
    exit 1
}

# verify_archives checks every archive in the cache against Maven Central's published checksum, once: a
# verified archive gets a file with its sha256 beside it, so later runs, which restore the cache, skip
# the download while the archive is unchanged.
verify_archives() {
    local found=0 archive
    for archive in "$cache"/embedded-postgres-binaries-*.txz; do
        [ -e "$archive" ] || continue
        found=1
        verify "$archive"
    done
    if [ "$found" = 0 ]; then
        echo "fetch-postgres: the launcher left no archive in $cache" >&2
        exit 1
    fi
}

verify() {
    local archive="$1" name artifact platform_version version platform marker
    name="$(basename "$archive" .txz)"                          # embedded-postgres-binaries-linux-amd64-18.3.0
    platform_version="${name#embedded-postgres-binaries-}"      # linux-amd64-18.3.0
    version="${platform_version##*-}"                           # 18.3.0
    platform="${platform_version%-"$version"}"                  # linux-amd64
    artifact="embedded-postgres-binaries-$platform"
    marker="$archive.verified-sha256"
    if [ -s "$marker" ] && [ "$(cat "$marker")" = "$(sha256 "$archive")" ]; then
        echo "PostgreSQL $version ($platform) is cached and verified"
        return 0
    fi
    local work
    work="$(mktemp -d)"
    if ! download "$maven/$artifact/$version/$artifact-$version.jar" "$work/archive.jar" ||
        ! download "$maven/$artifact/$version/$artifact-$version.jar.sha256" "$work/archive.jar.sha256"; then
        reject "$archive" "$work" "the published archive or its checksum could not be fetched"
    fi
    if [ "$(sha256 "$work/archive.jar")" != "$(awk '{print $1}' "$work/archive.jar.sha256")" ]; then
        reject "$archive" "$work" "the published archive does not match its checksum"
    fi
    if ! unzip -q -j "$work/archive.jar" '*.txz' -d "$work/txz" || ! cmp -s "$work"/txz/*.txz "$archive"; then
        reject "$archive" "$work" "the cached archive differs from the published one"
    fi
    sha256 "$archive" > "$marker"
    rm -rf "$work"
    echo "PostgreSQL $version ($platform) is cached and verified"
}

download() {
    curl --fail --silent --show-error --location --connect-timeout 10 --max-time 300 \
        --retry 5 --retry-all-errors --retry-delay 5 --output "$2" "$1"
}

# reject removes a cached archive that could not be verified, so no test runs on it, and fails at once: a
# mismatch is not transient.
reject() {
    rm -rf "$1" "$1.verified-sha256" "$2"
    echo "fetch-postgres: $(basename "$1"): $3; removed from the cache" >&2
    exit 1
}

sha256() {
    if command -v sha256sum > /dev/null; then
        sha256sum "$1" | awk '{print $1}'
    else
        shasum -a 256 "$1" | awk '{print $1}'
    fi
}

main "$@"
