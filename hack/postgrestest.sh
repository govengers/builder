#!/usr/bin/env bash
# The postgrestest launcher of every recipe (justfile's postgrestest): it creates the target of the
# link the sandbox image made for this working directory's server (docker/sandbox.Dockerfile), since
# the target lives on the sandbox's tmpfs and /tmp is empty at every start (B70, B90), and then runs
# `go tool postgrestest` with the arguments. Where the image's links exist but none is this
# directory's, or the target cannot be made, it says once that the database goes to disk and runs on.
# Without links (a developer's machine) it says nothing.
set -euo pipefail

# The state directory and the server directory's name are postgrestest v0.1.0's (POSTGRESTEST_VERSION
# of the sandbox image): run-<the first 16 hex digits of the sha256 of the working directory>.
state="${HOME}/.embedded-postgres-go/postgrestest"

# server_link prints the link of the launcher's server directory for directory.
server_link() {
    local digest
    if command -v sha256sum >/dev/null; then
        digest="$(printf %s "$1" | sha256sum)"
    else
        digest="$(printf %s "$1" | shasum -a 256)"
    fi
    printf '%s/run-%s' "$state" "${digest:0:16}"
}

# prepare makes the target of directory's link; it warns and answers 0 where the database will go to
# disk instead.
prepare() {
    local link
    link="$(server_link "$1")"
    if [ -L "$link" ]; then
        mkdir -p "$(readlink "$link")" 2>/dev/null ||
            echo "postgrestest: the target of $link cannot be made: the test database goes to disk" >&2
        return 0
    fi
    if [ -d "$state" ] && [ -n "$(find "$state" -maxdepth 1 -name 'run-*' -type l -print -quit)" ]; then
        echo "postgrestest: the image links the server directories of other working directories, not $1: the test database goes to disk" >&2
    fi
    return 0
}

if [ "${1:-}" = "--prepare-only" ]; then # the tests' entry: prepare the given directory and run nothing
    prepare "$2"
    exit 0
fi
prepare "$PWD"
exec go tool postgrestest "$@"
