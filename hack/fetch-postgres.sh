#!/usr/bin/env bash
# Puts the PostgreSQL that postgrestest runs into its cache (~/.embedded-postgres-go) before a test or a build
# needs it, with retries: its download from Maven Central fails now and then, and the launcher itself does not
# try again. The launcher decides what to fetch, so the version is always the one the postgrestest of go.mod
# runs; nothing reads a version out of a dependency's source.
#
#   hack/fetch-postgres.sh                      the launcher of go.mod (go tool postgrestest): CI's workflows
#   hack/fetch-postgres.sh go run <module>@<v>  a launcher outside a module: docker/sandbox.Dockerfile
set -euo pipefail
launcher=("$@")
if [ "${#launcher[@]}" -eq 0 ]; then
    launcher=(go tool postgrestest)
fi
attempts=4
for attempt in $(seq "$attempts"); do
    # `true` starts PostgreSQL once, which fetches and unpacks it, and stops it again
    if "${launcher[@]}" true; then
        echo "PostgreSQL for postgrestest is in place"
        exit 0
    fi
    if [ "$attempt" -lt "$attempts" ]; then
        echo "fetch-postgres: attempt $attempt failed, trying again in $((attempt * 15)) s" >&2
        sleep $((attempt * 15))
    fi
done
echo "fetch-postgres: PostgreSQL could not be fetched in $attempts attempts" >&2
exit 1
