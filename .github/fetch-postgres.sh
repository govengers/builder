#!/usr/bin/env bash
# Puts the PostgreSQL archive embedded-postgres needs into its cache (~/.embedded-postgres-go) before a test
# starts postgrestest, so a test never depends on Maven Central answering at that moment: curl retries with
# backoff, then postgrestest finds the archive and downloads nothing. Linux on amd64, the runners'.
set -euo pipefail
# go list -m names no directory for a module that is not downloaded yet; a fresh runner has none
module="$(go mod download -json github.com/fergusstrange/embedded-postgres | sed -n 's/^[[:space:]]*"Dir": "\(.*\)",$/\1/p')"
test -n "$module"
version="$(sed -n 's/^[[:space:]]*V18 = PostgresVersion("\(.*\)")/\1/p' "$module/config.go")"
archive="$HOME/.embedded-postgres-go/embedded-postgres-binaries-linux-amd64-$version.txz"
if [ -s "$archive" ]; then
    echo "PostgreSQL $version is cached"
    exit 0
fi
url="https://repo1.maven.org/maven2/io/zonky/test/postgres/embedded-postgres-binaries-linux-amd64/$version/embedded-postgres-binaries-linux-amd64-$version.jar"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
curl --fail --silent --show-error --location --retry 8 --retry-all-errors --retry-delay 10 --output "$work/postgres.jar" "$url"
curl --fail --silent --show-error --location --retry 8 --retry-all-errors --retry-delay 10 --output "$work/postgres.jar.sha256" "$url.sha256"
echo "$(awk '{print $1}' "$work/postgres.jar.sha256")  $work/postgres.jar" | sha256sum --check --quiet
unzip -q -j "$work/postgres.jar" '*.txz' -d "$work/txz"
mkdir -p "$(dirname "$archive")"
mv "$work"/txz/*.txz "$archive"
echo "PostgreSQL $version fetched"
