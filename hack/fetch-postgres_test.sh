#!/usr/bin/env bash
# Tests of hack/fetch-postgres.sh's decisions that need no network and no Linux: the Retry-After header
# read, the budget of a try and the mode of a seeded archive. Run by `just script-test`.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
# shellcheck source=hack/fetch-postgres.sh
source "$here/fetch-postgres.sh"

failures=0
expect() {
    local name="$1" want="$2" got="$3"
    if [ "$got" != "$want" ]; then
        echo "FAIL $name: want '$want', got '$got'" >&2
        failures=$((failures + 1))
    fi
}

scratch="$(mktemp -d)"
trap 'rm -rf "$scratch"' EXIT

# headers writes a response's header block, CRLF-terminated as curl dumps it
headers() {
    printf 'HTTP/2 429\r\n'
    local line
    for line in "$@"; do
        printf '%s\r\n' "$line"
    done
    printf '\r\n'
}

retry_after_of() {
    headers "$@" > "$scratch/headers"
    retry_after "$scratch/headers"
}

expect "seconds" 7 "$(retry_after_of "Retry-After: 7")"
expect "08 is decimal" 8 "$(retry_after_of "Retry-After: 08")"
expect "010 is decimal" 10 "$(retry_after_of "Retry-After: 010")"
expect "zero" 0 "$(retry_after_of "Retry-After: 0")"
expect "above the longest wait" 120 "$(retry_after_of "Retry-After: 999")"
expect "a 30-digit number" 120 "$(retry_after_of "Retry-After: 123456789012345678901234567890")"
expect "leading zeros before a long number" 120 "$(retry_after_of "Retry-After: 0000000000000000000000000000001000")"
expect "a date" "" "$(retry_after_of "Retry-After: Wed, 03 Dec 2026 16:00:00 GMT")"
expect "garbage" "" "$(retry_after_of "Retry-After: soon")"
expect "a sign" "" "$(retry_after_of "Retry-After: -5")"
expect "empty" "" "$(retry_after_of "Retry-After:")"
expect "upper case" 9 "$(retry_after_of "RETRY-AFTER: 9")"
expect "mixed case, no space" 9 "$(retry_after_of "retry-After:9")"
expect "another header's name" "" "$(retry_after_of "X-Retry-After: 9")"
expect "a longer name" "" "$(retry_after_of "Retry-After-Extra: 9")"
expect "no header" "" "$(retry_after_of "Content-Type: text/plain")"
{
    headers "Retry-After: 30"
    printf 'HTTP/2 503\r\n\r\n'
} > "$scratch/headers"
expect "the last response's only" "" "$(retry_after "$scratch/headers")"

# A try fits when the wait and a whole try end within the download budget (480 s).
fits() {
    SECONDS="$1"
    if try_fits "$2"; then echo yes; else echo no; fi
}
expect "300 + 60 + 120 fits" yes "$(fits 300 60)"
expect "301 + 60 + 120 does not fit" no "$(fits 301 60)"
expect "a try starting at 480 s does not fit" no "$(fits 480 0)"

# A seeded archive that matches the lock is readable for every user, whatever its source's mode.
cache="$scratch/cache"
platform=linux-amd64
version=0.0.0
archive="$cache/embedded-postgres-binaries-$platform-$version.txz"
mkdir -p "$scratch/seed"
printf 'archive' > "$scratch/seed/$(basename "$archive")"
chmod 0600 "$scratch/seed/$(basename "$archive")"
lock="$scratch/postgres.lock"
printf '%s.jar=unused\n%s.txz=%s\n' "$platform" "$platform" "$(sha256 "$scratch/seed/$(basename "$archive")")" > "$lock"
FETCH_POSTGRES_FROM="$scratch/seed" fetch > /dev/null
expect "a seeded archive's mode" 644 "$(stat -c %a "$archive" 2> /dev/null || stat -f %Lp "$archive")"

if [ "$failures" -gt 0 ]; then
    echo "fetch-postgres_test: $failures failed" >&2
    exit 1
fi
echo "fetch-postgres_test: ok"
