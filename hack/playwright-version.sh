#!/bin/sh
# Prints the Playwright version ui/bun.lock (or the lock file given) installs: the one whose Chromium the browser
# image holds (docker/sandbox.Dockerfile, target browser) and `just ui-e2e` expects there.
set -eu
lock="${1:-ui/bun.lock}"
version="$(sed -n 's/^ *"playwright-core": \["playwright-core@\([0-9][0-9.]*\)".*/\1/p' "$lock")"
case "$version" in
    '' | *[!0-9.]*) echo "$lock names no single released version of playwright-core" >&2; exit 1 ;;
esac
echo "$version"
