#!/usr/bin/env bash
# Runs promtool with the arguments given: the one on PATH (the sandbox image bakes it in), otherwise the pinned
# release, downloaded once into sandbox/tools and verified against hack/promtool.sha256.
set -euo pipefail

if command -v promtool >/dev/null; then
    exec promtool "$@"
fi

here="$(cd "$(dirname "$0")" && pwd)"
version=3.17.0
os="$(uname -s | tr '[:upper:]' '[:lower:]')"
machine="$(uname -m)"
case "$machine" in
    x86_64) machine=amd64 ;;
    aarch64) machine=arm64 ;;
esac
name="prometheus-$version.$os-$machine"
tools="$here/../sandbox/tools"
tool="$tools/$name/promtool"

if [ ! -x "$tool" ]; then
    mkdir -p "$tools"
    curl -fsSL --retry 5 --retry-all-errors --max-time 300 -o "$tools/$name.tar.gz" \
        "https://github.com/prometheus/prometheus/releases/download/v$version/$name.tar.gz"
    (cd "$tools" && grep " $name.tar.gz\$" "$here/promtool.sha256" | sha256sum -c --quiet -)
    tar -xzf "$tools/$name.tar.gz" -C "$tools" "$name/promtool"
fi
exec "$tool" "$@"
