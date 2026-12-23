# builder-sandbox: the image a run of a Go or Bun project executes in (docs/design.md B70, B73). This
# repository's `just check-sandbox` passes in it, PostgreSQL for the tests included, without Docker inside;
# `openapi-check` needs the base branch's history, which a run's workspace does not have, and stays in CI.
# Build context is the repository root; only hack/fetch-postgres.sh, hack/postgres.lock and hack/jarmember.go
# are copied from it:
#   docker build --platform linux/amd64 -f docker/sandbox.Dockerfile -t builder-sandbox:dev .
# The target browser is that image with Node.js and the Chromium of the Playwright in ui/bun.lock, for this
# repository's browser journeys (the part ui-e2e of hack/recipes.json); tagged with that version:
#   docker build --platform linux/amd64 -f docker/sandbox.Dockerfile --target browser \
#       -t "builder-browser:playwright-$(hack/playwright-version.sh)" .
# CI hands in its cache of the PostgreSQL archive as the build context postgres-cache
# (--build-context postgres-cache=<directory>); without it the stage below is empty and the archive is
# downloaded.
# linux/amd64 only, the one host of version 1 (design B50): on another host pass the platform as above.
# Base images are pinned by digest with a readable tag (DEP-004); the tool versions follow the govengers CI
# (govengers/.github go-library.yml): golangci-lint, just, Bun.

# The PostgreSQL archive a build may already have (hack/fetch-postgres.sh, FETCH_POSTGRES_FROM): empty unless
# the build context postgres-cache replaces it; never part of the image.
FROM scratch AS postgres-cache

FROM golangci/golangci-lint:v2.15.0@sha256:fbfcfd12a6f8d7f1b97b3362ca80fc2a244d46863148c73cb88e7793af96c481 AS golangci-lint
FROM oven/bun:1.4.4@sha256:1d22548f177f4ff38e0c15baa3c2c46c6c2060ba2d1bc573bb4720b407548f1d AS bun
# promtool of the version hack/promtool.sh pins, for `just alerts-test`
FROM prom/prometheus:v3.17.0@sha256:a6f2ddb4d32d78318cb4b13444db5bc15121785be19b74599ae1067a9a20761c AS prometheus
# Node.js for the browser target alone: Playwright supports no other runtime, and CI's runners bring one
FROM node:26-trixie-slim@sha256:a74d637856659a6f5bb7e8e815a0c9c0be1901711ae0d0279c1e8a53e8d0c27e AS node

# The Go toolchain of go.mod: the Debian image of the same Go minor version as docker/server.Dockerfile's Alpine
# build stage (`just sandbox-versions` checks the minor versions of both against go.mod; Dependabot moves the
# patch versions). It brings gcc for -race and GOTOOLCHAIN=local: a project that needs a newer Go fails instead of
# downloading one per run. Its git is replaced by the one from backports below.
FROM golang:1.27@sha256:3e9fdd830830e9c6005d172aefd8a14aa1fd193c9975c6cb244b7810173f6d1a AS sandbox

# git from trixie-backports: trixie's own git is 2.47, and the origin mirror's prerequisite (B111) is 2.50 or later
# built with SHA1_DC, so its tests would skip in this image. Not pinned: backports keeps only the newest release,
# so a pinned minor would stop building at git's next upstream minor. The two checks are the guard instead: a new
# minor builds, an older git or one without SHA1_DC fails the build.
RUN set -eux; \
    printf 'Types: deb\nURIs: http://deb.debian.org/debian\nSuites: trixie-backports\nComponents: main\nSigned-By: /usr/share/keyrings/debian-archive-keyring.gpg\n' \
        > /etc/apt/sources.list.d/trixie-backports.sources; \
    apt-get update; \
    apt-get install -y --no-install-recommends -t trixie-backports git; \
    apt-get install -y --no-install-recommends xz-utils; \
    rm -rf /var/lib/apt/lists/*; \
    version="$(git --version | cut -d' ' -f3)"; \
    dpkg --compare-versions "${version}" ge 2.50 || { echo "git ${version} is older than 2.50" >&2; exit 1; }; \
    git version --build-options | grep -qx 'SHA-1: SHA1_DC' || { echo "git ${version} is not built with SHA1_DC" >&2; exit 1; }

ARG TARGETARCH
ARG JUST_VERSION=1.59.0
# just from its release, checked against the release's SHA256SUMS
RUN set -eux; \
    case "${TARGETARCH}" in \
        amd64) arch=x86_64; sum=409044617b6f06517c1035e55ca38c8c856ff8b650e41bc2aa1ef82d5903a23e ;; \
        *) echo "the sandbox image is built for linux/amd64 only (design B50), not ${TARGETARCH}" >&2; exit 1 ;; \
    esac; \
    curl -fsSL -o /tmp/just.tar.gz "https://github.com/casey/just/releases/download/${JUST_VERSION}/just-${JUST_VERSION}-${arch}-unknown-linux-musl.tar.gz"; \
    echo "${sum}  /tmp/just.tar.gz" | sha256sum -c -; \
    tar -xzf /tmp/just.tar.gz -C /usr/local/bin just; \
    rm /tmp/just.tar.gz

ARG JQ_VERSION=1.8.2
# jq from its release, checked against the release's sha256sum.txt
RUN set -eux; \
    case "${TARGETARCH}" in \
        amd64) sum=b1c22172dd303f3be49e935aa56aa48a8b7a46e0bc838b4997d3bb451495870f ;; \
        *) echo "the sandbox image is built for linux/amd64 only (design B50), not ${TARGETARCH}" >&2; exit 1 ;; \
    esac; \
    curl -fsSL -o /tmp/jq "https://github.com/jqlang/jq/releases/download/jq-${JQ_VERSION}/jq-linux-amd64"; \
    echo "${sum}  /tmp/jq" | sha256sum -c -; \
    install -m 755 /tmp/jq /usr/local/bin/jq; \
    rm /tmp/jq

COPY --from=golangci-lint /usr/bin/golangci-lint /usr/local/bin/golangci-lint
COPY --from=prometheus /bin/promtool /usr/local/bin/promtool
COPY --from=bun /usr/local/bin/bun /usr/local/bin/bun
RUN ln -s bun /usr/local/bin/bunx

# The user of every run (B70: 1000:1000, home /home/builder). /workspace and /cache are mount points.
RUN useradd --uid 1000 --user-group --create-home --home-dir /home/builder --shell /bin/bash builder \
    && mkdir -p /workspace /cache \
    && chown builder:builder /workspace /cache

USER 1000:1000
# The server sets these for every run (B70); here they serve a container started by hand. The caches are
# mounts: without one a directory below /cache is empty at every start.
ENV HOME=/home/builder \
    GOCACHE=/cache/go-build \
    GOMODCACHE=/cache/go-mod \
    BUN_INSTALL_CACHE_DIR=/cache/bun \
    GOLANGCI_LINT_CACHE=/cache/golangci-lint \
    CI=true

# PostgreSQL 18 for govengers/postgrestest, baked into the home directory where the launcher looks
# (~/.embedded-postgres-go): a run neither downloads nor unpacks it. The Go caches of this step are dropped.
# The launcher's server directory is a link into /tmp, the sandbox's tmpfs (B70, B90): the test database's
# writes stay off the host's disk, while the binaries stay baked. It couples to two internals of postgrestest
# at POSTGRESTEST_VERSION: a launcher's server directory is run-<the first 16 hex digits of the sha256 of its
# working directory>, and claimStable follows a link to an existing directory. The recipes' launcher,
# hack/postgrestest.sh, creates the target, since /tmp is empty at every start, and says so when the database
# goes to disk instead (another working directory, a target it cannot make). The build below runs the launcher from /workspace and fails when its data directory is not below the
# link. A postgrestest that takes its state directory from the environment would replace the link.
ARG POSTGRESTEST_VERSION=v0.1.0
# The archive comes verified against hack/postgres.lock; the launcher then only unpacks it, and the check
# fails the build when the launcher wanted another version than the lock pins.
COPY --chown=1000:1000 hack/fetch-postgres.sh hack/postgres.lock hack/jarmember.go /tmp/bake/
RUN --mount=type=bind,from=postgres-cache,target=/tmp/postgres-cache \
    export GOCACHE=/tmp/bake/go-build GOMODCACHE=/tmp/bake/go-mod GOFLAGS=-modcacherw FETCH_POSTGRES_FROM=/tmp/postgres-cache \
    && /tmp/bake/fetch-postgres.sh \
    && go run "github.com/govengers/postgrestest/cmd/postgrestest@${POSTGRESTEST_VERSION}" true \
    && /tmp/bake/fetch-postgres.sh check \
    && rm -rf "${HOME}"/.embedded-postgres-go/postgrestest/run-* \
    && run="${HOME}/.embedded-postgres-go/postgrestest/run-$(printf %s /workspace | sha256sum | cut -c1-16)" \
    && ln -s /tmp/postgrestest-run "$run" \
    && mkdir /tmp/postgrestest-run \
    && (cd /workspace && go run "github.com/govengers/postgrestest/cmd/postgrestest@${POSTGRESTEST_VERSION}" \
        sh -c 'test -d /tmp/postgrestest-run/data || { echo "postgrestest ${0}: its server is not below the link $1: update the link for this version" >&2; exit 3; }' \
        "${POSTGRESTEST_VERSION}" "$run" \
        || { echo "the postgrestest ${POSTGRESTEST_VERSION} launcher failed from /workspace (its output above)" >&2; exit 1; }) \
    && rm -rf /tmp/bake /tmp/postgrestest-run

WORKDIR /workspace

# The sandbox image plus what `just ui-e2e` needs and uid 1000 cannot install during a run: the system packages
# and the headless Chromium of the lock file's Playwright. /ms-playwright/playwright-version says which one, and
# the recipe refuses an image of another.
FROM sandbox AS browser
USER root
COPY --from=node /usr/local/bin/node /usr/local/bin/node
ENV PLAYWRIGHT_BROWSERS_PATH=/ms-playwright
# another project's image names its Playwright here; empty: the one of ui/bun.lock
ARG PLAYWRIGHT_VERSION=
COPY hack/playwright-version.sh ui/bun.lock /tmp/bake/
# HOME and Bun's cache of this step only: root must own nothing below /home/builder or /cache
RUN set -eux; \
    export HOME=/tmp/bake BUN_INSTALL_CACHE_DIR=/tmp/bake/bun; \
    version="${PLAYWRIGHT_VERSION:-$(/tmp/bake/playwright-version.sh /tmp/bake/bun.lock)}"; \
    node --version; \
    cd /tmp/bake; \
    rm bun.lock; \
    bunx "playwright@${version}" install --with-deps --only-shell chromium; \
    echo "${version}" > /ms-playwright/playwright-version; \
    rm -rf /tmp/bake /var/lib/apt/lists/*
USER 1000:1000

# The default: a build without --target takes the last stage
FROM sandbox
