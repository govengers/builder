# builder-server, from the govengers service template (govengers/standards templates/service), with the UI built
# first and embedded from internal/web/html/dist (DEP-001, docs/ui.md).
# Build context is the repository root: docker build -f docker/server.Dockerfile .
# One Dockerfile per executable, named after it (DEP-006). Base images are pinned by digest with a readable
# tag (DEP-004); Dependabot proposes the bumps. Both come from Amazon's mirror of the Docker library, as
# go-service.yml's BusyBox does: the same digests, without Docker Hub's pull limit, which the self-hosted runners
# share and which held one CI build for over two minutes resolving and pulling the two bases.

# The UI: static files, so it builds once on the build platform for every image platform. It carries no version
# stamp, so equal sources give an equal bundle. Bun's image is not in Amazon's mirror of the Docker library.
FROM --platform=$BUILDPLATFORM oven/bun:1.4.4@sha256:1d22548f177f4ff38e0c15baa3c2c46c6c2060ba2d1bc573bb4720b407548f1d AS ui
WORKDIR /src/ui
COPY ui/package.json ui/bun.lock ./
RUN bun install --frozen-lockfile
COPY ui/ ./
RUN bunx vue-tsc --noEmit -p tsconfig.json && bunx vite build --outDir /out/dist --emptyOutDir

# The builder runs on the build platform and cross-compiles, so another platform needs no emulation for the Go
# build. The Alpine variant: CI's builder is empty at every run, so the base is pulled every time, and this one is
# 68 MiB to the Debian one's 298 MiB (a static binary does not care which C library the builder has).
FROM --platform=$BUILDPLATFORM public.ecr.aws/docker/library/golang:1.26-alpine@sha256:ecb67f987aa1a57794c91d19ade7ae0209f2f0f5496aaef9e6ae85ddf92d02ab AS build
WORKDIR /src
# A deviation from DEP-002 (should): no `go mod download` layer and no COPY of the source. `go mod download`
# fetches every module of go.mod, the tools' included (sqlc, oasdiff, govulncheck: 1.1 GB), while the server
# links 47 modules (about 190 MB); and CI's builder starts without layers, so neither layer ever hit there, while
# each cost seconds of snapshotting on the runners' disks (38 s for the download, 10 to 40 s for four COPYs). The
# source is bound read-only into the one RUN, and `go build` fetches only what the server needs, into a cache
# mount that keeps it between local builds. The context is the repository root minus .dockerignore. The source is
# bound writable (the writes are discarded with the step) so the UI's build goes where the binary embeds it.
ARG VERSION=dev
ARG TARGETOS
ARG TARGETARCH
# The compile cache mount speeds up local rebuilds; CI carries it between runs (go-service.yml).
RUN --mount=type=bind,target=/src,rw \
    --mount=type=bind,from=ui,source=/out/dist,target=/ui-dist \
    --mount=type=cache,target=/root/.cache/go-build \
    --mount=type=cache,target=/go/pkg/mod \
    cp -R /ui-dist internal/web/html/dist && \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w -X main.version=${VERSION}" -o /out/server ./cmd/server && \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w -X main.version=${VERSION}" -o /out/builder ./cmd/builder

# The server drives git (its remote's receive-pack, the pre-receive hook in sh, the checkout of a run) and the
# container runtime's CLI (the sandboxes), so the runtime image is Alpine with git and the Docker client instead
# of distroless: a DEP-003 exception in .govengers.yml. Still not root: the user is numeric, uid 1000, the
# sandbox's own user (design B70), so the workspaces and caches the server creates are the sandbox's. The
# Docker socket's group is added at run time (docker run --group-add <gid>), see docs/deployment.md.
FROM public.ecr.aws/docker/library/alpine:3.25@sha256:69447917796609cfd4bc55d0e4989e311549510ca3c5ee4eb768e25dce5f78bc
# Pinned to their minor versions (DEP-004): Alpine keeps only the newest release of a package, so an exact pin
# breaks the build at its next security fix; the base digest pins the rest. git 2.50 or later is the mirror's
# prerequisite (B111): it prints `SHA-1: SHA1_DC` in `git version --build-options`, which the start checks.
# tini is PID 1 and starts the server as its child: it reaps the orphans of the git calls the server runs in a
# process group of their own, whose descendants go to PID 1 when the group's leader ends; the server, run as
# PID 1 itself, never reaped them, so they stayed zombies for its life. It forwards SIGTERM and passes the
# server's exit status through, so the server's drain is unchanged.
RUN apk add --no-cache git=~2.52 docker-cli=~29.5 tini=~0.19
COPY --from=build /out/server /server
# The agent is this image too (design B101, W8g): compose's service `agent` runs `/sbin/tini -- /builder agent`,
# never the agent as PID 1 (the fetch supervisor refuses PID 1, B117 (6)), and the agent installs this binary as
# its sandboxes' runner (B87). A second executable in one image is a deviation from DEP-006, as B101 decides.
COPY --from=build /out/builder /builder
# uid 1000 has no home in the image and the root file system may be read-only (deploy/compose): git and the
# Docker client keep what they write under /tmp, a tmpfs there. git reads no global configuration anyway: the
# server runs it with GIT_CONFIG_GLOBAL=/dev/null and GIT_CONFIG_NOSYSTEM=1.
ENV HOME=/tmp DOCKER_CONFIG=/tmp/.docker
USER 1000:1000
# 8080 serves the API, 9090 the internal listener for /metrics (MET-001).
EXPOSE 8080 9090
ENTRYPOINT ["/sbin/tini", "--", "/server"]
