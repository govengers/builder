# builder-server, from the govengers service template (govengers/standards templates/service), with the UI built
# first and copied into internal/web/html/dist, which the binary embeds (DEP-001, docs/ui.md).
# Build context is the repository root: docker build -f docker/server.Dockerfile .
# One Dockerfile per executable, named after it (DEP-006). Base images are pinned by digest with a readable
# tag (DEP-004); Dependabot proposes the bumps.

# The UI: static files, so it builds once on the build platform for every image platform. It carries no version
# stamp, so equal sources give an equal bundle.
FROM --platform=$BUILDPLATFORM oven/bun:1.4.4@sha256:1d22548f177f4ff38e0c15baa3c2c46c6c2060ba2d1bc573bb4720b407548f1d AS ui
WORKDIR /src/ui
COPY ui/package.json ui/bun.lock ./
RUN bun install --frozen-lockfile
COPY ui/ ./
RUN bunx vue-tsc --noEmit -p tsconfig.json && bunx vite build --outDir /out/dist --emptyOutDir

# The builder runs on the build platform and cross-compiles, so the arm64 image needs no emulation.
FROM --platform=$BUILDPLATFORM golang:1.26@sha256:dd1390438221f8eeb6ac8d2c298a22a55a7212a09d2e66bee100f6103e036d62 AS build
WORKDIR /src
# Dependencies in their own layer, before the source (DEP-002): a code change does not download them again.
# A layer, not a cache mount: it serves local builds, Docker's layer cache keeps it between them.
COPY go.mod go.sum ./
RUN go mod download
COPY cmd/ cmd/
COPY internal/ internal/
# Payloads and generated clients the server links (LAY-001); a service without pkg/ deletes this line.
COPY pkg/ pkg/
COPY --from=ui /out/dist internal/web/html/dist
ARG VERSION=dev
ARG TARGETOS
ARG TARGETARCH
# The compile cache mount speeds up local rebuilds; CI carries it between runs (go-service.yml).
RUN --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w -X main.version=${VERSION}" -o /out/server ./cmd/server

# The server drives git (its remote's receive-pack, the pre-receive hook in sh, the checkout of a run) and the
# container runtime's CLI (the sandboxes), so the runtime image is Alpine with git and the Docker client instead
# of distroless: a DEP-003 exception in .govengers.yml. Still not root: the user is numeric, uid 1000, the
# sandbox's own user (design B70), so the workspaces and caches the server creates are the sandbox's. The
# Docker socket's group is added at run time (docker run --group-add <gid>), see docs/deployment.md.
FROM alpine:3.22@sha256:49340b346798875b5592e5d420241f2f9cfba5f47e62ebb1446a1b34734e898f
# Pinned to their minor versions (DEP-004): Alpine keeps only the newest release of a package, so an exact pin
# breaks the build at its next security fix; the base digest pins the rest.
RUN apk add --no-cache git=~2.49 docker-cli=~28.3
COPY --from=build /out/server /server
# uid 1000 has no home in the image and the root file system may be read-only (deploy/compose): git and the
# Docker client keep what they write under /tmp, a tmpfs there. git reads no global configuration anyway: the
# server runs it with GIT_CONFIG_GLOBAL=/dev/null and GIT_CONFIG_NOSYSTEM=1.
ENV HOME=/tmp DOCKER_CONFIG=/tmp/.docker
USER 1000:1000
# 8080 serves the API, 9090 the internal listener for /metrics (MET-001).
EXPOSE 8080 9090
ENTRYPOINT ["/server"]
