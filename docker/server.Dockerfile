# builder-server, from the govengers service template (govengers/standards templates/service) without the UI stage:
# there is no UI in M1.
# Build context is the repository root: docker build -f docker/server.Dockerfile .
# One Dockerfile per executable, named after it (DEP-006). Base images are pinned by digest with a readable
# tag (DEP-004); Dependabot proposes the bumps.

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
ARG VERSION=dev
ARG TARGETOS
ARG TARGETARCH
# The compile cache mount speeds up local rebuilds; CI carries it between runs (go-service.yml).
RUN --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w -X main.version=${VERSION}" -o /out/server ./cmd/server

# No shell, no package manager, not root (DEP-003). The user is numeric (distroless "nonroot" is 65532), so a
# pod with runAsNonRoot: true can verify it; a user name cannot be verified and fails the pod.
FROM gcr.io/distroless/static-debian13:nonroot@sha256:18f4cc26c9ffa7f20a359298be7deadac5c607c8e03a02b8119f1a5fc2f82c99
COPY --from=build /out/server /server
USER 65532:65532
# 8080 serves the API, 9090 the internal listener for /metrics (MET-001).
EXPOSE 8080 9090
ENTRYPOINT ["/server"]
