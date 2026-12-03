# Deployment

`builder-server` is one static binary (`ghcr.io/govengers/builder`, `docker/server.Dockerfile`), non-root,
configured only through the environment. It needs PostgreSQL 18 and migrates the schema itself at start,
under goose's lock; `cmd/migrate` does the same without serving. `server probe` asks the running server's
`/api/ready` from inside its container and exits 0 when it is ready: the health check of an image without a
shell.

## Configuration

| Variable | Default | Meaning |
|----------|---------|---------|
| `DATABASE_URL` | required, sensitive | PostgreSQL connection URL. |
| `DATABASE_MAXIMUM_CONNECTIONS` | `20` | Size of the connection pool (DAT-020), 1 to 1000. |
| `LISTEN_ADDRESS` | `:8080` | Address of the API and the WebSocket (`/api/v1/...`), and of the probes `/api/health` and `/api/ready`. Port 0 takes a free port; the wide event `startup.listen` names it. |
| `METRICS_ADDRESS` | `:9090` | Internal listener of `/metrics` (Prometheus). Never expose it. |
| `BOOTSTRAP_ADMIN_KEY` | empty, sensitive | The first admin API key, at least 32 bytes without surrounding spaces, e.g. `openssl rand -base64 32`. Stored as its SHA-256 only while no active admin key exists; never logged. A start without an active admin key and without this variable fails. |
| `ALLOWED_ORIGINS` | empty | Comma-separated origins besides the server's own that a browser may call it from: its WebSockets and its writes, which carry the UI's session cookie. Every origin listed here is trusted to act as whoever is signed in to the UI, with that key's rights; list only origins you control. Empty allows only the server's own origin. |
| `DEVELOPMENT_LOGS` | `false` | Wide events for a terminal instead of JSON lines (LOG-013); never in a deployment. |
| `READINESS_DELAY_SECONDS` | `5` | Seconds `/api/ready` answers 503 before the drain starts, so a load balancer stops sending; 0 to 10. Delay and drain together end within 25 s. |
| `SESSION_INSECURE_COOKIE` | `false` | `true` drops the `Secure` attribute of the UI's session cookie. Only for a UI served over plain HTTP on a host other than `localhost`, where a browser drops a `Secure` cookie and every sign-in loops; behind TLS keep it `false`. |

## Endpoints

| Path | Port | Authentication |
|------|------|----------------|
| `/api/v1/...` (REST), `/api/v1/socket` (WebSocket) | `LISTEN_ADDRESS` | `Authorization: Bearer <API key>` or `X-API-Key` |
| `/api/v1/version` | `LISTEN_ADDRESS` | none |
| `/api/health` (liveness), `/api/ready` (readiness) | `LISTEN_ADDRESS` | none |
| `/metrics` | `METRICS_ADDRESS` | none; internal only |

## Shutdown

On SIGTERM the server answers readiness with 503, waits `READINESS_DELAY_SECONDS`, drains HTTP requests
within the rest of 25 s, closes the WebSockets with 1001 and stops the live engine and the job worker. Give the container a grace period of
at least 30 s.

## Running with Docker Compose

`deploy/compose` runs the server and PostgreSQL 18 on one Docker host; its `README.md` has the commands and
`.env.example` the variables. Decisions it carries:

- PostgreSQL publishes no port. A sandbox's egress is open in M1 (design B70), so nothing private may be
  reachable on the host's addresses.
- The server mounts `/var/lib/builder` at the same path (design "Layout of a host's data") and the Docker
  socket, and runs as 1000:1000, the sandboxes' user, in the socket's group. The socket makes the server as
  powerful as root on the host.
- Only the API port is published, in plain HTTP and on loopback unless `BUILDER_BIND` names the interface a
  TLS proxy reaches; `/metrics` on 9090 stays inside the compose network.
- Apart from the socket the server container is locked down: read-only root file system with a `/tmp`
  tmpfs, no capabilities, `no-new-privileges`.
- `BOOTSTRAP_ADMIN_KEY` is needed only until another admin key exists, then removed from `.env`.
- The server starts in `/`: govengers/config looks for a `.env` in the working directory, and the runtime
  image's own (the home of uid 65532) is unreadable for uid 1000, which fails the start.
- Behind a reverse proxy the WebSocket and git pushes need no request timeout, no idle timeout on upgraded
  connections and no body limit.

## The sandbox image

`docker/sandbox.Dockerfile` builds the image a run of a Go or Bun project executes in (design B73):

```sh
docker build -f docker/sandbox.Dockerfile -t builder-sandbox:dev .
```

It holds user `builder` (uid 1000, home `/home/builder`), git, Go (the toolchain of `go.mod`, with gcc for
`-race`, `GOTOOLCHAIN=local`), just, Bun, golangci-lint, and PostgreSQL 18 for govengers/postgrestest,
unpacked in `~/.embedded-postgres-go`, so a test run neither downloads nor unpacks it. Everything a recipe
fetches at run time (Go modules, the `go tool` programs of `go.mod`, `bunx` packages, the vulnerability
database) goes into the caches the server mounts (B70), or over the network.

A run as B70 starts it, in which this repository's `just check-sandbox` passes. The process, CPU and memory
limits come from the server's configuration; the values here are those of "Measured" below.
`--init` puts a minimal init in front of the recipe's command, so the processes a recipe leaves behind
(PostgreSQL's, a test server's) are reaped and the stop signal reaches the command:

```sh
docker run --rm --init --user 1000:1000 --cap-drop ALL --security-opt no-new-privileges \
  --pids-limit 4096 --cpus 8 --memory 16g --network <a network of the run> \
  -v <workspace>:/workspace \
  -v <cache>/go-build:/cache/go-build -v <cache>/go-mod:/cache/go-mod -v <cache>/bun:/cache/bun \
  -v <cache>/golangci-lint:/cache/golangci-lint \
  -e HOME=/home/builder -e GOCACHE=/cache/go-build -e GOMODCACHE=/cache/go-mod -e BUN_INSTALL_CACHE_DIR=/cache/bun \
  -e GOLANGCI_LINT_CACHE=/cache/golangci-lint -e CI=true \
  -w /workspace --entrypoint "" builder-sandbox:dev just check-sandbox
```

`just check` itself does not pass in a sandbox: `openapi-check` compares the OpenAPI document with the base
branch, and a run's workspace is a shallow repository of a snapshot without history (B67, B69). The
project's recipe is `["just", "check-sandbox"]`, which runs everything else `check` runs; `openapi-check`
stays a CI job. `just lint` fails when the image's `POSTGRESTEST_VERSION` differs from go.mod's postgrestest,
whose PostgreSQL the image bakes in.

The four caches are directories the server creates per project for uid 1000 (B70): `go-build`, `go-mod`,
`bun` and `golangci-lint`; the golangci-lint cache keeps the linter from analysing every package anew.

### Measured

On 03.12.2026, on a virtual machine, the sandbox limited to 8 CPUs and 16 GiB, caches on the machine's local
disk; the recipe list `check-sandbox` runs (lint, generate-check, db-check, test, test-e2e, vulncheck):

| Caches | Workspace | Wall time |
|--------|-----------|-----------|
| empty | fresh | 218 s |
| warm (Go build, Go modules, Bun), no golangci-lint cache | fresh: the end-to-end suite and the vulnerability scan run again, their skip markers live in the workspace's `sandbox/` | 31 to 43 s |
| warm | kept, with its `sandbox/` | 22 s |
| warm, golangci-lint's included | fresh | 23 s |

The sandbox workflow (`.github/workflows/sandbox.yml`) runs the same command on every change of the image, on
a GitHub-hosted Linux runner with all of its CPUs and the four caches (golangci-lint's included), and writes its times
to the job summary. On 03.12.2026: 221 to 281 s with empty caches, 17 to 20 s with warm caches and a fresh
workspace. The golangci-lint cache is what the 31 to 43 s above lacked: with it a fresh workspace takes 23 s
on the virtual machine too.
