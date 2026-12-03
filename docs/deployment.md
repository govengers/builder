# Deployment

Status: W1 and W2. W4 adds the compose example (`deploy/compose`) and the sandbox image.

`builder-server` is one static binary (`ghcr.io/govengers/builder`, `docker/server.Dockerfile`) in an Alpine image
with git and the Docker client, running as uid 1000, configured only through the environment. It needs PostgreSQL 18 and migrates the schema itself at start,
under goose's lock; `cmd/migrate` does the same without serving.

## Configuration

| Variable | Default | Meaning |
|----------|---------|---------|
| `DATABASE_URL` | required, sensitive | PostgreSQL connection URL. |
| `DATABASE_MAXIMUM_CONNECTIONS` | `20` | Size of the connection pool (DAT-020), 1 to 1000. |
| `LISTEN_ADDRESS` | `:8080` | Address of the API and the WebSocket (`/api/v1/...`), and of the probes `/api/health` and `/api/ready`. Port 0 takes a free port; the wide event `startup.listen` names it. |
| `METRICS_ADDRESS` | `:9090` | Internal listener of `/metrics` (Prometheus). Never expose it. |
| `BOOTSTRAP_ADMIN_KEY` | empty, sensitive | The first admin API key, at least 32 bytes without surrounding spaces, e.g. `openssl rand -base64 32`. Stored as its SHA-256 only while no active admin key exists; never logged. A start without an active admin key and without this variable fails. |
| `ALLOWED_ORIGINS` | empty | Comma-separated origins a browser's WebSocket may come from; empty allows only the server's own host. |
| `DEVELOPMENT_LOGS` | `false` | Wide events for a terminal instead of JSON lines (LOG-013); never in a deployment. |
| `READINESS_DELAY_SECONDS` | `5` | Seconds `/api/ready` answers 503 before the drain starts, so a load balancer stops sending; 0 to 10. Delay and drain together end within 25 s. |
| `DATA_DIRECTORY` | `/var/lib/builder` | Absolute path of the host's data (layout below). Mount it at the same path on the host and in the server's container: the server hands its paths to the Docker daemon as bind mounts. |
| `DOCKER_BINARY` | `docker` | The container runtime's command line (Docker or a compatible one), found on `PATH`. |
| `RUNS_AT_ONCE` | `4` | Runs executing at once (design B71); the rest wait `queued`, oldest first. |
| `SANDBOX_CPUS` | `4` | CPUs of one sandbox (`--cpus`). |
| `SANDBOX_MEMORY_MEBIBYTES` | `8192` | Memory of one sandbox, without swap; a command over it is killed and its run `errored`. |
| `SANDBOX_PROCESSES` | `4096` | Processes of one sandbox (`--pids-limit`). |
| `PACK_MAXIMUM_MEBIBYTES` | `500` | Largest pack one push may send (`receive.maxInputSize`, design B65). |
| `WAITING_DEADLINE_SECONDS` | `600` | A run still waiting for its push this long after its request is cancelled, "no push received" (design B66). |

## Endpoints

| Path | Port | Authentication |
|------|------|----------------|
| `/api/v1/...` (REST), `/api/v1/socket` (WebSocket) | `LISTEN_ADDRESS` | `Authorization: Bearer <API key>` or `X-API-Key` |
| `/api/v1/version` | `LISTEN_ADDRESS` | none |
| `/api/v1/runs/{id}/log?offset=N` (WebSocket, design B72) | `LISTEN_ADDRESS` | `Authorization: Bearer <API key>` |
| `GET /git/<project>.git/info/refs?service=git-receive-pack`, `POST /git/<project>.git/git-receive-pack` (design B64) | `LISTEN_ADDRESS` | HTTP basic: the run id and its push token |
| `/api/health` (liveness), `/api/ready` (readiness) | `LISTEN_ADDRESS` | none |
| `/metrics` | `METRICS_ADDRESS` | none; internal only |

## What the server's container needs

- **The Docker socket** (`/var/run/docker.sock`) mounted, and its group added to the server's user:
  `--group-add "$(stat -c %g /var/run/docker.sock)"`. Whoever holds the socket controls the host; only the
  server gets it, never a sandbox (design B70).
- **The data directory** at the same absolute path on the host and in the container, owned by uid 1000 (the
  server's and the sandbox's user): `-v /var/lib/builder:/var/lib/builder`. Its layout:

  ```
  git/<project id>.git         bare repository of a project's git remote
  hooks/pre-receive            the hook the server writes at every start (design B65)
  runs/<run id>/log            the log, kept
  runs/<run id>/workspace      the checkout, removed after the run
  cache/<project id>/<name>    the caches go-build, go-mod, bun and golangci-lint, at /cache/<name>
  ```

- **Egress of the sandboxes is open** in M1 (design B70): do not publish PostgreSQL or another private service on
  a network the sandboxes reach.
- The images the projects name, or access to their registry: a missing image is pulled once, a run whose image
  cannot be pulled is `errored`.

Nothing prunes the data directory yet: logs and the git repositories grow with the runs.

## Shutdown

On SIGTERM the server answers readiness with 503, waits `READINESS_DELAY_SECONDS`, drains HTTP requests
within the rest of 25 s, closes the WebSockets with 1001 and stops the live engine and the job worker. Runs executing
stop: their sandboxes are removed, and the next start finishes a running run `errored`, "the server restarted", and
executes a queued one again (design B66). Give the container a grace period of at least 30 s.
