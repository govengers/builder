# Deployment

Status: stub of W1. W4 adds the compose example (`deploy/compose`) and the sandbox image.

`builder-server` is one static binary (`ghcr.io/govengers/builder`, `docker/server.Dockerfile`), non-root,
configured only through the environment. It needs PostgreSQL 18 and migrates the schema itself at start,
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
