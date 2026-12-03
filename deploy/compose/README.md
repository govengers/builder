# builder with Docker Compose

One Docker host runs the server, its PostgreSQL 18 and the sandboxes the server starts (docs/design.md
B70). `docs/deployment.md` describes the server's configuration and the sandbox image.

## What runs

| Service | Image | Published |
|---------|-------|-----------|
| `server` | `${BUILDER_IMAGE}:${BUILDER_TAG}` | the API and the WebSocket on `${BUILDER_PORT}` (container port 8080); metrics on 9090 only inside the compose network |
| `postgres` | `postgres:18`, data in the volume `postgres` | nothing: a sandbox has open egress (B70), so the database is never reachable from the host's ports |

The server runs as `${BUILDER_UID}:${BUILDER_GID}` (1000:1000, the sandboxes' user), joins the group of the
Docker socket and mounts `/var/lib/builder` at the same path, because it hands host paths of workspaces and
caches to the sandboxes it starts. The socket gives the server control of the host's Docker: treat the
container like root on the host.

## First start

```sh
sudo mkdir -p /var/lib/builder && sudo chown 1000:1000 /var/lib/builder
cp .env.example .env && chmod 600 .env
# fill in .env: POSTGRES_PASSWORD (openssl rand -hex 32), BOOTSTRAP_ADMIN_KEY (openssl rand -base64 32),
# DOCKER_GID (stat -c %g /var/run/docker.sock), BUILDER_TAG
docker compose -p builder up -d
docker compose -p builder ps          # both services healthy
curl -s localhost:8080/api/v1/version
```

`BOOTSTRAP_ADMIN_KEY` is the first admin API key; keep it in a password manager. The server stores only its
hash, and only while no other active admin key exists.

Put TLS in front of the published port (a reverse proxy, an ingress). Through a proxy the WebSocket
(`/api/v1/socket`, the log streams) stays open for as long as a client follows: the proxy must not cut idle
upgraded connections, and must not limit request bodies, since a git push can be large. Set
`ALLOWED_ORIGINS` to the public origin, e.g. `https://builder.example.com`.

## Update

```sh
# a release: set BUILDER_TAG in .env, then
docker compose -p builder pull server && docker compose -p builder up -d
# a local build of a checkout instead of a release
docker build -f docker/server.Dockerfile --build-arg VERSION=$(git describe --always) -t builder-server:$(git describe --always) .
# BUILDER_IMAGE=builder-server and BUILDER_TAG=<that version> in .env, then
docker compose -p builder up -d
```

The server migrates the schema at start. Shutdown drains for up to 25 s (`stop_grace_period: 30s`).

## Health

Both services have health checks: PostgreSQL with `pg_isready`, the server with `server probe`, which asks
its own `/api/ready` from inside the container (the image has no shell). The server starts only after
PostgreSQL is healthy; `restart: unless-stopped` brings both back after a failure or a reboot.

## Backup

The state is the volume `builder_postgres` and `/var/lib/builder` (bare repositories, logs, caches). Caches
and run workspaces can be dropped; dump the database with
`docker compose -p builder exec postgres pg_dump -U builder -Fc builder > builder.dump`.
