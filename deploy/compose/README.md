# builder with Docker Compose

One Docker host runs the server, its PostgreSQL 18 and the sandboxes the server starts (docs/design.md
B70). `docs/deployment.md` describes the server's configuration and the sandbox image. Every command below
runs in this directory, `deploy/compose`.

## What runs

| Service | Image | Published |
|---------|-------|-----------|
| `server` | `${BUILDER_IMAGE}:${BUILDER_TAG}` | the API and the WebSocket in plain HTTP on `${BUILDER_BIND}:${BUILDER_PORT}` (loopback by default; container port 8080); metrics on 9090 only inside the compose network |
| `postgres` | `postgres:18`, data in the volume `postgres` | nothing: a sandbox has open egress (B70), so the database is never reachable from the host's ports |

The server runs as 1000:1000, the user B70 fixes for the sandboxes, joins the group of the Docker socket
(`DOCKER_GID`) and mounts `/var/lib/builder` at the same path, because it hands host paths of workspaces and
caches to the sandboxes it starts. The socket gives the server control of the host's Docker: treat the
container like root on the host. Beyond that the container is locked down: a read-only root file system with
a `/tmp` tmpfs, no capabilities, `no-new-privileges`.

## First start

```sh
sudo mkdir -p /var/lib/builder && sudo chown 1000:1000 /var/lib/builder   # or the DATA_DIRECTORY of .env
cp .env.example .env && chmod 600 .env
# fill in .env: BUILDER_TAG (a release tag with its digest), POSTGRES_PASSWORD (openssl rand -hex 32),
# BOOTSTRAP_ADMIN_KEY (openssl rand -base64 32), DOCKER_GID (stat -c %g /var/run/docker.sock)
docker compose -p builder up -d
docker compose -p builder ps          # both services healthy
curl -s localhost:8080/api/v1/version
```

Put TLS in front of the published port (a reverse proxy, an ingress). The port listens on loopback; for a
proxy on another machine set `BUILDER_BIND` to the address of the interface it reaches, never a public one.
Through a proxy the WebSocket
(`/api/v1/socket`, the log streams) stays open for as long as a client follows: the proxy must not cut idle
upgraded connections, and must not limit request bodies, since a git push can be large. Set
`ALLOWED_ORIGINS` to the public origin, e.g. `https://builder.example.com`.

## The bootstrap admin key

At every start the server stores `BOOTSTRAP_ADMIN_KEY` (as its SHA-256) only when no active admin key
exists; otherwise it changes nothing. A key it stored stays active until it is revoked: issuing another
admin key does not retire it. To replace it, issue a new admin key with the bootstrap key, keep the new one
in a password manager, then revoke the bootstrap key with the new one and remove `BOOTSTRAP_ADMIN_KEY` from
`.env`; the server needs it only while no admin key exists:

```sh
curl -s -H "Authorization: Bearer $BOOTSTRAP_ADMIN_KEY" -H 'Content-Type: application/json' \
  -d '{"name":"admin","role":"admin"}' https://builder.example.com/api/v1/keys      # answers the new key once
curl -s -H "Authorization: Bearer $NEW_ADMIN_KEY" https://builder.example.com/api/v1/keys   # the bootstrap key's id
curl -s -X DELETE -H "Authorization: Bearer $NEW_ADMIN_KEY" https://builder.example.com/api/v1/keys/<id>
```

The last active admin key cannot be revoked (409). With no active admin key left, a start without
`BOOTSTRAP_ADMIN_KEY` fails.

## Update

```sh
# a release: set BUILDER_TAG in .env to the new tag and digest, then
docker compose -p builder pull server && docker compose -p builder up -d
# a local build of the checkout this directory belongs to instead of a release
version=$(git describe --always)
(cd ../.. && docker build -f docker/server.Dockerfile --build-arg VERSION="$version" -t builder-server:"$version" .)
# BUILDER_IMAGE=builder-server and BUILDER_TAG=<that version> in .env, then
docker compose -p builder up -d
```

The server migrates the schema at start. Shutdown drains for up to 25 s (`stop_grace_period: 30s`).

## Health and recovery

Both services have health checks: PostgreSQL with `pg_isready`, the server with `server probe`, which asks
its own `/api/ready` from inside the container (the image has no shell). The server starts only after
PostgreSQL is healthy.

`restart: unless-stopped` covers a process that exits (a crash, an out-of-memory kill) and a reboot of the
host. It does not act on a failing health check: Docker Compose marks a container that keeps running but
fails its check `unhealthy` and leaves it running. Watch for that state and recover by hand:

```sh
docker compose -p builder ps                                   # STATUS shows (unhealthy)
docker inspect --format '{{json .State.Health.Log}}' builder-server-1   # the last probe results
docker compose -p builder logs --tail 100 server postgres      # why: the server's wide events, PostgreSQL's log
docker compose -p builder restart server                       # after the cause is fixed
```

The server's readiness fails while its database does not answer, so check `postgres` first.

## Backup

The state is the volume `builder_postgres` and `/var/lib/builder` (bare repositories, logs, caches). Caches
and run workspaces can be dropped; dump the database with
`docker compose -p builder exec postgres pg_dump -U builder -Fc builder > builder.dump`.
