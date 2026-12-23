# builder with Docker Compose

One Docker host runs the server, its PostgreSQL 18 and the agent, which starts the sandboxes (docs/design.md
B80, B90). `docs/deployment.md` describes the configuration, the sandbox image and, in "Switching to agents", how
an existing deployment moves from M1's executor (`EXECUTION=server`, `compose.server-execution.yaml`) to the
agent. Every command below runs in this directory, `deploy/compose`. An agent on a further host is
`compose.agent.yaml` with `.env.agent.example` (docs/deployment.md, "An agent on another host").

`.env` says which files and profiles every plain `docker compose -p builder ...` takes, so the commands below are
the same on every host:

- A host with its agent: `COMPOSE_PROFILES=agent` (once `BUILDER_AGENT_KEY` is set).
- A host that still runs M1's executor (`EXECUTION=server`):
  `COMPOSE_FILE=compose.yaml:compose.server-execution.yaml`, which gives the server the Docker socket back.

`EXECUTION` is required: an `.env` without it (one from before W8g) fails every command until it names `agent`,
or `server` with the `COMPOSE_FILE` line (docs/deployment.md, "Changes an upgrade needs").

## What runs

| Service | Image | Published |
|---------|-------|-----------|
| `server` | `${BUILDER_IMAGE}:${BUILDER_TAG}` | the API and the WebSocket in plain HTTP on `${BUILDER_BIND}:${BUILDER_PORT}` (loopback by default; container port 8080); metrics on 9090 only inside the compose network |
| `postgres` | `postgres:18`, data in the volume `postgres` | nothing: a sandbox has open egress (B70), so the database is never reachable from the host's ports |
| `agent` (profile `agent`) | the server's image, as `builder agent` under tini | nothing: it dials the server over the compose network; its metrics on 9091 inside it |

The server runs as 1000:1000, the user B70 fixes for the sandboxes, and mounts `/var/lib/builder` at the same
path; it reaches no container runtime. The agent runs as 1000:1000 in the group of the Docker socket
(`DOCKER_GID`), mounts the socket, the host's `/sys/fs/cgroup` read-only and its parts of `/var/lib/builder` at
the same paths, because it hands host paths of workspaces and caches to the sandboxes it starts. The socket gives
the agent control of the host's Docker: treat its container like root on the host. Beyond that both containers
are locked down: a read-only root file system with a `/tmp` tmpfs, no capabilities, `no-new-privileges`.

## First start

```sh
sudo mkdir -p /var/lib/builder/agent /var/lib/builder/cache   # or the DATA_DIRECTORY of .env
sudo chown -R 1000:1000 /var/lib/builder
cp .env.example .env && chmod 600 .env
# fill in .env: BUILDER_TAG (a release tag with its digest), POSTGRES_PASSWORD (openssl rand -hex 32),
# BOOTSTRAP_ADMIN_KEY (openssl rand -base64 32), DOCKER_GID (stat -c %g /var/run/docker.sock)
docker compose -p builder up -d       # postgres and the server
docker compose -p builder ps          # both healthy
curl -s localhost:8080/api/v1/version
# issue the agent's key (below), set BUILDER_AGENT_KEY and COMPOSE_PROFILES=agent in .env, then
docker compose -p builder up -d
docker compose -p builder ps          # the agent healthy too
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

## The agent's key

The agent authenticates with an API key of the role `agent` (design B82), which may do nothing else. Issue it with
an admin key once the server is up; the answer names it once:

```sh
curl -s -H "Authorization: Bearer $ADMIN_KEY" -H 'Content-Type: application/json' \
  -d '{"name":"agent-1","role":"agent"}' https://builder.example.com/api/v1/keys
```

Put it into `.env` as `BUILDER_AGENT_KEY`, add `COMPOSE_PROFILES=agent` and run `docker compose -p builder up -d`. Revoking the key closes the agent's
connection at once (4401); its runs end without the grace (B82).

## Update

```sh
# a release: set BUILDER_TAG in .env to the new tag and digest, then
docker compose -p builder pull && docker compose -p builder up -d   # the server and, with its profile, the agent
# a local build of the checkout this directory belongs to instead of a release
version=$(git describe --always)
(cd ../.. && docker build -f docker/server.Dockerfile --build-arg VERSION="$version" -t builder-server:"$version" .)
# BUILDER_IMAGE=builder-server and BUILDER_TAG=<that version> in .env, then
docker compose -p builder up -d
```

The server migrates the schema at start. Shutdown drains for up to 25 s (`stop_grace_period: 30s`).

## Health and recovery

Every service has a health check: PostgreSQL with `pg_isready`, the server with `server probe`, which asks
its own `/api/ready` from inside the container (the image has no shell), the agent with `builder agent probe`
(its socket to the server, its runtime, its leftovers). The server starts only after PostgreSQL is healthy, the
agent only after the server is.

`restart: unless-stopped` covers a process of the server or PostgreSQL that exits (a crash, an out-of-memory
kill) and a reboot of the host. The agent has `restart: on-failure`, which covers the same for it and leaves it
down once it was drained ([deployment.md](../../docs/deployment.md), "One host after the other"). Neither acts on a failing health check: Docker Compose marks a container that keeps running but
fails its check `unhealthy` and leaves it running. Watch for that state and recover by hand:

```sh
docker compose -p builder ps                                   # STATUS shows (unhealthy)
docker inspect --format '{{json .State.Health.Log}}' builder-server-1   # the last probe results
docker compose -p builder logs --tail 100                      # why: the wide events of the server and the agent, PostgreSQL's log
docker compose -p builder restart server                       # or agent, after the cause is fixed
```

The server's readiness fails while its database does not answer, so check `postgres` first.

## Backup

The state is the volume `builder_postgres` and `/var/lib/builder` (bare repositories, logs, caches). Caches
and run workspaces can be dropped; dump the database with
`docker compose -p builder exec postgres pg_dump -U builder -Fc builder > builder.dump`.
