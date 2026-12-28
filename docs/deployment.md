# Deployment

`builder-server` is one static binary (`ghcr.io/govengers/builder`, `docker/server.Dockerfile`) in an Alpine image
with git and the Docker client, running as uid 1000, configured only through the environment. The image is published
for linux/amd64 only, the one host of version 1 (design B50): on an arm64 host `docker compose pull` fails with "no
matching manifest". It needs PostgreSQL 18
and migrates the schema itself at start, on its leadership's lock session (below); `cmd/migrate` does the same
without serving, holding the same lock: it refuses with "a builder server leads this database" while a server
runs, and a server that starts meanwhile waits for it.
`server probe` asks the running server's `/api/ready` from inside its container and exits 0 when it is ready: the
health check of the compose deployment. The same image carries `builder` (`/builder`), whose `builder agent` is the
host's agent, which executes the runs (design B80, B101; "Switching to agents" below).

## Changes an upgrade needs

- **Agent keys bound to projects (design B175). No step to upgrade; a way back needs one.** An older server ignores
  the list: a bound key is open to every project again, and nothing says so. **Revoke every bound key before going
  back** (the Keys page shows them), and issue new ones after returning.
- **An agent's caches are kept only when marked (design B177). Its first start of this version empties them**, unless
  you mark them by hand before it ("The agent's caches after a host stopped without warning"), so update one host
  after the other. Take the new compose files or manifests too: the agent's stop grace is 90 s now. **Before going
  back to an earlier release: stop the agent, then remove `<data>/agent/caches-used`, then start the earlier one.**
  The earlier release uses the caches and leaves the file as it is, and an agent that still runs writes it again at
  its stop.
- **An upgrade of servers with standbys (`STANDBYS=true`) from a release without the replica routes
  (`/api/v1/replicas/`, design B166) is not rolling: stop all of them once** and start the new release, since a new
  standby has nothing to copy from an old leader. The new release requires `SEAL_KEYS` with standbys.
- **The routes between servers have a port of their own (`REPLICA_ADDRESS`, `:8081`).** A NetworkPolicy or a
  firewall of your own must let the servers reach each other there, or a standby copies nothing. To update from a
  release that served them on the API's port without stopping all servers, keep both ports open between them until
  every server is updated. The example manifests (`deploy/kubernetes`) open the new port only.
- **A command run whose sandbox cannot be prepared goes to another agent (B176). Server and agents may be updated in
  either order:** an older agent says nothing of it, and an older server ignores what a newer one says. **Go back
  to an older server only while no moved run is queued** (`builder api runs list` shows no queued run with `moved`): it
  cannot give such a run to an agent again.
- **A part that needs another (B168). Server and agents may be updated in either order:** such a part goes
  only to an agent that takes files, and ends `errored` while every connected one is older. **Before going
  back to an older server take `needs` out:** it refuses the stored declaration.
- **The server removes the stale locks of its repositories and completes half-made ones (B75). No step for a
  compose or Kubernetes deployment:** an update replaces the container or the pod, so every git of the old server
  has ended before the new one starts. **A binary run without a container:** before the first start of this
  version, end every git process the old server started. An older server's git holds none of the locks the new one
  asks for, so the new one would remove the lock of one that still writes.
- **W8g: `EXECUTION` defaults to `agent`, and `compose.yaml` requires it. An existing compose deployment upgrades,
  in `deploy/compose`, in this order:**
  1. **Add two lines to its `.env`: `EXECUTION=server` and
     `COMPOSE_FILE=compose.yaml:compose.server-execution.yaml`.**
  2. **Take the new `compose.yaml` and `compose.server-execution.yaml` of the version.**
  3. **`docker compose -p builder pull && docker compose -p builder up -d`.**

  It switches only as "Switching to agents" says. With the two lines every plain command takes the override, which
  gives the server its Docker socket back. An `.env` without `EXECUTION` fails every compose command, before any
  container is recreated; a server with `EXECUTION=server` that cannot reach its container runtime refuses to
  start and names `compose.server-execution.yaml`. A bare binary without `EXECUTION` runs with the agents; its
  start says so (the wide event `startup.execution`, `execution.defaulted`, degraded).

## Configuration

| Variable | Default | Meaning |
|----------|---------|---------|
| `DATABASE_URL` | required, sensitive | PostgreSQL connection URL. |
| `DATABASE_MAXIMUM_CONNECTIONS` | `20` | Size of the connection pool (DAT-020), 1 to 1000. |
| `LISTEN_ADDRESS` | `:8080` | Address of the API and the WebSocket (`/api/v1/...`), and of the probes `/api/health` and `/api/ready`. Port 0 takes a free port; the wide event `startup.listen` names it. |
| `METRICS_ADDRESS` | `:9090` | Internal listener of `/metrics` (Prometheus). Never expose it. |
| `REPLICA_ADDRESS` | `:8081` | With `STANDBYS`: the address of the routes between the servers (`/api/v1/replicas/`, design B166), and of nothing else. Only the other servers need it; route no Ingress to it. Without `STANDBYS` nothing listens there. |
| `BOOTSTRAP_ADMIN_KEY` | empty, sensitive | The first admin API key, at least 32 bytes without surrounding spaces, e.g. `openssl rand -base64 32`. Stored as its SHA-256 only while no active admin key exists; never logged. A start without an active admin key and without this variable fails. |
| `ALLOWED_ORIGINS` | empty | Comma-separated origins besides the server's own that a browser may call it from: its WebSockets and its writes, which carry the UI's session cookie. Every origin listed here is trusted to act as whoever is signed in to the UI, with that key's rights; list only origins you control. Empty allows only the server's own origin. |
| `OIDC_ISSUER` | empty | The identity provider's issuer URL, https (http on a loopback host only). With the three below it turns single sign-on on; only some of the four set stop the start. See "Single sign-on". |
| `OIDC_CLIENT_ID` | empty | The client's id at the provider. |
| `OIDC_CLIENT_SECRET` | empty, sensitive | The client's secret; the client is confidential. |
| `EXTERNAL_URL` | empty | The origin browsers reach the UI at, e.g. `https://builder.example.com`; no path. |
| `OIDC_ADMIN_ROLE` | `builder-admin` | The client role that signs a person in as admin. |
| `OIDC_MEMBER_ROLE` | `builder-user` | The client role that signs a person in as member. |
| `DEVELOPMENT_LOGS` | `false` | Wide events for a terminal instead of JSON lines (LOG-013); never in a deployment. |
| `READINESS_DELAY_SECONDS` | `5` | Seconds `/api/ready` answers 503 before the drain starts, so a load balancer stops sending; 0 to 10. Delay and drain together end within 25 s. With `STANDBYS=true` there is no delay (see [Shutdown](#shutdown)). |
| `DATA_DIRECTORY` | `/var/lib/builder` | Absolute path of the host's data (layout below). Mount it at the same path on the host and in the server's container: the server hands its paths to the Docker daemon as bind mounts. |
| `DOCKER_BINARY` | `docker` | The container runtime's command line (Docker or a compatible one), found on `PATH`. |
| `DOCKER_ENGINE_API` | `false` | The image digest of a queued run's answer lookup (design B74) is one request to the runtime's Engine API instead of a process of the command line, about 60 ms less on a run's way to its slot (B99); the compose file sets `true`. The server resolves one engine at its start, `DOCKER_HOST`'s `unix://` socket, else `/var/run/docker.sock`, and runs every command line pinned to it (`DOCKER_HOST` set, `DOCKER_CONTEXT` removed), so no context, now or later, sends a call elsewhere. A host that is no unix socket, a TLS setting, or a `DOCKER_BINARY` other than `docker` refuses the start. |
| `RUNS_AT_ONCE` | `4` | Runs executing at once (design B71); the rest wait `queued` for their turn ("Sharing the slots between projects"). |
| `EXECUTION` | `agent` | Who executes the runs (design B80): `agent`, the agents over their socket, each run given to an agent with a free slot (B83, B84), or `server`, M1's executor in the server's process, which needs the Docker socket (`compose.server-execution.yaml`) and refuses to start without a reachable runtime; `compose.yaml` requires the variable; `DOCKER_*`, `RUNS_AT_ONCE` and `SANDBOX_*` count only for `server`, the agent has its own (docs/cli.md). Read "Changes an upgrade needs" before an upgrade. |
| `AFFINITY` | `true` | With `EXECUTION=agent`: a run goes back to the agent that last executed its project's recipe, whose caches are warm, unless that agent has more than 2 busy slots above the emptiest one that could take it (design B155). Kept in memory, so a restart forgets it; it never makes a run wait. `false` routes by image and free slots alone; the `run.assign` event's `assign.affinity` (`kept`, `moved`, `none`) is reported either way. |
| `SANDBOX_CPUS` | `4` | CPUs of one sandbox (`--cpus`). |
| `SANDBOX_MEMORY_MEBIBYTES` | `8192` | Memory of one sandbox, without swap; a command over it is killed and its run `errored`. |
| `SANDBOX_PROCESSES` | `4096` | Processes of one sandbox (`--pids-limit`). |
| `SANDBOX_TMPFS_MEBIBYTES` | `4096` | A tmpfs at `/tmp` in every sandbox (design B70, B90), so a job's temporary files (`go test`'s binaries, `t.TempDir`) stay off the host's disk; 0 for none, at most half of `SANDBOX_MEMORY_MEBIBYTES`, else the start fails. Its pages are charged to the sandbox's memory: what a job keeps in `/tmp` its processes no longer have, and a job over `SANDBOX_MEMORY_MEBIBYTES` in all is killed for memory and errored, so a job green before can end errored; raise the memory with the tmpfs. A job that fills the tmpfs fails on its own (no space left on device), red. |
| `PACK_MAXIMUM_MEBIBYTES` | `500` | Largest pack one push may send (`receive.maxInputSize`, design B65). |
| `WORKSPACE_MAXIMUM_MEBIBYTES` | `2048` | Largest sum of file sizes of a run's checkout (design B71); a larger tree is counted once at intake and `errored` before it is offered or becomes a base (B92): a small pack of compressible blobs or deltas unpacks huge. |
| `WORKSPACE_MAXIMUM_FILES` | `200000` | Most files of a run's checkout (B71), checked the same way. The two bounds count the files' contents only; a workspace also holds the fetched pack and the file system's overhead per file, so give the data directory about twice `WORKSPACE_MAXIMUM_MEBIBYTES` per run executing (`RUNS_AT_ONCE`), besides the caches and the logs. |
| `WAITING_DEADLINE_SECONDS` | `600` | A run still waiting for its push this long after its request is cancelled, "no push received" (design B66). |
| `BLOBS_MAXIMUM_GIBIBYTES` | `20` | Total of the files runs put through the server, a file once per project (B144); parts' files go 24 hours after their split run ended whatever the total. Above it the files of ended runs go, oldest run first, kept every 10 minutes; open runs' files never, so the total can be passed for a while. A run whose files went no longer answers a run that would be given them: that one executes. 20 GiB is as much as the free space floor below; raise it where the data volume has room. `0` is no total; a negative value stops the server at its start. |
| `BLOB_DISK_FLOOR_GIBIBYTES` | `20` | Free space of the data volume an upload of a test binary leaves at least (B144): below it the upload is refused (507) and the build ends `errored`. `0` leaves no floor; a negative value stops the server at its start. |
| `AGENT_GRACE_SECONDS` | `75` | How long after the end of an agent's connection (or the leader's own acquisition) the leader gives the agent's runs away, at least 75 (design B85), with `STANDBYS=true` 150 to 600; `welcome` tells it to the agents, and with standbys also their self-fence, 30 s shorter. A units run that no agent can take ends after twice this, 150 s by default (B143). |
| `STANDBYS` | `false` | Whether other servers wait to take over: the agents then fence themselves 30 s before the grace and dial at least every 5 s, the server never waits for its standard error (up to 8 MiB of lines are queued, what does not fit is dropped, counted and told; design B173), a server paused for 20 s closes their sockets, and a new leader waits 45 s longer before it gives runs away. Needs `AGENT_GRACE_SECONDS` of 150 to 600. Lowering the grace, or switching this off, takes effect on when runs are given away only once a server starts while no agent holds unfinished work, so late on a busy installation (design B85). After a takeover a log that no server has whole says how much of it was lost (design B163). |
| `POD_ADDRESS` | (empty) | The host or IP at which the other servers reach this one; with `STANDBYS` it is reported with the port of `REPLICA_ADDRESS`. Empty, or without `STANDBYS`: none is reported. Needed, as an IP address, with `LEADER_SERVICE`. |
| `LEADER_SERVICE` | (empty) | In a cluster: the Service, without a selector and with one port, whose EndpointSlice the leader writes so that its clients reach it (design B164); it needs the pod's `POD_ADDRESS` and `POD_NAMESPACE`, and the port is `LISTEN_ADDRESS`'s. Empty: no address is written, for standbys outside a cluster. |
| `POD_NAMESPACE` | (empty) | The namespace of `LEADER_SERVICE`, the pod's own. |
| `TIME_ZONE` | `UTC` | The IANA time zone whose day the Live page's figures count as "today" (design B43) and the Insights page's rollups count by (B118), e.g. `Europe/Berlin`. The image carries the zone database. A change computes the rollups of the whole retention again after the next start. |
| `FACT_RETENTION_DAYS` | `365` | How long the fact records of finished runs are kept (design B41), 1 to 3650: the fact records' maintenance, daily at `HOUSEKEEPING_AT`, drops the day partitions of `run_facts` that end before the oldest retained day of `TIME_ZONE` begins, and the Insights rollups of the days before it (B118). |
| `ANSWER_MAXIMUM_AGE_HOURS` | `168` | The oldest green run that may answer a run of the same tree, recipe and image from the record (design B74), 1 to 8784: an answer never outlives its evidence for ever. |
| `CACHE_PROJECT_MAXIMUM_GIBIBYTES` | `10` | Bound of a project's image caches, `go-build` and `golangci-lint` of every image together, in the disk's blocks (design B70), 1 to 10240. With `EXECUTION=server`, every 15 minutes (and at each housekeeping pass) the oldest entries of a project over it, untouched for an hour, are evicted down to 90 %, also while runs of the project execute; with agents the caches are theirs, and each agent bounds its own the same way by its own `CACHE_PROJECT_MAXIMUM_GIBIBYTES` (`builder agent`, default 10). Go trims its own cache (results unused for 5 days), so without the bound a busy project holds a week of builds: this repository's own project peaked at about 23 to 37 GiB. A project then holds at most its bound plus what it builds in 1 hour 15 minutes (a project measured under 80 % of its bound is walked again only after an hour, then every 15 minutes). A run that lasts long (a recipe's timeout may be up to 24 hours) holds back the eviction of the entries of its image that turned an hour old after it began, so for as long as it runs the project can grow past the bound plus 1 hour 15 minutes of builds. Plan the disk for: projects × (bound + one day's growth, for a stopped server) + the downloads (`go-mod`, `bun`) + repositories and logs; for example, a 256 GB disk with 5 busy projects at the default plans about 5 × 24 GB = 120 GB for image caches alone. Raise the bound for a busy project with a large build (many packages, many test variants), or it rebuilds what the eviction took. |
| `RUN_RETENTION_DAYS` | `30` | Days after its end a run keeps its files (`runs/<run id>/`, the log) and its ref `refs/accepted/<run id>` (design B75), 1 to 3650. The run's record stays. |
| `HOUSEKEEPING_AT` | `03:30` | Time of day, `HH:MM` in UTC, of the daily housekeeping pass (B75) and of the fact records' maintenance (B41), two jobs of their own. A pass also runs after every start, once the reconciliation is done. |
| `SEAL_KEYS` | empty, sensitive | The key ring that seals the origins' credentials and webhook secrets at rest (design B110, EVT-006): comma-separated `<ID>:<base64 of 32 bytes>`, the first key seals, every key opens; rotate by putting a new key first and keep the former key in the ring until no stored secret uses it (nothing reseals yet: a follow-up of W5b1 in `docs/plan.md`). An installation leaves SEAL_KEYS once no project holds a sealed value: `clearOriginCredential` and `clearOriginWebhookSecret` (or `clearOriginUrl`) remove them. Required once a project holds an origin secret: the start opens one stored secret per key ID in use and refuses to start without `SEAL_KEYS`, or with one that lacks such a key or holds another key under its ID, naming the key IDs, never a key; a key that only a former webhook secret names (up to 24 hours after a rotation) is not needed, and the start's `startup.seal_keys` event reports it degraded. Generate a key with `openssl rand -base64 32`. |
| `ORIGIN_ALLOWED_NETWORKS` | empty | Comma-separated networks (CIDR) the origin relay may reach (design B110): empty, every public address and no private one; set, only these, private ones among them. An installation with an internal origin and a public one lists both, each network as an entry of its own: an entry that holds private and public addresses at once (`0.0.0.0/0`, `::/0`, `10.0.0.0/7`) is refused at start, the entry named, so no public entry opens a private network. Private here: RFC 1918, unique local (`fc00::/7`), shared address space (`100.64.0.0/10`) and benchmarking (`198.18.0.0/15`); an entry wholly inside them and the reserved ranges is a private one. Loopback, link-local and the metadata addresses stay refused. Every public address plus one internal network: see the example below the table. |
| `ORIGIN_FETCH_INTERVAL_SECONDS` | `10` | Seconds between two fetch starts of one project (design B112); requests in between set one pending flag. |
| `ORIGIN_PACK_MAXIMUM_MEBIBYTES` | `1024` | The pack limit P of a fetch (design B111): every limit derives from it: CPU 60 s + 0.75 s/MiB and address space 1 GiB + 4 MiB/MiB per git process, the fetch's budget 240 s + 2 s/MiB, the scratch quota twice P, the relay's answers P + 64 MiB. At the default a first fetch of up to 1 GiB and about 3 million objects of history. |
| `ORIGIN_MAXIMUM_BRANCHES` | `10000` | Most branches of one step of a fetch (protected, other); more end the step `bounded`. |
| `ORIGIN_FETCHES_AT_ONCE` | `2` | Fetches running at once over all projects; the others wait in the order they were asked for. Each reserves the scratch quota on the data volume before it starts. |
| `TRUST_MAXIMUM_COMMITS_PER_BRANCH` | `50000` | Commits of a protected branch's first-parent chain the trust index covers, newest first (design B114); an older commit's tree reads `snapshot`. |
| `TRUST_MAXIMUM_COMMITS` | `200000` | Commits the trust index covers per project, at least `TRUST_MAXIMUM_COMMITS_PER_BRANCH`: beyond it the other protected branches' oldest go first, the default branch's newest stay (design B114). The index is in the leader's memory, roughly 150 bytes a commit. |
| `ORIGIN_REPOSITORY_MAXIMUM_MEBIBYTES` | `8192` | Bound of a project's repository's present object bytes for an import (design B111); the unprotected branches' step leaves one pack limit free for the protected one. Raise it until collection (W17b) lowers a repository's size. |
| `SESSION_INSECURE_COOKIE` | `false` | `true` drops the `Secure` attribute of the UI's session cookie. Only for a UI served over plain HTTP on a host other than `localhost`, where a browser drops a `Secure` cookie and every sign-in loops; behind TLS keep it `false`. |

Every public address plus one internal network (here `10.20.0.0/16`): `0.0.0.0/0` and `::/0` hold the private
networks too, so the public space is listed as the 46 IPv4 and 7 IPv6 networks around them (the reserved ranges
among them stay refused by the relay), then the internal network:

```sh
ORIGIN_ALLOWED_NETWORKS=0.0.0.0/5,8.0.0.0/7,11.0.0.0/8,12.0.0.0/6,16.0.0.0/4,32.0.0.0/3,64.0.0.0/3,96.0.0.0/6,100.0.0.0/10,100.128.0.0/9,101.0.0.0/8,102.0.0.0/7,104.0.0.0/5,112.0.0.0/4,128.0.0.0/3,160.0.0.0/5,168.0.0.0/6,172.0.0.0/12,172.32.0.0/11,172.64.0.0/10,172.128.0.0/9,173.0.0.0/8,174.0.0.0/7,176.0.0.0/4,192.0.0.0/9,192.128.0.0/11,192.160.0.0/13,192.169.0.0/16,192.170.0.0/15,192.172.0.0/14,192.176.0.0/12,192.192.0.0/10,193.0.0.0/8,194.0.0.0/7,196.0.0.0/7,198.0.0.0/12,198.16.0.0/15,198.20.0.0/14,198.24.0.0/13,198.32.0.0/11,198.64.0.0/10,198.128.0.0/9,199.0.0.0/8,200.0.0.0/5,208.0.0.0/4,224.0.0.0/3,::/1,8000::/2,c000::/3,e000::/4,f000::/5,f800::/6,fe00::/7,10.20.0.0/16
```

## Single sign-on

People sign in to the UI at an OpenID Connect provider (authorization code flow with PKCE) and need no API key
(design B159). Scripts, the CLI and agents keep their keys.

At the provider, create a confidential client with the redirect URI `EXTERNAL_URL/auth/oidc/callback` and two
roles of the client, `builder-admin` and `builder-user` (or the names in `OIDC_ADMIN_ROLE` and
`OIDC_MEMBER_ROLE`), in the access or the ID token as Keycloak puts them (`resource_access.<client>.roles`).
A person with neither role is refused.

- A person's first sign-in makes a row on the Keys page, badge "single sign-on". Revoking it ends that person's
  sessions at once and for good: the same person cannot sign in again. A row never counts as an admin key, so
  keep one real admin key.
- A role taken away or added at the provider counts from the person's next sign-in, at most 12 hours later (a
  session's lifetime); from that sign-in on it counts at once: a session of the former role is refused and its browser
  signs in again. A sign-in that finds no role
  at all ends the person's sessions, sockets and log streams at once, until a sign-in finds one again. To end a
  session without a sign-in, revoke the person, which is permanent.
- Signing out ends builder's session, not the provider's.
- The provider is reached at the first sign-in, so the server starts and serves keys while it is down.
- The session cookie is `SameSite=Lax` with single sign-on, `Strict` without.
- The row is bound to the issuer URL and the subject: another spelling of `OIDC_ISSUER` makes new rows.

## Endpoints

| Path | Port | Authentication |
|------|------|----------------|
| `/api/v1/...` (REST), `/api/v1/socket` (WebSocket) | `LISTEN_ADDRESS` | `Authorization: Bearer <API key>` or `X-API-Key` |
| `/api/v1/version` | `LISTEN_ADDRESS` | none |
| `/api/v1/runs/{id}/log?offset=N` (WebSocket, design B72) | `LISTEN_ADDRESS` | `Authorization: Bearer <API key>` |
| `GET /git/<project>.git/info/refs?service=git-receive-pack`, `POST /git/<project>.git/git-receive-pack` (design B64) | `LISTEN_ADDRESS` | HTTP basic: the run id and its push token |
| `POST /api/v1/hooks/projects/{project}/origin` (design B112) | `LISTEN_ADDRESS` | the delivery's signature under the project's webhook secret: GitHub's `X-Hub-Signature-256` or Standard Webhooks; 401 for every failure, 503 from a standby |
| `HEAD`, `GET`, `PUT /api/v1/agents/blobs/<sha256>?assignment=<id>` (design B144; a `PUT` with `name` and `executable` besides) | `LISTEN_ADDRESS` | HTTP basic: the user `agent` and the agent key that holds that running assignment |
| `GET /api/v1/agents/objects/<project id>.git/info/refs?service=git-upload-pack`, `POST /api/v1/agents/objects/<project id>.git/git-upload-pack` (design B134) | `LISTEN_ADDRESS` | HTTP basic: the user `agent` and an agent key that holds a running assignment of the project; git protocol version 2 |
| `/api/health` (liveness), `/api/ready` (readiness) | `LISTEN_ADDRESS` | none |
| `/metrics` | `METRICS_ADDRESS` | none; internal only |

A missed delivery costs little: a run with `--ref` of a commit the mirror lacks makes the server
fetch the origin and waits for it (design B113). A run of a commit that exists nowhere ends
`errored` after one successful fetch. While the origin cannot be reached such runs wait, the fetch
tried again every minute, until `WAITING_DEADLINE_SECONDS` ends them with the reason.

Upgrade the CLIs with the server. A CLI from before does not know the reason behind the colon, so while the
origin cannot be reached it does not push the commit of a `--ref` run itself; the run ends `errored`.

## Metrics

`/metrics` serves Prometheus' text format; `deploy/prometheus/` holds a scrape configuration and alert rules to
start from (MET-008); `just alerts-test` tests rules with promtool. With several hosts the scrape configuration lists
every host's agent; an agent of another host publishes `/metrics` on loopback unless `AGENT_METRICS_BIND` names a
private address Prometheus reaches. `/metrics` has no authentication, and a sandbox's egress is open: bind a
private address only, never a public one. A port Docker publishes passes by the host's `INPUT` rules, ufw's
included; restrict it in the `DOCKER-USER` chain or in a firewall outside the host. The series that say how builder is doing, all prefixed `builder_`:

| Metric | Labels | Meaning |
|--------|--------|---------|
| `runs_finished_total` | `kind`, `verdict` | runs executed to their end (`green`, `red`, `errored`, `cancelled`, `stopped`, and `ended_elsewhere` for an execution whose run another hand finished meanwhile: a run that ended before its start, or B81's stated limit of a forbidden copy, B66). Its label set grew by `kind` in W7 (it had `verdict` only): a query that summed it by `verdict` still works. Every label is a closed set (MET-004); a project's numbers come from the fact records and the live figures |
| `runs_stage_duration_seconds` | `stage` | how long a finished run spent in each stage of design B8 (`request`, `push`, `intake`, `queue`, `slot`, `checkout`, `prepare`, `image`, `network`, `container`, `events`, `start`, `launch`, `command`, `remove`, `assign`, `deliver`, `report`, `record`), and `verdict`: from its request to its verdict |
| `runs_execution_duration_seconds` | `verdict` | from a run's slot to its verdict |
| `runs_log_bytes` | | a finished run's log size |
| `runs_executing`, `runs_waiting_for_slot`, `runs_slots` | | slots in use, queued runs without a slot (the queue depth), and `RUNS_AT_ONCE` |
| `git_pushes_total` | `outcome` | pushes by outcome: `accepted`, `refused`, `late`, `failed` |
| `git_push_bytes` | | the bytes of an accepted push |
| `sandbox_failures_total` | `class` | runs that ended errored before their command ran, refused at their intake (B92) or failed at their execution, by class: the infrastructure's `image_missing`, `not_started`, `out_of_memory`, `lost`, `infrastructure`, and the tree's `commit_not_found`, `submodules`, `workspace_too_large`, which the infrastructure alert leaves out. With the agents only the intake's refusals count here (TODO.md) |
| `execution` | `mode` | 1 for the server's `EXECUTION` (`agent` or `server`), 0 for the other: the alerts tell a server with agents from one without |
| `agents_connected` | | agents with a current connection to the leader (B82) |
| `agents_absent` | | agents with a key that is not revoked, not forgotten since their last connection, and no current connection to the leader (B152). An agent that is gone for good is forgotten (Fleet page) or its key revoked |
| `agents_absent_seconds` | | for how long the one of them that is absent the longest has been so without a break, as this leader saw it (a new leader counts anew); the alert `BuilderAgentGone` fires above 600 |
| `agents_unprepared` | | connected agents that hold their slots back because their sandboxes cannot be prepared (design B176) |
| `runs_lost_total` | `reason` | runs the leader ended for a lost agent or an agent that did not report (B85, B86) |
| `settled_uncopied_total` | | with `STANDBYS=true`, agents told to forget a log after 5 s without a standby that had it on its disk (design B166): a standby is behind |
| `output_dropped_lines_total` | | with `STANDBYS=true`, lines of the server's output dropped because standard error did not take them and the queue was full (design B173) |
| `change_feed_errors_total` | | lost connections and dropped notifications of the record's change feed |
| `origin_fetches_total` | `outcome`, `step` | steps of the origins' fetches (design B116): `published`, `unchanged`, `failed`, `bounded`, `discarded`, `no_room`; a fetch refused its start or failed before its steps counts in both steps |
| `trust_index_commits` | | marks the trust index holds over all projects (design B114), at most `TRUST_MAXIMUM_COMMITS` per project |
| `trust_withdrawals_total` | | protected branches whose marks a publication (a move that is not forward, a deletion) or a forced delivery withdrew |
| `origin_stale_seconds` | `project`, `step` | since when a project's mirror of a step is stale, computed at each scrape: after the retry ladder ran out (B112); no series while it is not, and none for a project whose origin is no longer mirrored |

## Fact records

Every finished run gets one row in `run_facts` (design B41) after its verdict is out: its project, recipe, kind,
caller key, verdict, whether it was answered from the record, image digest and server version, and the
milliseconds of every stage with the pack, checkout and log sizes. The table is partitioned by the UTC day the run
finished; the server creates today's partition and the next seven days' at its start and daily at `HOUSEKEEPING_AT`, and drops the days
past `FACT_RETENTION_DAYS`, at most seven a run, one maintenance at a time (an advisory lock), its waits bounded.
It works in steps of at most 10 000 rows, each a transaction of its own: the default partition's expired rows go
first; then each day whose rows the default partition caught is staged in its own table, not attached yet (a new
row of that day goes straight into it), its rows move there in batches, the default partition gets a CHECK that
excludes the day and has it validated under a lock writers pass, and the day is attached under a short lock that
scans nothing; then the expired days are dropped. A maintenance that stops keeps what it finished, and the next one
resumes there; a day that fails leaves the other days to go on. The facts are written by a writer of their own,
never on the dispatcher's way; a fact it could not write (a failed batch, a stopped server, a lost change) is written
by the catch-up, which looks for every finished run within the retention without one, at the start, after every
reconnect to the database's change feed and daily; a staged day counts as holding its facts until it is attached.
A run whose fact still fails is skipped and logged (`facts.skipped` on the `facts.catch_up` event); the catch-up goes
on with the others, fails, and runs again after a backoff of ten seconds up to ten minutes. Read the view `run_facts_all` (`run_facts` and the days staged at that moment, each fact once) from a read-only role granted `SELECT ON run_facts_all` and `EXECUTE ON FUNCTION builder_run_facts_staged_rows()`, nothing else (and, for a units run's facts, `SELECT ON unit_attempt_facts_all` and `test_facts_all` with `EXECUTE ON FUNCTION builder_unit_attempt_facts_staged_rows()` and `builder_test_facts_staged_rows()`, design B129): the staged days are read as the view's owner, and no other role may call the function. A read concurrent with a day's maintenance can miss rows of that day, never count one twice: a statement planned before the day's attach commits and run after it, and a `REPEATABLE READ` transaction whose snapshot predates the day's drain and that reads it after its attach (PostgreSQL prunes the default partition, which that snapshot still sees the rows in, for a filter on `finished_on`); a statement or transaction that starts after the attach sees the whole day. Nothing in builder reads it back.

## What the server's container needs

- **Docker Engine 29.6.1 or later** for a reliable verdict on a kill for memory (design B63): an older engine
  can lose such a kill, and the run then reads `red` with exit status 137 instead of `errored`. The server
  reads the engine's version at its start and says so once (the wide event `startup.runtime`, degraded, and
  the gauge `builder_runtime_memory_kills_reported` at 0); it runs every run either way.
- **The Docker socket** (`/var/run/docker.sock`) mounted, and its group added to the server's user:
  `--group-add "$(stat -c %g /var/run/docker.sock)"`. Whoever holds the socket controls the host; only the
  server gets it, never a sandbox (design B70).
- **`/bin/sh`** in the image (Alpine's busybox): every git process of a fetch gets its address-space limit from `sh`'s `ulimit -v`, so that no Go runtime runs under it (design B111). An image without it reports the mirror unavailable at the start (`startup.mirror`).
- **The image's entry point as it is:** `tini` runs as PID 1 and starts the server as its child, so the orphans
  of the git calls the server runs in a process group of their own (their descendants go to PID 1 when the
  group's leader ends) are reaped; a server that ran as PID 1 itself kept them as zombies for its life. tini
  forwards SIGTERM and passes the server's exit status through. Whoever replaces the entry point
  (`--entrypoint`, a Kubernetes `command`) runs `/sbin/tini -- /server` or adds `--init`.
- **The data directory** at the same absolute path on the host and in the container, owned by uid 1000 (the
  server's and the sandbox's user): `-v /var/lib/builder:/var/lib/builder`. Create it before the server and
  the agent start, and make its creation durable (a volume compose or the operator made, on a file system that
  survives a crash): the agent's kept outcomes and releases sync their path up to the data directory and rely on
  it being there after a crash (design B80, B86). Its layout:

  ```
  git/<project id>.git         bare repository of a project's git remote
  hooks/pre-receive            the hook the server writes at every start (design B65)
  installation-id              this installation's id, written at the first start; containers carry it
  lock                         held by the one server that uses the directory; a second one waits for it, a standby
  runs/<run id>/log            the log, kept for RUN_RETENTION_DAYS after the run ended (design B75)
  runs/<run id>/workspace      the checkout, removed after the run
  cache/<project id>/<name>    the download caches go-mod and bun, at /cache/<name>
  cache/<project id>/images/<sha256 of the image's digest>/<name>
                               the caches go-build and golangci-lint of one image, at /cache/<name> (design B70)
  trash/<id>                   what housekeeping removes, moved here first and removed here (design B75)
  ```

A restored or copied data directory carries the original's `installation-id`. A copy must never run beside the
original: delete the copy's `installation-id`, so it gets an id of its own, and give it a database of its own (the
database refuses a server of another installation, design B81). Two servers with one id would remove each other's
sandboxes and end each other's database sessions.

- **Egress of the sandboxes is open** in M1 (design B70): do not publish PostgreSQL or another private service on
  a network the sandboxes reach.
- The images the projects name, or access to their registry: a missing image is pulled once, a run whose image
  cannot be pulled is `errored`.

The projects' repositories use SHA-1 object ids. A caller whose repository uses SHA-256 is refused by its own git
after the discovery, with "the receiving end does not support this repository's hash algorithm": the server
advertises `object-format=sha1`, and the push never reaches it.

The bounds of M1 are the pack's size, the tree's size and its file count (design B71); there is no quota on the
file system, so put the data directory on a volume of its own, where a full disk stops builder and nothing else.
The files agents pass to each other (design B144) live in `blobs/` of the data directory, at most 4 GiB per run;
the server refuses an upload that would leave the volume under 20 GiB free, so give it that much beside what the
runs need.

With `STANDBYS=true` every standby holds a copy of the repositories and of these files (design B166), so give
each server's data directory the same room. Only the leader sweeps and keeps the files' total; a standby removes
what the leader removed. Under `BLOB_DISK_FLOOR_GIBIBYTES` of free disk a standby gives up its copies of files and
of old logs, never repositories, and counts as not complete until there is room again. After a restart a standby reads every object of its repositories once before it counts
as complete, which takes minutes for a big one (measured on a laptop: 1.45 million objects in 600 MiB, 5.5
minutes, two repositories at a time).

Housekeeping (design B75) keeps the data directory bounded: a pass daily at `HOUSEKEEPING_AT` and after every
start removes the files of every run that ended more than `RUN_RETENTION_DAYS` ago (`runs/<run id>/` with its log)
and its refs, the directories under `runs/` that no run owns, the workspaces ended runs left, the caches of
projects that no longer exist, the files between agents that no run names any more, and of living projects the caches of images they left: an image's `go-build` and
`golangci-lint` go 2 days after their last use, never while a run uses them, and never the project's newest (the
image a run used last); the project-level `go-build` and `golangci-lint` of a server before the split per image
go at the first pass (design B70). With `EXECUTION=agent`, a living project's caches are the agents' (each agent lays them out below its own data directory as above: the downloads per project, `go-build` and `golangci-lint` per image, design B90) and the server's housekeeping leaves them alone; every image switch adds a set to an agent's `cache/<project id>/images/` (a cold `go-build` of this repository takes about 700 MB, with `-race` and the linter's cache about 1 to 2 GB per image, per project, per agent), and each agent sweeps its own every hour by the server's rule: an image's caches 2 days after their last use (the start of the newest sandbox that mounted them), never while one of its sandboxes mounts them, never the project's newest; it removes the per-project `go-build` and `golangci-lint` it kept before this layout at once, and the event `execute.cache_sweep` says how many directories a sweep removed. Every 15 minutes each agent also bounds a project's image caches to its own `CACHE_PROJECT_MAXIMUM_GIBIBYTES` (default 10, 1 to 10240) by the server's rule (oldest entries untouched for an hour first, down to 90 %, never an entry a sandbox executing now may have read), and the event `execute.cache_bound` names each project's eviction; plan an agent's disk like the server's, projects × (bound + one day's growth). The rule holds while every sandbox mounts its caches at its start: once agents pool ready sandboxes (W9b), a pooled sandbox mounts an image's caches long before its run, and the pool's claim must note the use. A deleted project's caches stay on the agents (the agent does not know the record) until an operator removes `cache/<project id>/`. After a switch from `EXECUTION=server` to `EXECUTION=agent`, the server's own `cache/<project id>/images/` stays until an operator removes it by hand. A base that left the newest 50 stays hidden for 2 hours, and a run with `--ref` holds
its commit until its own files go. The run's record stays and says it with `filesPrunedAt`; `builder log` of such a
run says the log was pruned and exits 4. An admin starts a pass with `builder api run-housekeeping`; a worker takes it
within a minute. One pass runs at most 30 minutes and marks at most 10 000 runs; the next pass continues. Every push
lands as a pack; once a repository holds more than 32, a consolidation (`git repack --geometric=2`) merges them. The
metrics `builder_housekeeping_*` and `builder_data_directory_bytes` say what it removed and what is left.

An entry housekeeping moved into `trash/` that turned out not to be the one it decided on is kept there as
`<id>.replaced` and counted in `builder_housekeeping_quarantined_entries`: something replaced a directory of the
server's while a pass removed it. Look at it, then delete it by hand; no pass removes it.

Write refs into a project's repository by hand only with the server stopped: the server removes ref locks of writers that
do not hold its `builder-refs.lock`.

From W17b each pass also collects the git objects that no ref reaches any more and that are older than 2 hours
(design B117), one repository at a time in a window of at most 120 s plus 0.25 s per MiB of the repository's packs:
about 6.5 minutes at 1 GiB, 36 minutes at the mirror's ceiling of 8 GiB. During it that repository's intakes, origin
fetch steps, checkouts and the agent's fetches wait, and its pushes are answered 503 after 20 s with the window's end.
The refused run's deadline moves past that end, so the CLI's push again at that end lands once the window ended, when
that end is within 30 minutes of the push's start; when it is later (a repository over about 6.5 GiB of packs, or a window
that waits for work in flight), `builder run` stops at once with "the project's repository is under maintenance until
<time> at the latest" and exit code 5, and the run ends `errored` with that time. Windows longer than 10 minutes (packs over about
1.8 GiB) run only after the daily pass at `HOUSEKEEPING_AT`; choose that hour for the least pushing. A window needs free space of twice the repository's pack bytes and about 1 KiB of memory per object (the
container's memory limit counts); without them the repository is skipped (`no_room`). A repository with git work in
flight for 30 s is skipped (`busy`) and taken first in the next pass; after 3 such passes its window runs in a job of
its own and waits longer. A repository too large for a pass (over about 6.5 GiB of packs) always gets a job of its
own after the pass. Between passes a repository grows by what its runs change, as a snapshot on a base is sent as the
difference to it; watch `builder_data_directory_bytes{kind="git"}`, `builder_git_collection_freed_bytes_total`,
`builder_git_collections_total` by result, `builder_git_hold_wait_seconds` and
`builder_git_hold_failures_total` by kind (a push's 503 counts as `push`) and `builder_git_collection_oldest_failing_seconds` (alert
`BuilderCollectionFailing` over 3 days; the pass's wide event `housekeeping.collections` names the repository).

What still grows: the runs' records in PostgreSQL (housekeeping never deletes a row) and the caches of the image a
living project uses (`cache/<project id>/`), which Go trims on its own (build and test results unused for 5 days)
and `CACHE_PROJECT_MAXIMUM_GIBIBYTES` bounds; the downloads (`go-mod`, `bun`) grow with the modules and packages used. Watch `builder_data_directory_bytes{kind="cache"}`. The result store of units (design B122)
grows too until its pruning, a follow-up of W17: `unit_results`, one row per full key and trust that was ever stored
(rows past `ANSWER_MAXIMUM_AGE_HOURS` are never read again), and `unit_input_sets`, one set of up to a megabyte per
stored execution.

A sandbox whose removal fails is removed again, with backoff, while the server runs; its run keeps its slot
meanwhile, so a runtime that cannot remove containers at all ends with every slot taken. A restart removes
every container and network of this server (labels `builder.run` and `builder.instance`) before it dispatches
anything; a leftover it cannot remove keeps a slot, is tried again on a timer, and `/api/ready` answers 503 with
the check `sandboxes` failing until it is gone.

## The database and the leadership (design B81)

Prerequisites of version 1:

- **A direct connection to PostgreSQL**, 14 or later (builder's schema needs 18). No connection pooler in between:
  a pooler in transaction or statement mode shares sessions between processes, renames or drops their
  `application_name` and breaks the session advisory lock the leader holds.
- **A database that never loses an acknowledged commit**: one instance, or synchronous replication. A failover
  to an asynchronous replica can lose the epoch's raise and a run's assignment.
- The server's role may end its own sessions (`pg_terminate_backend`): every session of the server carries
  `application_name = builder:<installation id>:<process id>`, and the leader ends those of a former process
  before it reconciles.

**A primary that hangs** (CloudNativePG). The operator waits without end for a primary whose PostgreSQL stands still or
whose disk does not write, and the server waits with it. The example's cluster
(`deploy/kubernetes/overlays/example-server`) therefore replaces the liveness and readiness probes of its instances by
`database-probe.sh`, with the annotation `cnpg.io/podPatch` (`database-probe.yaml`, which `just generate` writes from
the script): probes run 10 s apart, three failures make the instance not ready, four end it, and the operator promotes
another. It does so only once no replica's receiver is connected to the primary, and while a thread of the instance's
first process hangs in the disk, the kernel leaves PostgreSQL running when the container ends. The readiness probe that
fails for the third time over a write therefore kills PostgreSQL's processes in the container itself, before the
container is ended. Applying it, and every change of the script, replaces the instances one by one. At every update of
the operator compare its probes with the script: where the container, a path, the port or the scheme of its probes
changed, the patch no longer applies and no new instance pod is made until it is fitted or removed: an instance lost
meanwhile stays lost. The script is tested against PostgreSQL in a container (`just test-database-probe`). It was tried
three times in a kind cluster with operator 1.30.3 and the primary's disk frozen for 180 s: another instance took the
first commit 59 to 65 s after the freeze, while the disk still hung. On a disk that took over 7 s for each write it
ended nothing: a write that ends within its own probe is never looked at. While a disk is that slow, each write that
outlasts its probe leaves an ended `dd` in the container, about 6 a minute, since the container's first process collects
only ended processes called `postgres`; each takes a process number until the instance's pod is restarted. Where the
kubelet sets no `podPidsLimit`, the pod has no limit of its own, only the node's applies, about 8,000 per GiB of memory:
that is weeks at that rate, and then the whole node cannot start processes. A `dd` ended while it was still loading
stays as an ended process too. Two limits. Where a probe looks at a hung write 5 s or more later than usual, the kill
can come with the second failure. Tried with the primary's disk frozen and PostgreSQL ended by hand before the first
readiness failure: readiness still failed three times, and the operator failed over by itself. Should it wait all the
same, the pod still ready, delete the pod: `kubectl delete pod <primary> --grace-period=5 --wait=false` (not tried for
this case). On a node where starting a program takes about 8 s or more, the question to the instance manager fails by
its time limit, and after four such probes in a row a healthy PostgreSQL is restarted.

**By hand**, when the primary hangs and nothing takes over, end PostgreSQL in it, then delete its pod:

```sh
kubectl exec <primary> -c postgres -- pkill -KILL -x postgres
kubectl delete pod <primary> --grace-period=5 --wait=false
```

Tried with operator 1.30.3 and a disk frozen for 180 s: another instance took the first commit 21 s after the
command, while the disk still hung. Deleting the pod alone did not end the outage before the disk answered again.

**An old primary that stays down.** After a failover the old primary is rewound with `pg_rewind`, which needs the log
since the last completed checkpoint, on the old and on the new primary. If it is gone, the instance's log says "could
not find previous WAL record" or "requested WAL segment ... has already been removed", and it never comes back by
itself. `wal_keep_size` prevents that: at least twice `max_wal_size`, and room on the volume for one and a half times
`wal_keep_size` beside the data. It holds until the new primary has written more than `wal_keep_size` less
`max_wal_size` while the old one is away; after that the repair is needed all the same. The repair makes the instance
anew:

1. `kubectl get cluster <cluster> -o jsonpath='{.status.currentPrimary} {.status.targetPrimary}'` has to name the
   same instance twice, and not the broken one.
2. On that primary, `select application_name, state from pg_stat_replication` has to show the third instance as
   `streaming`. Otherwise stop: the broken one may be needed.
3. Where the storage class keeps its volumes (reclaim policy `Retain`), set the volumes of the broken instance, and
   only those, to `Delete`, or they stay on the node: `kubectl get pv` names them by their claims, `<broken>` and
   `<broken>-wal` where the log has a volume of its own; then for each
   `kubectl patch pv <volume> -p '{"spec":{"persistentVolumeReclaimPolicy":"Delete"}}'`.
4. `kubectl annotate pod <broken> alpha.cnpg.io/unrecoverable=true`. The operator deletes the instance's volumes and
   pod and makes it anew from the primary, under the same name; it refuses for the primary.
5. If it does not stream after a minute, run `select phase from pg_stat_progress_basebackup` on the primary. Where it
   says "waiting for checkpoint to finish", run `CHECKPOINT` there: the copy begins with a checkpoint that PostgreSQL
   spreads over up to 4.5 minutes on a busy database, and one by hand ends the wait at the price of a burst of writes.

Tried with operator 1.30.3 and a database of 3 GB: the instance streamed again 52 s after the annotation, and no
commit acknowledged meanwhile was lost. Step 5 was not needed there; `CHECKPOINT` ending the wait was tried with
PostgreSQL alone.

Leadership: one server per data directory leads one database. The data directory's flock admits one process;
a second one on the same directory waits for it as a standby, says so on the wide event `startup.data_lock`,
answers `/api/health` with 200 and `/api/ready` and every other route with 503 until the first one ended. Then it
takes the session advisory lock on a connection of its own, refuses a database whose `leadership` row names
another installation ("the database belongs to installation <id>": the start fails), migrates, raises the
epoch, ends every session of its installation but its lock session, opens its pool and reconciles. Only once that
reconciliation completed do readiness and the API serve; a database lost during it pauses the start like any
loss (below) instead of ending the process.

A lost database pauses the leader instead of stopping it: no run is dispatched, nothing is written, the API
answers 503 with `Retry-After: 1`, readiness fails (check `leadership`) and liveness stays 200, so an
orchestrator does not restart it. Running sandboxes, open WebSockets and log streams go on; a verdict waits for
the database. When the database answers again the leader takes its lock on a fresh connection (waiting up to
about 10 s for the database to end the lost lock session), goes on only if the row still holds its epoch, ends
its own sessions of before the pause, reconciles and serves. A row with a raised epoch means another process led
meanwhile: the server exits (fail-stop). A write's commit whose outcome the server cannot know (sent, then a
timeout of 15 s or a lost connection; a client that goes does not cut a commit) pauses the server as well, so the drain settles it; such a pause keeps the lock
session, so `cmd/migrate` stays refused while the server is paused. On SIGTERM the server keeps its leadership
while it drains, and releases the lock last. The compose health check (`server probe`) reports a paused server
unhealthy; compose does not restart it for that.

A single server (`STANDBYS=false`) does not pause for a PostgreSQL that stops answering while its machine still
does, unless a commit was under way: writes then wait, `/api/ready` answers 503, and restarting PostgreSQL ends
the wait.

### Standbys

`STANDBYS=true` on two or more servers with one database and a data directory each: one leads, the others wait,
answer `/api/health` with 200 and `/api/ready` with 503, and take over when the leader's lock session ends. The
`leadership` row holds the installation's id: an empty directory takes it, a directory of another installation
refuses the start, and so does a damaged `installation-id` file: restore it or remove it. `EXECUTION=server` is
refused with standbys. `SEAL_KEYS` is required with standbys, the same on every server: the
requests between them are signed under it. The server's own lock and report sessions end after 10 s idle in a transaction
(`idle_in_transaction_session_timeout`), and a server refuses to start where a role or database setting overrides it. `POD_ADDRESS`, where set, is the address the
other servers reach this one at; each server reports it with its release and state in `server_processes`.

The leader confirms its leadership in the row. One that cannot for 20 s pauses, and 20 s into any pause closes
every connection it had accepted. A standby that sees no confirmation for long ends the old leader's sessions
and records `forced_at` and `forced_by` in the row: alert on a forced takeover. It ends sessions of servers with
`STANDBYS=true` only, never of `cmd/migrate` or of a server without the setting.

`GET /api/standby` answers 200 where the server leads, or waits and could take over: a report of its own was
committed within 30 s, it may lead, and its last schema check succeeded and found no newer release. A cluster's
readiness probe asks it (design B164).

With standbys every server also checks its own data directory, from the start on: every 5 s it writes, syncs and
reads back a file there. After two checks in a row that failed or took over 10 s (at the start: after one) it does
not queue for the leadership and says so on the event `storage.health`, until a check passes again. A server whose
disk cannot be written therefore waits as a standby instead of leading.

A leader whose disk fails in the same way hands over, but only to a standby whose own check just passed in under
1 s, and at most once in 10 minutes together with the forced takeovers: it records `forced_at` and `forced_by`,
says so on the event `leadership.handover`, releases the lock and exits, at the latest 2 s later
(`shutdown.forced`). With no such standby it stays. A standby whose disk is slow waits until the lock has been free
for 3 s, so a quick one is first.

A directory of the copies or of the repositories that cannot be synced ends a running server at once, leader and
standby alike, with the event `storage.sync_failed` (path and error) and then `shutdown.forced`: what was written
may not last. In the moment before the exit nothing is written down that outlives the process and says the file is
there: no `copied-until`, no "complete", and no leader's word on a file a standby may give up. What else still
happens then is harmless, as with a server that crashes: a standby that receives a file checks its size and hash and
syncs its own copy, and a lead taken just before the exit passes to another server a second later.

A start first syncs the directories of the copies and of the repositories, since it may read the cache of the failed
write. A walk that cannot finish (a listing, a removal, a link, a sync) ends the start: a failed sync with
`storage.sync_failed` and `shutdown.forced`, as above, anything else with the event `replica.leftovers`. A start
that cannot put back a repository a stopped swap moved aside ends too, without an event of its own: the error is its
last line on standard error.

A standby copies the leader's repositories and files into its own data directory over the routes under
`/api/v1/replicas/` (design B166). They have a port of their own, `REPLICA_ADDRESS` (`:8081`), which only
the servers need to reach: no Service or Ingress for clients names it, and the API's port answers these
routes 404. A server with `STANDBYS=true` and no
`POD_ADDRESS` does not start. A standby takes over with complete copies, with
copies that were complete less than 110 minutes ago, or once nobody has led for a minute; so the first start after
`STANDBYS` is switched on waits up to that minute. Switch `STANDBYS` on only while no run is `waiting` (`SELECT count(*)
FROM runs WHERE state = 'waiting'` shows 0 after the server's stop): a run kept before that has no stored header,
and its push is dropped once. `builder_replica_complete` is 1 on a standby whose copies are
complete, `builder_replica_lag_seconds` says how long ago they were, `builder_replica_short_of_room` that a standby is under
its disk floor; `BuilderNoCompleteStandby` alerts when none
has complete copies for 10 minutes. Until a new leader can catch up with the other servers, one that took over
with copies that were not complete leaves its standbys incomplete.

Metrics: `builder_leadership_state{state}` (1 for `standby`, `leading` or `paused`), `builder_leadership_epoch`,
`builder_leadership_pauses_total{cause}` (`lock_session`, `statement`, `unsettled`, `establish`, `unconfirmed`, `replaced`, `handover`),
`builder_leadership_drained_sessions_total`, `builder_takeover_seconds{step}` (what this server's takeover took:
`migrate`, `raise`, `drain`, `confirm`, `wire`, `establish`, and `total` from the lock to leading), with standbys `builder_leadership_warm` (1 on a standby that could take over and whose storage answers in time)
and `builder_leadership_warm_standbys` (on the leader, how many could; 0 elsewhere);
`builder_leadership_standbys_enabled` is 1 on a server with `STANDBYS`. A server paused for minutes, or one that stays a standby, wants an
operator. The alert `BuilderNoWarmStandby` says that a leader with standbys has had none that could take over for
5 minutes.

The test of a real 60 s outage under a running run is `just test-outage` (build tag `outage`); it is not part of
`just check` and runs in no CI job yet.

### Restoring the database from a backup

A restore rolls the record back: runs it showed running or queued may have ended since, and the leadership row
may hold an older epoch. In this order:

1. Stop the agents (from W8g on; in M1 there are none), then the server.
2. Restore the database. Keep the `leadership` row of the backup: it names this installation.
3. Start the server on the same data directory. It raises the epoch and reconciles from the restored record; a
   run the restored record shows running is finished as at every start (B66; from W8 at the agents' hellos, B86).
4. Start the agents.

A restored or copied data directory keeps the original's `installation-id` (see "What the server's container
needs").

### Restoring the database of a server with standbys

A restored or new database holds a lower epoch than the slice `builder-leader`. A leader that finds it gives
the leadership up and never writes again; the next does the same, each raising the epoch by one, until the
epoch passes the slice's. No client reaches a server meanwhile, and the alert `BuilderTakeovers` fires. So, in
this order:

1. Stop the agents.
2. Where a GitOps controller restores the number of replicas, suspend it first. Scale the servers to 0
   (`kubectl scale statefulset builder --replicas=0`) and wait until no pod is left
   (`kubectl wait --for=delete pod -l app.kubernetes.io/name=builder --timeout=5m`): the scaling returns at once.
   `error: no matching resources found` says the same, that no pod is left.
3. Delete the slice (`kubectl delete endpointslice builder-leader`). Never while a server runs: a former
   leader could write itself in.
4. Restore the database. Keep the `leadership` row of the backup.
5. Scale the servers back to 3.
6. Start the agents.

### The leader's address (design B164)

In a cluster the leader names itself in the EndpointSlice `<service>-leader`, its epoch in an annotation. It
never replaces a slice of a higher epoch, nor one whose epoch it cannot read (the event
`leader_address.publish` says which, `builder_leader_address_published` stays 0). The two are mended differently:

- **The epoch cannot be read.** Delete the slice: the leader makes it anew.
- **A higher epoch**, as after a database restored to an earlier state. Suspend a GitOps controller that
  restores the scale, scale the servers to 0, wait until no pod is left, delete the slice, then scale up ("Restoring the database of a server with standbys"). Never delete it while one runs: a superseded leader stays out, and an older one could write itself
  in.

## The server in a cluster

`deploy/kubernetes/server` is three servers with standbys (`STANDBYS=true`, design B160 to B164): one per node,
each with a disk of its own, one leading. `deploy/kubernetes/overlays/example-server` names what an
installation decides: copy `deploy/kubernetes` as a whole out of the repository (the overlay refers to the base
beside it), or replace that reference by the repository's address with a release as its `ref`, and replace every
placeholder. Sign-in is off in the example: its four settings belong together. The servers run with
`READINESS_DELAY_SECONDS=0`: the clients follow the leader's EndpointSlice, not a pod's readiness, so a stopping
leader has no load balancer to wait for.

- **The database** is a CloudNativePG cluster of three instances that acknowledges no commit without a second
  one. The server connects to the primary's service, never through a pooler.
- **The way in.** The Service `builder` has no selector: the leader writes its one EndpointSlice. Two
  Ingresses, the agents' paths with a rate limit of their own, and a `ServersTransport` whose dial timeout ends
  the proxy's tries of a dead leader after 2 s. The Service's annotation names it as
  `<namespace>-<name>@kubernetescrd`, with Traefik's `safeNaming` as `<namespace>_<name>@kubernetescrd`.
- **Secrets**, made outside of the manifests: `builder-server` with `database-url` (the example takes the
  database operator's secret instead), `seal-keys` and `bootstrap-admin-key`.
- **NetworkPolicies** limit only what connects to the servers and the database. Their namespaces and labels of
  the proxy, Prometheus, the database's operator and the backup are placeholders.
- **Backups** are the database's. The data directories have three copies and no backup: after the loss of all
  three the record comes back from the dump and the mirrors from their origins, and the logs and the files of
  open runs are gone.
- **Metrics** from all three pods, every 15 s: a standby says that it is one. The example's job is the
  namespace, `builder`, and `deploy/prometheus/alerts.yml` names it in `absent(...{job="builder"})`: another
  namespace needs its name there, and every installation beside the first a line of its own.

## Shutdown

On SIGTERM the server answers readiness with 503, waits `READINESS_DELAY_SECONDS`, drains HTTP requests
within the rest of 25 s, closes the WebSockets with 1001 and stops the live engine and the job worker. Runs executing
stop: their sandboxes are removed, and the next start finishes a running run `errored`, "the server restarted", and
executes a queued one again (design B66). Give the container a grace period of at least 30 s.

With `STANDBYS=true` the server hands over instead (design B81): it waits no `READINESS_DELAY_SECONDS`, answers
new requests 503 with `Retry-After: 1` while it still listens, closes the sockets and the metrics port at once, claims no further job
and gives the requests and jobs under way at most 3 s. Then it resets every connection that is not idle, cancels the
work behind them and releases the lock; a job cut that way runs again without the attempt counted. An idle server is
gone in well under a second. One that would still be there 4 s after the stop ends itself and says so on the event
`shutdown.forced`; alert on it. An output that hangs holds that end up to about 5 s at the most.

## Sharing the slots between projects

A free slot goes to the waiting run whose project executes the fewest runs now, among those to the oldest (design
B139), so a project with many runs never holds another's back for longer than until its next run ends. To keep slots
free for others at once, an admin bounds a project's runs executing at once: the field "Runs at once" of the project
(`maximumRunning` of `PATCH /api/v1/projects/{name}`, 1 to 1000; `clearMaximumRunning` removes it). A change acts at
once and stops nothing that executes. With 8 slots and two projects, for example, a limit of 6 on each leaves two
slots free for the other.

## Switching to agents

**An existing deployment adds `EXECUTION=server` and `COMPOSE_FILE=compose.yaml:compose.server-execution.yaml` to
its `.env` before it upgrades to a version with W8g ("Changes an upgrade needs"). It switches only as below, and
not before the version with both "W8e pool digests" and "W8e agent answers" (docs/plan.md): until then a server
with agents answers no run from the record (B74) and executes every one.** After the switch the first run of each
tree executes once more: an agent's sandbox is not M1's (its time zone, its runner), so the record's greens of M1
answer no run of an agent, and the other way round (B74, B83).

With `EXECUTION=agent` the server reaches no container runtime: it has no Docker socket, no group of it and no
sandbox of its own; the host's agent (compose's service `agent`, the server's image as `builder agent`) runs the
sandboxes. The switch, on one host:

1. Drain: no run of the host is `queued` or `running` (the Live page; stop new pushes for the time being). M1's
   executor's sandboxes end with their runs; a run still running at the switch ends `errored` "the server
   restarted" at the next start (B66).
2. Make the agent's directories, owned by 1000:1000: `<data>/agent` and `<data>/cache` (M1's caches below
   `<data>/cache` stay and are the agent's from then on; housekeeping bounds them, B70, B90).
3. Issue the agent's key: an API key of the role `agent` (deploy/compose/README.md, "The agent's key"), into
   `.env` as `BUILDER_AGENT_KEY`.
4. In `.env`, set `EXECUTION=agent`, remove the `COMPOSE_FILE` line and add `COMPOSE_PROFILES=agent`.
5. `docker compose -p builder up -d`: the server restarts without the socket, and the agent starts, proves the
   host's cgroups (B88) and dials the server; the Fleet page shows it connected, and the next run executes on it.
   From now on every plain command (`pull`, `up -d`, `logs`) takes the agent with the server.

Back to M1's executor: `docker compose -p builder stop agent`; remove `<data>/agent/caches-used` (design B177); in `.env` set `EXECUTION=server`, put the
`COMPOSE_FILE` line back and remove `COMPOSE_PROFILES`; then `docker compose -p builder up -d`. The runs the agent
held end as at an agent's restart (B86). A server with `EXECUTION=server` refuses every agent's hello with 4410, so
an agent left running says why it gets no run, once a minute.

## Images the agents pull

An agent pulls a project's sandbox image once the project names one its host lacks (design B145), so a new image
reaches every host without anybody touching them: push it to a registry, then set it on the project. The reference
names its registry (`registry.example.com/team/sandbox@sha256:...`); one that does not is never pulled and has to be
built or loaded on each host. Prefer a reference by digest: a tag that moved in the registry is not pulled again.

An agent takes every project's runs and pulls every project's image. `PROJECTS` restricts one to the projects it
names, separated by commas (design B158): for a host or a cluster that may only run trusted code. The server gives it
no other project's work, and the agent refuses it itself. A run of a project no connected agent takes stays `queued`.
The Fleet page names a restricted agent's projects and marks a name no project has.

`PROJECTS` is the agent's own word, no border: whoever holds the key of an agent can dial without it, get the runs of
every project, read their repositories and report them green. For a host you do not control, or one with sessions of
others on it, **bind its key to projects** (design B175): on the Keys page at the key's creation or later ("Projects"),
or `builder api set-key-projects`. The agent then takes what both its key and its `PROJECTS` allow, and can report on
nothing else. A change takes effect at once: the server closes the agent's connection and the agent dials again, so
no restart is needed; its runs of projects it may no longer judge end `errored`.

For a registry that wants a login, set all three on each agent, for an account that may only pull:

- `REGISTRY`: the registry's host, with its port if any, exactly as the references name it. The login is sent to no
  other.
- `REGISTRY_USER`: the account.
- `REGISTRY_PASSWORD`: its password or token.

The agent's `DOCKER_CONFIG` plays no part: it speaks the Engine API. A registry that hands the login to a token
service of its own is that registry's business, as with every Docker client.

To switch a project to a new image, push it and set it on the project: the setting is what tells the agents to pull.
A run requested meanwhile stays queued while a connected agent pulls the image, has it in its queue or waits for its
first or second retry, at the longest `WAITING_DEADLINE_SECONDS` from its queueing; an admin's run page says so.
Once no agent brings the image, the run waits the grace (75 s, design B83) and ends `errored` "the image cannot be
pulled", with the pull's reason; where the agent that failed disconnected meanwhile, it says that the image is
missing. The Fleet page names the images each agent brings, the one being pulled first.

An agent can give way on a full disk (design B172; the settings, all off by default, are in docs/cli.md, "builder
agent"). Under `DISK_LOW_GIBIBYTES` it takes no new work: the fleet page shows it as `no room`, and
`builder_agents_no_room` counts such agents. A run that only missing room keeps from the agents waits as long as that
lasts, and its page says that no agent has room at the moment; admins see which.

An agent that could not prepare two sandboxes in a row, of different runs, holds its slots back and offers one
after 30 s, doubling to 5 minutes, until one is prepared (design B176). Not every two failures count: one at the
caches, a workspace that does not match its tree or a changed input never does, and two fetches or checkouts of one
tree, or two containers of one image, only where one of them ran out of time. `builder api agents list` says why under
`unprepared`, and `builder_agents_unprepared` counts such agents. Its events `agent.health` and the runs' summaries
name the step; a host that stays so has a fault of its own (a full or slow disk, a broken Docker).

A run that fails while a volume of the agent's (`<data>/agent`, `<data>/cache`) or Docker's has less than 1 GiB or
1 % of its inodes free is `errored`, not `red` (design B179): the failure may be the disk's. Run it again once there
is room; a job that fills the disk itself ends so every time. Such a host keeps taking runs unless it gives way:
`DISK_LOW_GIBIBYTES` is 0, off, by default (the Kubernetes base sets 20), so set it above 1. It counts the free
bytes of `<data>/agent`'s volume only, so a volume out of inodes, or a full cache or Docker volume of its own, keeps
taking runs until an operator frees room.

A host may mount a memory disk (tmpfs) on `<data>/agent/sandboxes`, so that the workspaces are not written to its
drive; mount it before Docker and the agent start. One mount serves all places. What a job writes there counts
towards its sandbox's memory, so a job that writes too much ends `errored`, "killed for memory"; the checkout and the
copies of a job's inputs count towards the agent's (`BUILDER_AGENT_MEMORY` in the compose files: give it more). A run
that fails while the mount is out of room, by the same marks as a disk, is `errored` "the runner's workspace mount
(agent/sandboxes) was full during the run". `DISK_LOW_GIBIBYTES` does not count the mount.

Nothing is pulled while the volume of the agent's data directory, or that of Docker's images, has less than 20 GiB
free. `DOCKER_VOLUME_DIRECTORY` names a directory in the agent's container that lies on Docker's volume; the compose
files mount an empty Docker volume there, read-only, and only its free space is read. With the containerd image
store, images lie below containerd's directory: where that is another disk than Docker's volumes, mount a directory
of that disk there instead. Without the setting only the data directory's volume is watched, and the agent says so
once at its start (`agent.images`) when Docker's root directory is not below the data directory.

A pull that fails, or that leaves no image behind, is tried again after 1, 5 and then every 15 minutes, and said on the
wide event `agent.image_pull`.

Agents never remove images, so an operator does it by hand: remove the ones no project names any more by hand on each host, with
`docker image ls` and `docker image rm <reference>`; Docker refuses one a container uses. An image a project still names
is pulled again. `docker image prune --all` also removes the sandbox images built or loaded by hand, which no agent
brings back.

## An agent on another host

The server's host has one agent; every further host runs `deploy/compose/compose.agent.yaml` (copy
`.env.agent.example` to `.env` beside it). Such an agent dials the server at `BUILDER_URL`, the server never dials
it, and it fetches a run's objects over the server's two upload-pack routes ("Endpoints", `OBJECTS_FROM=server`,
design B134). It needs:

- A Docker host with cgroup v2 and the systemd driver (B88), `<data>/agent` and `<data>/cache` owned by 1000:1000.
- Disk beside the caches: up to 10 GiB of units' test binaries in `<data>/agent/binaries`, and more while running units hold them, at most 1 GiB per slot (`RUNS_AT_ONCE`) (design B143). A part that is given other parts' files holds them in its own directory until it ends, at most 4 GiB per slot, also when the store has let them go (design B168).
- A key of its own: an API key of the role `agent` per agent, never shared. Two agents with one key replace each
  other's connection for ever.
- The same `BUILDER_TAG` as the server, and the same `SANDBOX_*` as the other agents: a run's result must not depend
  on the host that ran it. `RUNS_AT_ONCE` is per host.
- The images of the runs it shall take: a run goes to an agent that has its image.
- A synchronised clock, and a network where the server is near: the bounds of a lost connection (B85) allow the way
  1 s. A proxy in between must pass a connection's reset on, not limit request bodies and not buffer answers.

## The agent's caches after a host stopped without warning

A power cut or a crash of a host can leave files of an agent's caches empty under their right names, and neither Go's
module cache nor bun's checks its files: a check can then fail in every run on that host, or rarely pass wrongly. So
an agent keeps `<data>/cache` only if the host has not started again since it last used it, or if it could write it
to the drive at its last stop (design B177). Else it empties it before it offers a slot, and the first run of each
project and image on that host takes a few minutes longer. The start's event `agent.caches` says what was decided
and why; the stop's event `agent.stop` says whether the caches were saved (`agent.caches.saved`) and, if not, why.

The stop waits until its last sandbox is gone and then writes to the drive, both within 60 s behind the 25 s it takes
otherwise, so
the agent's stop grace is 90 s (`stop_grace_period`, `terminationGracePeriodSeconds`). A shorter one costs the caches
at the next restart of the host, never a wrong result.

In a cluster the data lies on the agent's claim and the boot number is the node's, so the same rule holds: a pod
that restarts or moves on its node keeps its caches, and a node that crashed loses them.

The mark is the file `<data>/agent/caches-used`, one line: the host's boot number and `in use` or `saved`. To keep
good caches across the first start of this version, stop the agent, and on its host, as root:

```
sync && echo "$(cat /proc/sys/kernel/random/boot_id) saved" > <data>/agent/caches-used
```

A write to the drive that fails removes the mark, and the next start empties the caches. Whether Docker still answers
an agent while a busy host reboots is not tried: if it does not, the agent cannot end its sandboxes, saves nothing, and
every reboot of a busy host costs the caches. That costs time, never a wrong result.

The server's own execution (`EXECUTION=server`) uses the same `cache/` and does not do this: it leaves a mark as it
is. **When a host switches to it, stop the agent, then remove `<data>/agent/caches-used`,** and only then start what
takes its place: the same order as before going back to an earlier release. An agent that still runs writes the file
again at its stop.

## An agent in a cluster

`deploy/kubernetes` runs an agent in a cluster, its sandboxes as pods beside it (design B156). The base is
one agent; an overlay names what differs for one node (`overlays/example`). Keep the overlays with the
cluster's own configuration. One overlay, one StatefulSet of one replica, one node: each agent has a key,
a number of runs and a claim of its own, and is applied, upgraded and removed alone. Never raise the
replicas.

The cluster needs:

- A namespace that enforces the pod security level `restricted`, and nodes whose runtime and file system
  take pods with a user namespace of their own (`hostUsers: false`) and volumes mapped into it. A node
  without an uncovered mount of `/sys` and `/proc` (a node that is itself a container) holds such pods at
  `ContainerCreating`; the agent's start check says so after 5 minutes. The file system under the claim of
  `data` takes idmapped mounts, as ext4, xfs and btrfs do and overlayfs and NFS do not; the start check
  refuses one that does not (`MOUNT_ATTR_IDMAP`) and says so.
- The secret of this agent's key (`builder-agent-key-<node>`, key `key`), made outside of the manifests.
  For images a registry asks a login for: the node's pull secret (`SANDBOX_PULL_SECRET`, also the agent
  pod's `imagePullSecrets`) and the secret `builder-agent-registry` (`registry`, `username`, `password`),
  a login that may only pull.
- A volume of the node for `data` (100 GiB in the manifests). A claim of a local storage class binds to the
  node of its first pod for good.
- Every project's image named with its registry (`registry.example.com/team/image:tag`).

Sizes and quota. A sandbox pod requests 0.1 CPU and its whole memory limit, so that it gives way to the
cluster's services when processors are short and never makes a node evict somebody for memory.
`SANDBOX_CPU_REQUEST` raises the request, at most to `SANDBOX_CPUS`: a sandbox then gets a larger share
of a full node's processors, and the node and a quota of requests hold that much for it, so that one that
finds no room does not start. Leave it at 0.1 where nodes are small or full. What bounds
an agent is `RUNS_AT_ONCE`, together with a quota of the namespace. Per agent the quota has to hold its own
pod (limits 4 CPU and 4 GiB) and `RUNS_AT_ONCE` sandboxes (`SANDBOX_CPUS` and `SANDBOX_MEMORY_MEBIBYTES`
each: with 8 CPUs, 16 GiB and 3 runs, 24 CPU and 48 GiB). A sandbox the quota or the node does not take
ends its run `errored` with the pod's last condition. A priority class of a negative value with
`preemptionPolicy: Never` (`SANDBOX_PRIORITY_CLASS`) lets the sandboxes go first when the cluster needs
room; such a run is `errored`, never red.

A sandbox asks the cluster's DNS for every name as it is, without a search domain (design B151): a job names a
service of the cluster in full, `<service>.<namespace>.svc.cluster.local`, and no short name resolves. The
agent's own pod has `ndots:1`, so `BUILDER_URL` and `REGISTRY` are asked as written first; a name there that
does not exist may still be answered by a search domain of the node with a wildcard, so both are reached over
https.

A sandbox's home lies on the agent's claim, not on the pod's own layer, which on many clusters is storage of the
network (design B178): an init container of the sandbox's image copies what the image has in `/home/builder`
there, at most 2 GiB in 200000 entries and 100 directories deep, before the sandbox runs. Keep `SANDBOX_TMPFS_MEBIBYTES` above 0:
without it `/tmp` lies on that layer.
The base sets `DISK_LOW_GIBIBYTES=20`: under 20 GiB free the agent offers no slot, and offers one again from
22 GiB. A claim with a file system of its own therefore needs more than 22 GiB besides what it shall hold (the base
asks for 100 GiB).

Network (design B157). The base's NetworkPolicies let nothing connect to a sandbox. A sandbox connects to
the cluster's DNS (the pods labelled `k8s-app: kube-dns` in `kube-system`) and to any address outside of the
private ranges (`10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16`, `169.254.0.0/16`, `100.64.0.0/10`,
`fc00::/7`, `fe80::/10`); one that shall have no network connects to nothing. One destination no policy covers, the node the sandbox runs on: Kubernetes exempts
it, so the services of the host itself, and the API server of a control plane on that node, stay reachable
from a sandbox. Keep agents off control-plane nodes, and bind or wall the host's services with the node's own
firewall where a job must not reach them. A cluster whose API server,
nodes, pods or services have public addresses adds them to the exceptions, and one with a DNS cache on a
link-local address of its nodes allows that address. A job that needs a private registry or mirror gets it
by a patch of the overlay (the node pulls the images itself and is not concerned). The policies select every sandbox of the
namespace, whichever agent made it, so what one overlay opens is open to all of them:

```yaml
patches:
  - target: { kind: NetworkPolicy, name: builder-agent-sandboxes }
    patch: |-
      - op: add
        path: /spec/egress/-
        value:
          to:
            - ipBlock: { cidr: 192.0.2.10/32 } # mirror.example.com
          ports:
            - { protocol: TCP, port: 443 }
```

Without enforcement by the cluster's network plugin nothing is blocked: a job then reaches every service of
the cluster, and only trusted projects belong there. Where
it is enforced, a sandbox pod that was just started may still reach what the policy forbids for its first
seconds, until the plugin has its rules (Kubernetes asks a plugin to isolate a pod before its containers start;
not every one does). A pod from the ready pool is past that. So only trusted projects belong on such a cluster,
or it takes a network plugin that holds a pod back until its policy is in force.

Not isolated:

- The disk. A claim of a local storage class (local-path) does not enforce its size, and the limits of
  ephemeral storage do not count the claim, so one job can fill the node's disk, which other volumes share.
  That holds for its workspace, its caches and its home (`/home/builder`, design B178): only the run's
  timeout ends a job that writes without end. `DISK_LOW_GIBIBYTES` keeps new runs away from a disk that
  is filling; it stops no running one.
- The namespace. The right to create pods includes the right to mount any Secret of the namespace into one,
  although the agent's Role names no Secrets: an agent can read the other agents' keys and the registry's
  login of its namespace. Give the agents a namespace that holds nothing but them.

Draining a node: `kubectl drain <node> --ignore-daemonsets --delete-emptydir-data` removes the agent's pod and
its sandboxes; their runs end as at an agent's restart. The claim stays bound to its node, so the agent is
pending until `kubectl uncordon <node>`.

To change an agent in a cluster without losing what it runs, drain it (design B153), wait until it says it is
drained, and then change it:

```
kubectl exec builder-agent-<node>-0 -c agent -- kill -USR1 1
kubectl wait --for=jsonpath='{.metadata.annotations.builder\.drained}'=true pod/builder-agent-<node>-0 --timeout=1h
kubectl apply -k <overlay>
```

A drained agent does not end, since its StatefulSet would start it again: it stays connected without a slot and
ready, with the annotation `builder.drained` on its pod, until its pod goes. A further `kill -USR1` does
nothing. The drain outlives the container: one the kubelet starts again in the same pod (a crash, a restart of
its node) finds the annotation and takes no run. An account without `patch` on its pod drains all the same and says so
once (`agent.drain_mark_failing`); one without `get` does not start. The change may be the upgrade above,
`kubectl delete -k <overlay>`, a node's drain, or, to take runs again with nothing changed,
`kubectl delete pod builder-agent-<node>-0`. Queued runs wait meanwhile. A split run (one with units) is running,
not queued: its waiting units go to other agents. With no other agent that could take them it waits for two
deadlines, 150 s by default, and then ends `errored`, its summary saying that the project's agents drain (B143).

Upgrade: set the server's release in the overlay (`images`) and apply it, with the server's own upgrade
(below). The pod is replaced; its runs end as at an agent's restart, and the new pod removes the sandboxes
left before it takes a run. Removal: `kubectl delete -k <overlay>`, then delete the agent's claim
(`data-builder-agent-<node>-0`), revoke its key and forget the agent on the server's agents' page.

## Upgrading the server and the agents

The server and its agents speak one version of the agents' protocol (design B82, B130), named by the socket's
subprotocol (`builder-agent.4`). A server and an agent of different versions refuse each other with 4409; the agent
keeps dialing at its backoff's cap (30 s) and says the refusal once a minute, so an upgrade that changes the version
upgrades both, in either order: an agent connects once both speak one version. Runs in flight end as at
an agent's restart (B86). An agent of version 2 reads the outcomes and releases a version-1 agent kept in its data
directory unchanged. Version 3 (design B136) is version 2 with `shard` in `assign`: its kept files are version 2's, so
what follows about version 2 holds for version 3 too. Version 4 (design B145) adds the pulls to
an agent's pool report and keeps the same files.

A downgrade to version 1 works while every assignment is a run's (M3): version 2 writes the kept files with the
run's id in the field version 1 reads. Once an agent ran unit runs (W11), remove its kept files
(`<data>/agent/runs/*/outcome.json`, `released` and `units.json`) before it starts as version 1, or upgrade again;
their runs end as at an agent's restart. Version 1 does not read version 2's pins of the runs' objects
(`<assignment id>-<fence>`, B92): its start's sweep keeps them as none of its own, so their objects stay in the
agent's store until it runs version 2 again, whose sweep removes them.

### One host after the other

With the agents' protocol unchanged, a fleet upgrades one host at a time while the others keep executing. A release
that changes the protocol (the first paragraph of this section) is not rolling: agents of the other version are
refused until they are upgraded, and runs wait meanwhile.

Before the first step, every host has the images of the runs it shall take. A run goes to an agent that has its
image. While no connected agent has it, the run waits 75 s (`AGENT_GRACE_SECONDS`) and then any free agent takes it
and ends it `errored` "the image is missing". So an image only one host has stops being served when that host is
upgraded, unless the host is back within that time.

**A version with another agent protocol** (the subprotocol below; the release notes name it) is not upgraded one host
at a time: the new server refuses every old agent, whose runs would be lost. Wait until no host runs anything, or
drain every host, then upgrade the server and all agents together. The steps below are for versions that speak the
same protocol.

1. The server's host, the server only. Set the new `BUILDER_TAG` in `.env`, then `docker compose -p builder pull`
   (the old containers keep running) and `docker compose -p builder up -d --wait server`. Keep the gap short: an
   agent that has heard nothing from a leader for 45 s stops its sandboxes (B85). Running runs are sure to survive
   a restart after which the server is ready again at most 35 s after it ended; a longer one can end them
   `errored` "lost the agent".
2. Then that host's agent, and each further host in turn:
   - new tag: `BUILDER_TAG` in that host's `.env`, and `docker compose -p builder pull agent` (another host:
     `docker compose -f compose.agent.yaml pull`), so that the host is away no longer than its restart;
   - drain: `docker compose -p builder kill -s SIGUSR1 agent` (another host:
     `docker compose -f compose.agent.yaml kill -s SIGUSR1 agent`);
   - wait for its end: `ps -a agent` with the same files shows it `Exited (0)`;
   - start: `docker compose -p builder up -d --wait agent` (another host: `up -d --wait`).

   Wait until the Fleet page shows the agent connected before the next host.

What happens to runs:

- A drained agent takes no new run, finishes what it runs and ends itself with exit code 0; the Fleet page shows it
  `draining` until then. The wait is as long as its longest run or unit.
- A split run's waiting units go to other agents. With no other agent that could take them the run waits for two
  deadlines, 150 s by default, and then ends `errored`, unless an agent that could, this one started again included,
  connects within that time (B143). The summary says that no connected agent takes the project; while the drained
  agent is still connected, because it still runs something, it says that the project's agents drain.
- A queued run stays queued and goes to another agent that has its image, or to this one once it is back (the image
  rule above).

**Draining** (design B153). `SIGUSR1` to the agent's process drains it; the signal reaches it through tini. The
agent reports the drain, the leader takes its slots away and answers once no further assignment is on its way; a
server that does not lead for the moment answers when it leads again. The
agent ends when it has that answer and holds nothing, with exit code 0. A further `SIGUSR1` does nothing. A stop
(`SIGTERM`, `docker compose stop`) ends it at once: what still runs ends `errored` "the agent stopped", and the
exit code is 143; a restart of Docker or of its host brings it back. A drained agent stays down until `up`.

- Update the server first. A server of an older release never answers a drain: the agent waits until it is stopped.
- Take the compose files of the new release before the first drain. A drained agent stays down only under their
  `restart: on-failure`: under `unless-stopped` or `always` Docker starts it again at once.
- An agent of a release without the drain ignores the signal: upgrade it with `docker compose -p builder stop agent`
  at a moment when the Fleet page shows no run on that host. Its runs end `errored` "the agent stopped" and are
  requested again.

Lost connections, as measured on two hosts: a killed agent is noticed after about 76 s and its runs end `errored`
"lost the agent"; a network cut of 30 s is survived and the run finishes; a cut of more than 90 s ends the run
`errored` "lost the agent".

## Running with Docker Compose

`deploy/compose` runs the server, PostgreSQL 18 and the host's agent (the profile `agent`) on one Docker host; its
`README.md` has the commands and `.env.example` the variables. Decisions it carries:

- Every setting of the table above reaches the server: the container's own (listen addresses, `DOCKER_BINARY`,
  `DEVELOPMENT_LOGS`) are fixed in `compose.yaml`, the rest come from `.env` with the defaults of the table.
  The tests of `cmd/server` (`configuration_test.go`) fail when the server's declarations, this table, the
  compose file and `.env.example` disagree on a name or a default.
- The server's and the agent's containers have 2 GiB each (`BUILDER_MEMORY`, `BUILDER_AGENT_MEMORY`), far more
  than the processes use: the kernel's cache of the checkouts' files and inodes counts against the limit too, and
  at 1 GiB a host with 8 places ran into it all the time, so every checkout waited for the kernel to reclaim.
  Set each limit and its `GOMEMLIMIT` together; an existing `.env` keeps its own values.
- PostgreSQL publishes no port. A sandbox's egress is open in M1 (design B70), so nothing private may be
  reachable on the host's addresses.
- The server mounts `/var/lib/builder` at the same path (design "Layout of a host's data") and runs as
  1000:1000, the sandboxes' user; it has no Docker socket (W8g). The agent mounts `<data>/agent` and
  `<data>/cache` read-write, `<data>/git` read-only, the host's `/sys/fs/cgroup` read-only (B88) and the Docker
  socket, at the host's paths, and runs as 1000:1000 in the socket's group: the socket makes the agent as
  powerful as root on the host. `compose.server-execution.yaml` gives the server the socket and its group back
  for M1's executor (`EXECUTION=server`).
- Only the API port is published, in plain HTTP and on loopback unless `BUILDER_BIND` names the interface a
  TLS proxy reaches; `/metrics` on 9090 (the server) and 9091 (the agent) stays inside the compose network.
- `.env` says which files and profiles every plain command takes: `COMPOSE_FILE` with the override on a host that
  still runs M1's executor, `COMPOSE_PROFILES=agent` once the agent's key is set.
- Both containers are locked down beyond the agent's socket: read-only root file system with a `/tmp` tmpfs, no
  capabilities, `no-new-privileges`. The agent runs under tini, never as PID 1 (B117 (6)).
- `BOOTSTRAP_ADMIN_KEY` is needed only until another admin key exists, then removed from `.env`.
- The server starts in `/`: govengers/config looks for a `.env` in the working directory, and the runtime
  image's working directory may be unreadable for uid 1000, which fails the start.
- Behind a reverse proxy the WebSocket and git pushes need no request timeout, no idle timeout on upgraded
  connections and no body limit. The proxy speaks HTTP/1.1 to the server: only there does a cut answer
  show as one.
- A run that moved off a sick host (design B176) and is still queued at a rollback cannot be given to an agent
  by the earlier release, which refuses another agent than the one the run names: cancel it and start it again.
- A rollback past migration 00041 (the agents' `assignments`, design B123) keeps the table, and the server
  of the earlier release reads the runs' own columns: a run the newer server assigned to an agent reads to
  it as another session's, so the agent's next hello ends it `errored` "the agent restarted"; its verdict is
  refused until then. Rolled forward again, the server adopts at its start every running agent run the
  earlier release assigned meanwhile, from the run's columns, so its verdict ends it.
- Upgrade the server before its agents. An agent newer than its leader refuses every run at its checkout
  until the leader's welcome names the workspace bounds (design B82); a leader newer than its agents is
  served by them as before.

## The sandbox image

`docker/sandbox.Dockerfile` builds the image a run of a Go or Bun project executes in (design B73):

```sh
docker build --platform linux/amd64 -f docker/sandbox.Dockerfile -t builder-sandbox:dev .
```

The image is built for linux/amd64 only, the one host of version 1 (design B50); `--platform linux/amd64`
builds it on any other host too, under emulation.

A second image of the same file, the target `browser`, is the sandbox image with Node.js and the headless Chromium
of the Playwright version in `ui/bun.lock`, for this repository's browser journeys (the part `ui` of
`hack/recipes.json`). Its tag names that version, and a change of the version needs a new image on the host and the
new reference in the project's recipes:

```sh
docker build --platform linux/amd64 -f docker/sandbox.Dockerfile --target browser \
    -t "builder-browser:playwright-$(hack/playwright-version.sh)" .
```

`just ui-e2e` refuses an image whose Chromium belongs to another version than the lock file's.

An operator sets `hack/recipes.json` on a project with
`go run ./hack/apply-recipes --registry <registry/path> <project>`. The file names images without a registry; the
command puts the given one before them (`--image <name>=<whole name>` for an image the registry holds under another
name) and writes nothing that would take the registry from an image the project names by one. It replaces the recipes
whole, and the API takes no version: what somebody else writes between its read and its write is lost.

It holds user `builder` (uid 1000, home `/home/builder`), git 2.50 or later with SHA1_DC (from trixie-backports,
as the origin mirror's tests need; the build fails on an older one or one without SHA1_DC), Go (the toolchain of
`go.mod`, with gcc for `-race`, `GOTOOLCHAIN=local`), just, Bun, golangci-lint, and PostgreSQL 18 for govengers/postgrestest,
unpacked in `~/.embedded-postgres-go`, so a test run neither downloads nor unpacks it. The launcher's server
directory for `/workspace` is a link to `/tmp/postgrestest-run`, so the test database lives on the sandbox's
tmpfs (`SANDBOX_TMPFS_MEBIBYTES`, B70, B90), never on the host's disk. Without that tmpfs (0) the link only moves
the database to the container's own `/tmp`, on disk again: the link does nothing alone. The recipes' launcher
(`hack/postgrestest.sh`) creates the target and says when the database goes to disk after all; the image's build
fails when a postgrestest version no longer follows the link. The tmpfs is charged to the sandbox's memory cgroup,
beside the processes `-race` and PostgreSQL run: during this repository's `just test -count=1` /tmp peaked at
1.3 GiB together (the database 734 MiB, Go's build and test directories 881 MiB, not at the same moment), about a
third of the default 4 GiB tmpfs, which is half of the default 8 GiB `SANDBOX_MEMORY_MEBIBYTES`.
Everything a recipe
fetches at run time (Go modules, the `go tool` programs of `go.mod`, `bunx` packages, the vulnerability
database) goes into the caches the server mounts (B70), or over the network.

A run as B70 starts it, in which this repository's `just check-sandbox` passes. The process, CPU and memory
limits come from the server's configuration; the values here are those of "Measured" below.
The command runs as PID 1, without an init (B70), so the runtime alone says how it ended; processes a recipe
leaves behind (PostgreSQL's, a test server's) stay zombies until the container ends:

```sh
docker run --rm --user 1000:1000 --cap-drop ALL --security-opt no-new-privileges \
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

The four caches are directories the server creates for uid 1000 (B70): `go-mod` and `bun` per project (downloads,
addressed by content), `go-build` and `golangci-lint` per project and image digest (what the image's tools made: Go
keys a test's result on its sources, never on the tools it runs, so a new image starts with fresh ones); the
golangci-lint cache keeps the linter from analysing every package anew.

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
