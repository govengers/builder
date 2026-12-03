# Dependencies: missing library features

Generic code belongs in a govengers library (AGENTS.md). Where a released library lacks what builder
needs, this file names the gap and the workaround builder took, so the workaround goes when the
library ships the feature.

| Library (version used) | Missing feature | Workaround in builder | Remove when |
|------------------------|-----------------|-----------------------|-------------|
| govengers/auth v1.4.0 | A store of issued API keys (`apikey/postgresstore`, unreleased): issue, resolve, revoke, keep revoked keys | `internal/secret` makes a key or push token from 32 random bytes and keeps its SHA-256; `internal/repository` stores the `api_keys` table; `apikey.Authenticator` with a `Resolver` still authenticates every request. Declared as an AUTH-001 exception in `.govengers.yml`. | auth releases `apikey/postgresstore`; move the keys into it with a migration. |
| govengers/telemetry v0.2.0 | `pgxadapter` (its own module, no release): the query totals of a unit of work on its wide event, the pool collector | `internal/database/telemetry.go`: a pgx tracer that counts queries, failures and their duration onto the wide event, and gauges of the pool read at scrape time. It records no failure class or SQLSTATE. Declared as a LOG-004 exception. | `telemetry/pgxadapter` has a release. |
| govengers/config v2.0.0 | Typed values `Duration`, `Enum`, `URL` (CFG-001) | `READINESS_DELAY_SECONDS` and `WAITING_DEADLINE_SECONDS` are `Int`s of seconds, `ANSWER_MAXIMUM_AGE_HOURS` an `Int` of hours, the sandbox's memory and the pack limit `Int`s of mebibytes, checked in `main`. Declared as a CFG-001 exception. | config releases the typed values. |
| govengers/config v2.0.0 | A `.env` in an unreadable working directory treated like a missing one | `LoadConfig` fails with `stat .env: permission denied` when the distroless image runs as another user than 65532 (its home is the working directory, mode 0700). `deploy/compose` sets `working_dir: /`; `server probe` reads with `LoadConfigOptions.DisableDotEnv`. | config treats a permission error on the working directory's `.env` like a missing file. |
| govengers/jobs v1.1.0 | A queue woken by LISTEN/NOTIFY instead of polling | Only livewire's maintenance (filter and idempotency sweeps, audit partitions) runs on jobs, on one queue polled once a minute; no run, unit or build ever goes through it: the interim exception to B1 in `docs/design.md`. | jobs wakes queues on enqueue. Until then nothing on a run's path may use it. |
