# builder

A specialised build and test server for Go, TypeScript on Bun and Playwright projects. It sits
beside a CI system and answers one question as fast as possible: is this tree green? A pipeline,
a person's checkout and a coding agent ask it the same way: `builder run <recipe>` snapshots the
working tree, pushes it to the server's own git remote and follows the run live to its verdict.

Status: under construction. `docs/design.md` is the binding design, `docs/plan.md` the ledger of
what exists.

Version 1 runs on one Linux host on amd64 (design B50): the server image `ghcr.io/govengers/builder` is published
for linux/amd64 only.

Module `github.com/govengers/builder`, Apache 2.0. Built to the
[govengers standards](https://github.com/govengers/standards), service profile.

## Development

Go 1.26 or later, [just](https://just.systems), golangci-lint v2 and Bun (squawk in `just db-check`, the UI).
Tests start their own PostgreSQL (govengers/postgrestest); nothing else is needed.

```sh
just check      # lint, generated files, migrations, unit tests, end-to-end suite, UI checks and journeys, vulnerability scan
just generate   # after a change to the API or a query: sqlc, pkg/apiclient, pkg/command, ui/src/api, openapi.yaml
DATABASE_URL=postgres://... BOOTSTRAP_ADMIN_KEY=$(openssl rand -base64 32) go run ./cmd/server
BUILDER_BASE_URL=http://localhost:8080/api/v1 BUILDER_API_KEY=... go run ./cmd/builder runs list
```

The UI (`ui/`, served by the server at `/`) is described in `docs/ui.md`. `docs/deployment.md` lists every configuration variable, `docs/dependencies.md` the library features
builder works around.
