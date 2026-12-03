# builder: agent routing

Read `README.md`, `docs/design.md` and the row of your work package in `docs/plan.md`. Rules:
[govengers/standards](https://github.com/govengers/standards), service profile (`.govengers.yml`);
its `AGENTS.md` says which rule files a task loads. `just check` is green before a change is done.

- A decision of `docs/design.md` (B1, B2, ...) is cited in code comments and pull requests by its number. A change that needs another decision edits the row in the same pull request.
- Speed decides (B1 to B8): no polling, nothing per job that can be done ahead, PostgreSQL off the hot path.
- Generated files (`internal/repository/internal/sqlc`, `pkg/apiclient`, `pkg/command`, `openapi.yaml`, `ui/src/api`) come from `just generate`, never by hand.
- Generic code belongs in a govengers library, not here. A missing library feature is listed in `docs/dependencies.md` with the workaround taken.
- This repository is public: no host names, addresses, credentials or names of other projects in code, documents, commits or pull requests. Examples use `example.com`.
- Commits follow Conventional Commits and carry no attribution lines of tools.
