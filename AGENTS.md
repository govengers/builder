# builder: agent routing

Read `README.md`, `docs/design.md` and the row of your work package in `docs/plan.md`. Rules:
[govengers/standards](https://github.com/govengers/standards), service profile (`.govengers.yml`);
its `AGENTS.md` says which rule files a task loads. `just check` is green before a change is done.

builder checks its own changes (GitHub CI gates a release: v* tags, nightly, on demand). Before each push for
review, run `builder run check` from a clean worktree at exactly the commit you push (`BUILDER_URL`,
`BUILDER_API_KEY` and `BUILDER_PROJECT` from your environment, never a file of the repository), and report the
run id, the verdict line, the commit and the snapshot's tree id (the CLI's first line). Before a merge, run it
on the merge result (a temporary worktree with `origin/main` merged into the head) and report that tree too.
The project's `check` runs in parts (design B135, `hack/recipes.json`): a part that is green is answered from the
record, so the run after a `red` executes what failed. A change of what `check-sandbox` runs changes a part with it
(`test/recipes` fails otherwise). The parts judge no coverage: `builder run coverage` runs the whole suite against the
threshold, before a change that adds code without tests is merged.
An operator sets the file on a project with `go run ./hack/apply-recipes --registry <registry/path> <project>`: the file
names images without a registry, and the command writes nothing that would take the registry from a project's images.
The part `ui` runs every browser journey on an image of its own, `builder-browser` (the sandbox image's
target `browser`), tagged with the Playwright version of `ui/bun.lock`: the host has to hold that tag.
What builder's sandbox cannot run stays local or in CI: `just openapi-check` (it needs history), `builder run
vulncheck` when `go.mod` or `go.sum` changed, `just test-docker` (the Docker workflow runs it on every pull request
that touches the code it compiles), and the server image's build and the compose proof: before merging a change of
`docker/**` or `deploy/**`, dispatch the workflow "Sandbox and compose" on the branch (`gh workflow run sandbox.yml
--ref <branch>`) and report its run. Pull requests no agent opened (Dependabot) get no automatic check but the
Docker workflow's: check them with `builder run check` before merging. `builder run check` does not run the
workflows, so a workflow-only change is checked by dispatching each changed workflow on its branch (`gh workflow run
<file> --ref <branch>`) and reporting the run.

- A decision of `docs/design.md` (B1, B2, ...) is cited in code comments and pull requests by its number. A change that needs another decision edits the row in the same pull request.
- Speed decides (B1 to B8): no polling, nothing per job that can be done ahead, PostgreSQL off the hot path.
- Generated files (`internal/repository/internal/sqlc`, `pkg/apiclient`, `pkg/command`, `openapi.yaml`, `ui/src/api`) come from `just generate`, never by hand.
- Generic code belongs in a govengers library, not here. A missing library feature is listed in `docs/dependencies.md` with the workaround taken.
- This repository is public: no host names, addresses, credentials or names of other projects in code, documents, commits or pull requests. Examples use `example.com`.
- Commits follow Conventional Commits and carry no attribution lines of tools.
