# builder

A specialised build and test server for Go, TypeScript on Bun and Playwright projects. It sits
beside a CI system and answers one question as fast as possible: is this tree green? A pipeline,
a person's checkout and a coding agent ask it the same way: `builder run <recipe>` snapshots the
working tree, pushes it to the server's own git remote and follows the run live to its verdict.

Status: under construction. `docs/design.md` is the binding design, `docs/plan.md` the ledger of
what exists.

Module `github.com/govengers/builder`, Apache 2.0. Built to the
[govengers standards](https://github.com/govengers/standards), service profile.
