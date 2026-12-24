package workspace

import "context"

// TimeOf is timeOf for the tests.
var TimeOf = timeOf

// ProveEqual is the equality proof alone, for a test that changes a workspace behind it.
func ProveEqual(ctx context.Context, workspaces *Workspaces, directory, tree string, paths []string) error {
	return workspaces.proveEqual(ctx, directory, tree, paths)
}

// GoRun is goRun for the tests.
var GoRun = goRun

// BeforeWriting has before run ahead of every write of an entry by workspaces, with its path.
func BeforeWriting(workspaces *Workspaces, before func(path string)) {
	workspaces.beforeWrite = func(listed entry) { before(listed.path) }
}

// PanicBeforeWriting makes every write of an entry at path by workspaces panic.
func PanicBeforeWriting(workspaces *Workspaces, path string) {
	BeforeWriting(workspaces, func(written string) {
		if written == path {
			panic("an injected panic before writing " + path)
		}
	})
}
