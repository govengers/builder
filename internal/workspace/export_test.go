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

// PanicBeforeWriting makes every write of an entry at path by workspaces panic.
func PanicBeforeWriting(workspaces *Workspaces, path string) {
	workspaces.beforeWrite = func(listed entry) {
		if listed.path == path {
			panic("an injected panic before writing " + path)
		}
	}
}
