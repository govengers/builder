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

// PanicBeforeWriting makes every later write of an entry at path panic until the test ends.
func PanicBeforeWriting(test interface{ Cleanup(func()) }, path string) {
	beforeWrite = func(listed entry) {
		if listed.path == path {
			panic("an injected panic before writing " + path)
		}
	}
	test.Cleanup(func() { beforeWrite = func(entry) {} })
}
