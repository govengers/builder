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

// WriterCount is writers, and SetWriters has workspaces write with count of them, whatever the
// processors.
var WriterCount = writers

func SetWriters(workspaces *Workspaces, count int) { workspaces.writers = count }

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

// KeptFailure records failures one after another as a writing's writers would and answers the one
// kept.
func KeptFailure(stop func(), failures ...error) error {
	kept := firstFailure{stop: stop}
	for _, failure := range failures {
		kept.record(failure)
	}
	return kept.get()
}
