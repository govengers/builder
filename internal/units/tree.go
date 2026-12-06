// Package units holds what the leader computes about a run's units from the run's tree alone
// (design B120, B121): the candidate package directories, each package's closure from its import
// clauses, and the tree part of a unit's content key. Nothing of the tree runs: it reads git
// objects and parses Go's import clauses, and no job's report narrows what it computes.
package units

import "context"

// The git modes of a tree's entries.
const (
	ModeDirectory  = "040000"
	ModeFile       = "100644"
	ModeExecutable = "100755"
	ModeSymlink    = "120000"
	ModeSubmodule  = "160000"
)

// Entry is one entry of a tree: its path relative to the tree's root (as /workspace holds it),
// its git mode and its object id.
type Entry struct {
	Path string
	Mode string
	ID   string
}

// Tree is a run's tree as the leader reads it from the project's repository (B80: the git objects
// of the bare repository, no checkout).
type Tree interface {
	// Entries answers every entry of the tree, recursively, its directories included.
	Entries(ctx context.Context) ([]Entry, error)
	// Blobs answers the content of each blob of ids.
	Blobs(ctx context.Context, ids []string) (map[string][]byte, error)
}
