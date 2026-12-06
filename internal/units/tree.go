// Package units holds what the leader computes about a run's units from the run's tree alone
// (design B120, B121): the candidate package directories, each package's closure from its import
// clauses, and the tree part of a unit's content key. Nothing of the tree runs: it reads git
// objects and parses Go's import clauses, and no job's report narrows what it computes. It also
// reads a unit's flush evidence from the unit's output (B122, B123).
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
// its git mode and its object id. The root itself is the entry with the path "".
type Entry struct {
	Path string
	Mode string
	ID   string
}

// Tree is a run's tree as the leader reads it from the project's repository (B80: the git objects
// of the bare repository, no checkout). Both reads stream: a bound that is passed is an error,
// never a partial answer.
type Tree interface {
	// Root answers the tree's own object id.
	Root() string
	// Entries hands every entry of the tree to visit, recursively, its directories included.
	Entries(ctx context.Context, visit func(Entry) error) error
	// Blobs hands each blob of ids to visit, at most maximum bytes of its head, and whether that
	// head is the whole blob.
	Blobs(ctx context.Context, ids []string, maximum int, visit func(id string, head []byte, complete bool) error) error
}
