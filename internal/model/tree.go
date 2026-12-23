package model

import (
	"errors"
	"fmt"
)

// TreeTotals are a tree's entries, the bytes of their contents and its submodule entries, as
// B71's bound counts them (B92): every entry `git ls-tree -r` lists is one file (regular files,
// executables, symlinks and submodule entries alike), a blob's size is its bytes (a symlink's is
// the length of its target's name, the bytes the link holds), a submodule entry has none.
type TreeTotals struct {
	Files      int64
	Bytes      int64
	Submodules int64
}

// Plus answers the totals with a difference added; a difference may be negative.
func (t TreeTotals) Plus(difference TreeTotals) TreeTotals {
	return TreeTotals{Files: t.Files + difference.Files, Bytes: t.Bytes + difference.Bytes, Submodules: t.Submodules + difference.Submodules}
}

// Minus answers the totals with other taken away.
func (t TreeTotals) Minus(other TreeTotals) TreeTotals {
	return TreeTotals{Files: t.Files - other.Files, Bytes: t.Bytes - other.Bytes, Submodules: t.Submodules - other.Submodules}
}

// DefaultWorkspaceMaximumFiles is B71's bound of a checkout's files, unless the server is
// configured with another (WORKSPACE_MAXIMUM_FILES).
const DefaultWorkspaceMaximumFiles = 200000

// TreeBounds are B71's bounds of a workspace: at most MaximumFiles files of at most
// MaximumBytes bytes in all.
type TreeBounds struct {
	MaximumFiles int64
	MaximumBytes int64
}

// Passed says whether a count that reached totals has passed the bounds for good: a count only
// grows, so a walk or the new sides of a difference that pass a bound or meet a submodule entry
// stop there (B92).
func (b TreeBounds) Passed(totals TreeTotals) bool {
	return totals.Submodules > 0 || totals.Files > b.MaximumFiles || totals.Bytes > b.MaximumBytes
}

// Cut answers the refusal of a count that stopped at totals, which Passed: a lower bound of the
// tree's totals, so it names the bound passed, not the tree's size (B92).
func (b TreeBounds) Cut(totals TreeTotals) error {
	switch {
	case totals.Submodules > 0:
		return ErrSubmodules
	case totals.Files > b.MaximumFiles:
		return fmt.Errorf("%w: more than %d files, at most %d files of %d bytes", ErrWorkspaceTooLarge, b.MaximumFiles, b.MaximumFiles, b.MaximumBytes)
	default:
		return fmt.Errorf("%w: more than %d bytes, at most %d files of %d bytes", ErrWorkspaceTooLarge, b.MaximumBytes, b.MaximumFiles, b.MaximumBytes)
	}
}

// The structural bounds of a tree's objects (B92), which make every count cost reads in proportion
// to the bounds, never to the tree: a tree whose objects list more entries than MaximumEntries
// (files and directories: a workspace holds no more directories than files allow), one tree
// object larger than MaximumEntries entries of the largest valid entry can be
// (MaximumTreeObjectBytes), an entry's name longer than MaximumNameBytes or its path longer than
// MaximumPathBytes (a file system's limits of a name and a path, which the workspace's writer
// refuses too) is refused like a tree over the bounds. The count keeps no entry it counted, but git inflates each tree object whole in its own
// memory, so the name bound is what bounds git's: about 118 MB per tree object at the default
// bounds.
const (
	MaximumNameBytes = 255
	MaximumPathBytes = 4096
	// largestEntryBytes is the largest valid entry of a tree object: a mode of 6 digits, a space,
	// a name of MaximumNameBytes, its NUL and a SHA-256 id.
	largestEntryBytes = 6 + 1 + MaximumNameBytes + 1 + 32
)

// MaximumEntries are the most entries, files and directories, that the objects of a tree within
// the bounds list: twice MaximumFiles.
func (b TreeBounds) MaximumEntries() int64 { return 2 * b.MaximumFiles }

// MaximumTreeObjectBytes is the largest tree object, one directory's listing, a count reads:
// MaximumEntries of the largest valid entry, so no tree within B71's bounds and the name bound is
// refused for its listing's size alone.
func (b TreeBounds) MaximumTreeObjectBytes() int64 { return b.MaximumEntries() * largestEntryBytes }

// CutEntries is the refusal of a tree whose objects list more than MaximumEntries entries.
func (b TreeBounds) CutEntries() error {
	return fmt.Errorf("%w: more than %d files and directories, at most %d files of %d bytes", ErrWorkspaceTooLarge, b.MaximumEntries(), b.MaximumFiles, b.MaximumBytes)
}

// CutTreeObject is the refusal of a tree with one directory listing of size bytes, more than
// MaximumTreeObjectBytes.
func (b TreeBounds) CutTreeObject(size int64) error {
	return fmt.Errorf("%w: a directory of %d bytes, at most %d bytes", ErrWorkspaceTooLarge, size, b.MaximumTreeObjectBytes())
}

// CutName is the refusal of a tree with a name longer than MaximumNameBytes.
func CutName() error {
	return fmt.Errorf("%w: a name of more than %d bytes", ErrWorkspaceTooLarge, MaximumNameBytes)
}

// CutPath is the refusal of a tree with a path longer than MaximumPathBytes: nested names that no
// workspace can hold, and whose listing grows with the square of their depth.
func CutPath() error {
	return fmt.Errorf("%w: a path of more than %d bytes", ErrWorkspaceTooLarge, MaximumPathBytes)
}

// Refused says whether err is a refusal of Check or Cut: a tree over the bounds or with a
// submodule.
func Refused(err error) bool {
	return errors.Is(err, ErrWorkspaceTooLarge) || errors.Is(err, ErrSubmodules)
}

// Check answers nil for totals within the bounds and without submodules, ErrSubmodules for a tree
// with a submodule entry, ErrWorkspaceTooLarge for one over a bound (B67, B71, B92).
func (b TreeBounds) Check(totals TreeTotals) error {
	if totals.Submodules > 0 {
		return fmt.Errorf("%d submodule entries: %w", totals.Submodules, ErrSubmodules)
	}
	if totals.Files > b.MaximumFiles || totals.Bytes > b.MaximumBytes {
		return fmt.Errorf("%w: %d files of %d bytes, at most %d files of %d bytes",
			ErrWorkspaceTooLarge, totals.Files, totals.Bytes, b.MaximumFiles, b.MaximumBytes)
	}
	return nil
}
