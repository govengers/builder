package model

import (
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

// TreeBounds are B71's bounds of a workspace: at most MaximumFiles files of at most
// MaximumBytes bytes in all.
type TreeBounds struct {
	MaximumFiles int64
	MaximumBytes int64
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
