package model

import (
	"fmt"
	"slices"

	"github.com/govengers/builder/internal/glob"
)

// SummaryNoInputs ends a part red whose inputs match no file of the run's tree (B141).
const SummaryNoInputs = "its inputs match nothing"

// ReadsInput says whether a file of the tree, named relative to its root, is one of inputs, each
// a pattern of package glob.
func ReadsInput(inputs []string, name string) bool {
	return slices.ContainsFunc(inputs, func(input string) bool { return glob.Match(input, name) })
}

// MatchedNothing answers the queued part whose inputs match nothing finished red: the one red of
// a run that never ran, a declaration's fault that a run of it would only repeat.
func (r Run) MatchedNothing() (Run, error) {
	if !r.IsPart() || r.State != RunStateQueued {
		return Run{}, fmt.Errorf("run %s is %s, only a queued part ends for its inputs: %w", r.ID, r.State, ErrConflict)
	}
	moved, err := r.moved(RunStateFinished)
	moved.Verdict, moved.Summary = VerdictRed, SummaryNoInputs
	return moved, err
}

// CutTree is the tree a part with inputs judges (B141): what they name of a run's tree, its commit
// and its totals.
type CutTree struct {
	Snapshot Snapshot
	Totals   TreeTotals
}
