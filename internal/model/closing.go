package model

import (
	"slices"
	"strconv"

	"github.com/govengers/builder/internal/glob"
)

// The bounds of a part's outputs (B140). A pattern is a file's name between agents, so it keeps
// that name's bound (B144).
const (
	maximumOutputs            = 20
	maximumOutputPatternBytes = 1024
)

// ClosingPartName is the closing part's name, which no other part has.
const ClosingPartName = "closing"

// ClosingPart is the recipe's closing part, false for a recipe without one.
func (r Run) ClosingPart() (Part, bool) {
	if count := len(r.Recipe.Parts); count > 0 && r.Recipe.Parts[count-1].Closing {
		return r.Recipe.Parts[count-1], true
	}
	return Part{}, false
}

// ClosingRun is the run of the closing part, without its id, at the commit of the other parts;
// false for a recipe without one.
func (r Run) ClosingRun(commit string) (Run, bool) {
	part, found := r.ClosingPart()
	if !found {
		return Run{}, false
	}
	return r.partRun(part, commit), true
}

// validateOutputs names the broken rules of the outputs and of the closing part at parts[index],
// under entry.
func validateOutputs(broken violations, entry string, parts []Part, index int) {
	part := parts[index]
	switch {
	case part.Closing && (index != len(parts)-1 || index == 0 || part.Name != ClosingPartName):
		broken.add(entry+".closing", "one closing part, after at least one other part")
	case part.Closing && (part.Shards != 1 || part.Outputs != nil || part.Inputs != nil || part.Needs != nil):
		broken.add(entry+".closing", "a closing part has no shards, outputs, inputs or needs: it runs on the whole tree, after every part")
	case !part.Closing && part.Name == ClosingPartName:
		broken.add(entry+".name", strconv.Quote(ClosingPartName)+" is the closing part's name")
	}
	seen := slices.Compact(slices.Sorted(slices.Values(part.Outputs)))
	if len(part.Outputs) > maximumOutputs || len(seen) != len(part.Outputs) || slices.ContainsFunc(part.Outputs, func(pattern string) bool { return !ValidOutputPattern(pattern) }) {
		broken.add(entry+".outputs", "at most 20 unique patterns relative to /workspace, each a path.Match pattern without \".\" or \"..\", optionally ending in \"/...\"")
	}
}

// ValidOutputPattern says whether pattern is one a part may declare: a pattern of package glob of a bounded
// length, so it names files below the workspace only.
func ValidOutputPattern(pattern string) bool {
	return len(pattern) <= maximumOutputPatternBytes && glob.Valid(pattern)
}

// ClosingNotRun says on the outcome of the other parts that the closing part never started
// (B140): the first part in declared order that is not green is named, before the rest of the
// summary, so the 500-byte bound never takes it. It answers the outcome and the split run's log
// line.
func ClosingNotRun(outcome Outcome, parts []Run) (Outcome, string) {
	for _, part := range sortedByID(parts) {
		if part.Verdict == VerdictGreen {
			continue
		}
		verdict := string(part.Verdict)
		if part.State == RunStateCancelled {
			verdict = string(RunStateCancelled)
		}
		reason := "closing not run: " + part.PartLabel() + " is " + verdict
		outcome.Summary = SummaryLine(reason + "; " + outcome.Summary)
		return outcome, "[builder] " + reason + "\n"
	}
	return outcome, ""
}
