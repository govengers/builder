package model

import (
	"github.com/google/uuid"
)

// UnitJournal is what the record says of a units run's own log (B128), read at once.
type UnitJournal struct {
	RunState    RunState
	FilesPruned bool
	// Owed is that the log has its row and more may come into it.
	Owed bool
	// Length is how many bytes of the file count, BuildDone that the build's share is in.
	Length    int64
	BuildDone bool
	// Build is the run's build, nil before it has one.
	Build *BuildLogSource
}

// UnitLogCommit is one part appended to a units run's own log, as the record counts it: Counted
// bytes before it, Length after it, and the units whose lines it holds.
type UnitLogCommit struct {
	Run             uuid.UUID
	Counted, Length int64
	BuildDone       bool
	Lines           []RunUnitView
}

// FoundRunUnit is a unit's attempt as one read saw it: with its run's state and the fence of its
// assignment, 0 without one.
type FoundRunUnit struct {
	RunUnit
	RunState RunState
	Fence    int64
}

// BuildLogSource is the build whose log a units run's own log begins with.
type BuildLogSource struct {
	ID    uuid.UUID
	Fence int64
	State AssignmentState
	// Stages are its agent's, known with its verdict.
	Stages AgentStages
	// LogBytes is the recorded length of its log, nil where none is (B89).
	LogBytes *int64
}

// AttemptStanding is what the record says of one build's or unit's assignment, read at once: what
// decides whether more may come into its log, and how its stream ends (B128).
type AttemptStanding struct {
	RunState    RunState
	RunVerdict  Verdict
	FilesPruned bool
	Fence       int64
	State       AssignmentState
	// Outcome is the assignment's: its verdict, exit code and whether it ran into its timeout.
	Outcome Outcome
	// Unit is how the unit's attempt stands, empty for a build; Source and UnitVerdict its
	// decision's once decided.
	Unit        RunUnitState
	Source      UnitSource
	UnitVerdict Verdict
}
