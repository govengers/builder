package model

import (
	"time"

	"github.com/google/uuid"
)

// RunUnitView is one attempt of a unit as its run's page reads it: with the agent that holds or
// held it, nil and empty for an attempt no agent ever got.
type RunUnitView struct {
	RunUnit
	AgentID    *uuid.UUID
	AgentName  string
	AssignedAt *time.Time
	// Execution is what the read for the run's log alone has of the attempt's assignment, nil
	// without one: its agent, fence, state, end and summary, and the length of the log its agent
	// reported at its end, which say what of its log is owed (B128, B163).
	Execution *Assignment
	// Tests is what is shown of the attempt's tests, nil without results and in the read for the
	// run's log; the decision of a view carries none.
	Tests *RunUnitTestSummary
}

// RunUnitTestSummary counts an attempt's tests, those its results did not keep as omitted, and
// names a bounded number of the failed ones.
type RunUnitTestSummary struct {
	Passed, Failed, Skipped, Omitted int
	FailedNames                      []string
}
