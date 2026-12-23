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
	// LogBytes is the length of the log its agent reported at its end, nil before; read for the
	// run's log alone (B128).
	LogBytes *int64
	// LogFence is its assignment's fence, which names its log, 0 without one; read for the run's
	// log alone.
	LogFence int64
	// Tests is what is shown of the attempt's tests, nil without results and in the read for the
	// run's log; the decision of a view carries none.
	Tests *RunUnitTestSummary
	// Contradicts is the run whose stored green of the same key this red attempt contradicts
	// (B160): an input missing from the key, or a flaky test.
	Contradicts *uuid.UUID
}

// RunUnitTestSummary counts an attempt's tests, those its results did not keep as omitted, and
// names a bounded number of the failed ones.
type RunUnitTestSummary struct {
	Passed, Failed, Skipped, Omitted int
	FailedNames                      []string
}
