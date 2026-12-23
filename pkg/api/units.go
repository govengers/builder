package api

import (
	"time"

	"github.com/google/uuid"
)

// RunUnitItem is one attempt of a unit of a run (design B122 to B126).
type RunUnitItem struct {
	ID        string `json:"id"`   // the unit and the attempt, unique within the run
	Unit      string `json:"unit"` // the package's import path
	Directory string `json:"directory"`
	Attempt   int    `json:"attempt"`
	State     string `json:"state"` // queued, assigned, decided or cancelled
	Outcome   string `json:"outcome"`
	Source    string `json:"source"`
	// ReusedFrom is the run whose result a reused unit took (B122); Contradicts the run whose
	// stored green a red one contradicts (B160): an input is missing from its key, or a test is flaky.
	ReusedFrom  *uuid.UUID `json:"reusedFrom"`
	Contradicts *uuid.UUID `json:"contradicts"`
	Notice      string     `json:"notice"`
	DurationMs  *int64     `json:"durationMs"`
	Summary     string     `json:"summary"`
	// Tests counts its tests, nil without results; FailedTests names the failed ones kept.
	Tests       *RunUnitTestCounts `json:"tests"`
	FailedTests []string           `json:"failedTests"`
	Log         *string            `json:"log"` // a compile red's compiler output
	DecidedAt   *time.Time         `json:"decidedAt"`
	// AssignmentID is the execution's, whose log is the attempt's; nil for one never held.
	AssignmentID *uuid.UUID `json:"assignmentId"`
	// AgentID and Agent name the agent that holds or held it, AssignedAt since when.
	AgentID    *uuid.UUID `json:"agentId"`
	Agent      string     `json:"agent"`
	AssignedAt *time.Time `json:"assignedAt"`
}

// RunUnitTestCounts count an attempt's tests; Omitted are those its results did not name.
type RunUnitTestCounts struct {
	Passed  int `json:"passed"`
	Failed  int `json:"failed"`
	Skipped int `json:"skipped"`
	Omitted int `json:"omitted"`
}

// RunUnitCountsItem counts a run's unit attempts; the last four count notices beside outcomes.
type RunUnitCountsItem struct {
	Queued        int `json:"queued"`
	Running       int `json:"running"`
	Green         int `json:"green"`
	Red           int `json:"red"`
	Errored       int `json:"errored"`
	Cancelled     int `json:"cancelled"`
	NotCached     int `json:"notCached"`
	CompileFailed int `json:"compileFailed"`
	NoReport      int `json:"noReport"`
	InvalidName   int `json:"invalidName"`
}

// FirstFailure is a units run's first red unit (B124), known while the others still run. Tests
// are its failed tests' names, none where it failed without one.
type FirstFailure struct {
	Unit      string   `json:"unit"`
	Attempt   int      `json:"attempt"`
	Tests     []string `json:"tests"`
	WillRetry bool     `json:"willRetry"`
}
