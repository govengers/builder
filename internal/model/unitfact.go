package model

import (
	"time"

	"github.com/google/uuid"
)

// UnitSource is where a decided unit attempt's outcome came from (B129): executed on an agent,
// decided from the build's report, replayed from a stored result (B122), or attached to an
// execution of the same key (B126).
type UnitSource string

// The sources of a unit attempt.
const (
	UnitExecuted UnitSource = "executed"
	UnitBuild    UnitSource = "build" // decided from the build's report: a compile red, an unreported candidate
	UnitReplayed UnitSource = "replayed"
	UnitAttached UnitSource = "attached"
)

// UnitNotice is what a decided unit attempt says beside its outcome (B129); empty for none.
type UnitNotice string

// The notices of a unit attempt.
const (
	UnitCompileFailed UnitNotice = "compile-failed"
	UnitNoReport      UnitNotice = "no-report"
	UnitNotCached     UnitNotice = "not-cached"
	UnitInvalidName   UnitNotice = "invalid-name" // a unit named with a NUL or bytes not UTF-8, decided red, its name quoted
	UnitStoredRed     UnitNotice = "stored-red"
	UnitFlaky         UnitNotice = "flaky"
)

// UnitAttemptFact is the fact record of one decided attempt of a unit (B41, B129), written with its
// run's fact after the verdict: the unit by its import path and directory, its attempt, source,
// outcome, duration and notice, its full key (zero when none was computed), and for an executed
// attempt its assignment, agent and session, its wait for an agent and its stages (the leader's
// deliver and report, the agent's own, B99). Tests are the attempt's executed tests, TestsOmitted
// the ones B123's bound left out.
type UnitAttemptFact struct {
	Unit         string
	Directory    string
	Attempt      int64
	Source       UnitSource
	Outcome      Verdict
	Duration     *time.Duration // the command's; none for one decided from the build's report
	Retry        bool
	Notice       UnitNotice
	FullKey      UnitKey
	Assignment   *uuid.UUID
	Agent        *uuid.UUID
	AgentSession *uuid.UUID
	Queue        *time.Duration
	Stages       AgentStages
	TestsOmitted int64
	Tests        []UnitTest
}
