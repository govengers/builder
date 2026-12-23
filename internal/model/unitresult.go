package model

import (
	"encoding/hex"
	"time"

	"github.com/google/uuid"
)

// UnitKey is a sha256 of B121: a unit's static key (its binary, flags, timeout, fixtures, image
// and execution policy) or its full key (the static key and the entries of what it read).
type UnitKey [32]byte

// String is the key in hexadecimal.
func (k UnitKey) String() string { return hex.EncodeToString(k[:]) }

// IsZero says whether the key is the zero value: a key nobody computed.
func (k UnitKey) IsZero() bool { return k == UnitKey{} }

// Trust is a run's trust (B114): clean when its tree is on a protected branch's first-parent
// chain, snapshot otherwise.
type Trust string

// The trusts of a run.
const (
	TrustClean    Trust = "clean"
	TrustSnapshot Trust = "snapshot"
)

// Replays are the trusts of the stored results a run of this trust replays (B122): a clean run
// only clean ones, so a snapshot run's write never decides a clean run (B115); a snapshot run both.
func (t Trust) Replays() []Trust {
	if t == TrustClean {
		return []Trust{TrustClean}
	}
	return []Trust{TrustClean, TrustSnapshot}
}

// Valid says whether the trust is one of the two.
func (t Trust) Valid() bool { return t == TrustClean || t == TrustSnapshot }

// InputSet is what a unit's test binary was seen to read outside its closure (B121), stored per
// project and static key with the execution that read it: Paths of the tree and the names of the
// Environment variables it read. Only an execution that ended through the testing framework's own
// end stores one (B122); a set never crosses a project.
type InputSet struct {
	ID          uuid.UUID
	Project     uuid.UUID
	StaticKey   UnitKey
	Paths       []string
	Environment []string
	Run         uuid.UUID
	Unit        string
	Attempt     int
	StoredAt    time.Time
}

// UnitTest is one test of an executed unit, from test2json: its name, its final outcome (pass,
// fail or skip) and its duration.
type UnitTest struct {
	Name     string        `json:"name"`
	Outcome  string        `json:"outcome"`
	Duration time.Duration `json:"durationNanoseconds"`
}

// UnitResult is a stored result of a unit (B122), one per project, full key and trust: its
// outcome (green or red, never errored), the execution that judged it (its run, unit, attempt and
// assignment, whose directory holds its log), its duration and tests (TestsOmitted the ones the
// store left out of an over-long list, B123's optional detail), the input set its full key was
// computed from and when it was judged, by the database's clock.
type UnitResult struct {
	Project      uuid.UUID
	FullKey      UnitKey
	Trust        Trust
	Outcome      Verdict
	Run          uuid.UUID
	Unit         string
	Attempt      int
	Assignment   uuid.UUID
	Duration     time.Duration
	Tests        []UnitTest
	TestsOmitted int
	// Passed and Skipped count its tests, those left out included.
	Passed   int
	Skipped  int
	InputSet uuid.UUID
	JudgedAt time.Time
}

// UnitExecution is what an execution of a unit offers the result store (B122): the result under
// the full key computed from Set, and Complete when the binary ended through the testing
// framework's own end (its bare PASS or FAIL line with the matching exit status and a final event
// for every test that ran). An incomplete execution stores nothing, neither its result nor its set.
type UnitExecution struct {
	Result   UnitResult
	Set      InputSet
	Complete bool
}
