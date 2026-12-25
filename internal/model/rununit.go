package model

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/units"
)

// RunUnitState is where one attempt of a unit is: waiting for an agent, held by one, decided or
// cancelled. A decided or cancelled unit is final: a retry is a new attempt.
type RunUnitState string

// The states of a unit attempt.
const (
	UnitQueued    RunUnitState = "queued"
	UnitAssigned  RunUnitState = "assigned"
	UnitDecided   RunUnitState = "decided"
	UnitCancelled RunUnitState = "cancelled"
)

// MaximumUnitRequeues is how often a unit whose agent was lost waits again (B143); the next loss
// decides it errored.
const MaximumUnitRequeues = 2

// The bounds of a unit's import path and directory in bytes (00056): the import path is part of
// the index entries, which hold at most a third of a page.
const (
	maximumUnitName      = 2048
	maximumUnitDirectory = 4096
)

// The verdicts of a unit whose names the database cannot store as they are.
const (
	summaryInvalidName = "the package's directory or import path is not valid UTF-8 text"
	summaryLongName    = "the package's import path or directory is too long"
	summaryUnplannable = "the package's directory is too long or holds a character a build's plan cannot"
)

// RunUnit is one attempt of a unit of a run: the durable record of its place in the queue and of
// its decision, also of a unit that never got an assignment.
type RunUnit struct {
	Run     uuid.UUID
	Unit    string // the package's import path, as Assignment.Unit
	Attempt int
	// Directory is the package's directory below the workspace, "." for its root.
	Directory string
	Project   uuid.UUID
	Recipe    string
	// Binary is its test binary as the build reported it, nil for a unit decided from the report.
	Binary *UnitBinary
	// Rank is its place in its run's order.
	Rank  int
	State RunUnitState
	// Requeues counts the agents lost under it.
	Requeues int
	// QueuedAt is when it was written queued, nil for one written decided.
	QueuedAt *time.Time
	// Assignment is the one that holds or held it, nil until it is first held.
	Assignment *uuid.UUID
	// Decision and DecidedAt are set exactly when it is decided.
	Decision  *UnitDecision
	DecidedAt *time.Time
}

// UnitHistory is what a unit of a project's recipe did before, which orders a run's units (B124).
type UnitHistory struct {
	// Median is of its last executed attempts' durations, nil without any.
	Median *time.Duration
	// Failed says it is red in the newest run of the recipe, of the run's line if it has one, that
	// executed a unit.
	Failed bool
}

// UnitBinary is a unit's test binary: the build report's index of it and the agent's hash (B120).
type UnitBinary struct {
	Index  int
	SHA256 [sha256.Size]byte
}

// UnitDecision is how a unit attempt ended: its outcome and where it came from (B129), and what
// is shown of it. Log is a compile red's compiler output; Duration an executed unit's command.
type UnitDecision struct {
	Outcome  Verdict
	Source   UnitSource
	Notice   UnitNotice
	Replayed *ReplayedUnit
	FullKey  UnitKey
	Duration *time.Duration
	Tests    *RunUnitTests
	Log      string
	Summary  string
}

// ReplayedUnit is the attempt whose stored result answered a replayed unit (B122).
type ReplayedUnit struct {
	Run     uuid.UUID
	Unit    string
	Attempt int
}

// RunUnitTests are a unit attempt's tests as its results carry them (B123): the counts and,
// unless Summarised dropped some, every test.
type RunUnitTests struct {
	Tests      []units.TestResult `json:"tests"`
	Passed     int                `json:"passed"`
	Failed     int                `json:"failed"`
	Skipped    int                `json:"skipped"`
	Summarised bool               `json:"summarised"`
}

// NewRunUnit is the first attempt of a unit of run, waiting for an agent; its caller sets its
// rank and binary. A unit whose import path or directory cannot be stored as it is (not UTF-8, a
// NUL, past its bound) is decided red at once, such names written quoted or cut.
func NewRunUnit(run Run, importPath, directory string) RunUnit {
	unit := RunUnit{
		Run: run.ID, Unit: importPath, Attempt: 1, Directory: directory, Project: run.ProjectID, Recipe: run.Recipe.Name,
		State: UnitQueued,
	}
	summary := summaryInvalidName
	if storableText(importPath) && storableText(directory) {
		if len(importPath) <= maximumUnitName && len(directory) <= maximumUnitDirectory {
			return unit
		}
		summary = summaryLongName
	}
	unit.Unit, unit.Directory = quotedName(importPath, maximumUnitName), quotedName(directory, maximumUnitDirectory)
	unit.State = UnitDecided
	unit.Decision = &UnitDecision{Outcome: VerdictRed, Source: UnitBuild, Notice: UnitInvalidName, Summary: summary}
	return unit
}

// InvalidUnit is the attempt of a candidate no plan can name (B120): decided red at once, its
// names quoted.
func InvalidUnit(run Run, importPath, directory string) RunUnit {
	unit := NewRunUnit(run, importPath, directory)
	if unit.State == UnitDecided {
		return unit
	}
	unit.Unit, unit.Directory = quotedName(importPath, maximumUnitName), quotedName(directory, maximumUnitDirectory)
	unit.State = UnitDecided
	unit.Decision = &UnitDecision{Outcome: VerdictRed, Source: UnitBuild, Notice: UnitInvalidName, Summary: summaryUnplannable}
	return unit
}

// quotedName is name in Go's quoted ASCII form, unique for every name; one that would pass
// maximum is cut and ends in its hash.
func quotedName(name string, maximum int) string {
	quoted := strconv.QuoteToASCII(name)
	if len(quoted) <= maximum {
		return quoted
	}
	sum := sha256.Sum256([]byte(name))
	suffix := "..." + hex.EncodeToString(sum[:])
	return quoted[:maximum-len(suffix)] + suffix
}

// Assigned answers the waiting unit held under assignment.
func (u RunUnit) Assigned(assignment uuid.UUID) (RunUnit, error) {
	if u.State != UnitQueued {
		return RunUnit{}, u.conflict("assign")
	}
	u.State, u.Assignment = UnitAssigned, &assignment
	return u, nil
}

// Executed answers the unit decided by the execution of assignment, which holds it.
func (u RunUnit) Executed(assignment uuid.UUID, decision UnitDecision) (RunUnit, error) {
	if !u.heldBy(assignment) {
		return RunUnit{}, u.conflict("finish")
	}
	decision.Source = UnitExecuted
	return u.decided(decision)
}

// Decided answers the waiting unit decided without an execution of its own: from the build's
// report, a replay or an attachment.
func (u RunUnit) Decided(decision UnitDecision) (RunUnit, error) {
	if u.State != UnitQueued || decision.Source == UnitExecuted {
		return RunUnit{}, u.conflict("decide")
	}
	return u.decided(decision)
}

// decided checks the decision and makes its text storable: text of the tree, the report or the
// agent is never a reason to fail.
func (u RunUnit) decided(decision UnitDecision) (RunUnit, error) {
	broken := violations{}
	if decision.Outcome != VerdictGreen && decision.Outcome != VerdictRed && decision.Outcome != VerdictErrored {
		broken.add("outcome", "green, red or errored")
	}
	if !slices.Contains([]UnitSource{UnitExecuted, UnitBuild, UnitReplayed, UnitAttached}, decision.Source) {
		broken.add("source", "executed, build, replayed or attached")
	}
	if (decision.Source == UnitReplayed) != (decision.Replayed != nil) {
		broken.add("replayed", "named exactly by a replayed unit")
	}
	if err := broken.err(); err != nil {
		return RunUnit{}, err
	}
	decision.Summary, decision.Log = SummaryLine(decision.Summary), cleanText(decision.Log)
	if decision.Tests != nil {
		tests := *decision.Tests
		tests.Tests = slices.Clone(tests.Tests)
		for index := range tests.Tests {
			tests.Tests[index].Name = cleanText(tests.Tests[index].Name)
		}
		decision.Tests = &tests
	}
	u.State, u.Decision = UnitDecided, &decision
	return u, nil
}

// Cancelled answers the open unit cancelled.
func (u RunUnit) Cancelled() (RunUnit, error) {
	if u.State != UnitQueued && u.State != UnitAssigned {
		return RunUnit{}, u.conflict("cancel")
	}
	u.State = UnitCancelled
	return u, nil
}

// AgentLost answers the unit assignment holds after its agent was lost: waiting again, at most
// MaximumUnitRequeues times, then decided errored (B143). It keeps the assignment's id: a run
// has one assignment per unit attempt, so the next hold takes the given up one again with a
// higher fence, a move of Assignment that the planner brings.
func (u RunUnit) AgentLost(assignment uuid.UUID) (RunUnit, error) {
	if !u.heldBy(assignment) {
		return RunUnit{}, u.conflict("lose the agent of")
	}
	if u.Requeues >= MaximumUnitRequeues {
		return u.decided(UnitDecision{Outcome: VerdictErrored, Source: UnitExecuted, Summary: SummaryLostAgent})
	}
	u.State, u.Requeues = UnitQueued, u.Requeues+1
	return u, nil
}

func (u RunUnit) heldBy(assignment uuid.UUID) bool {
	return u.State == UnitAssigned && u.Assignment != nil && *u.Assignment == assignment
}

func (u RunUnit) conflict(move string) error {
	return fmt.Errorf("%s unit %s of run %s, attempt %d: it is %s: %w", move, u.Unit, u.Run, u.Attempt, u.State, ErrConflict)
}

// cleanText is text as the database stores it: bytes that are not UTF-8 as U+FFFD, no NUL.
func cleanText(text string) string {
	return strings.ReplaceAll(strings.ToValidUTF8(text, "�"), "\x00", "")
}

// WaitingUnits are the units of one project's units runs that wait for a slot: how many, and since
// when the oldest of their runs is queued. A project's units of first runs, of last runs and its
// others wait apart (B174).
type WaitingUnits struct {
	Project uuid.UUID
	Units   int
	Since   time.Time
	// First says they are units of runs that go first.
	First bool
	// Last says they are units of runs that go last.
	Last bool
}

// RankedAt is what they take their turn by within their project (B174).
func (w WaitingUnits) RankedAt() time.Time { return RankedAt(w.Since, w.First) }
