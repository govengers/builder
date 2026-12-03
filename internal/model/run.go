package model

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
)

// RunState is where a run is: waiting for its push, queued for a sandbox, running, finished
// with a verdict, or cancelled.
type RunState string

// The states of a run.
const (
	RunStateWaiting   RunState = "waiting"
	RunStateQueued    RunState = "queued"
	RunStateRunning   RunState = "running"
	RunStateFinished  RunState = "finished"
	RunStateCancelled RunState = "cancelled"
)

// RunStates are every state, in the order the generated clients list them.
func RunStates() []RunState {
	return []RunState{RunStateWaiting, RunStateQueued, RunStateRunning, RunStateFinished, RunStateCancelled}
}

// runTransitions are the legal moves of a run, the one place that decides them. A finished or
// cancelled run moves no more.
var runTransitions = map[RunState][]RunState{
	RunStateWaiting: {RunStateQueued, RunStateCancelled},
	RunStateQueued:  {RunStateRunning, RunStateCancelled},
	RunStateRunning: {RunStateFinished, RunStateCancelled},
}

// CanBecome says whether a run in this state may move to next.
func (s RunState) CanBecome(next RunState) bool {
	return slices.Contains(runTransitions[s], next)
}

// Verdict is the answer of a finished run (B14): `red` is a statement about the tree, `errored`
// one about the infrastructure, never a red.
type Verdict string

// The verdicts of a finished run.
const (
	VerdictGreen   Verdict = "green"
	VerdictRed     Verdict = "red"
	VerdictErrored Verdict = "errored"
)

// Verdicts are every verdict, in the order the generated clients list them.
func Verdicts() []Verdict { return []Verdict{VerdictGreen, VerdictRed, VerdictErrored} }

// maximumSummaryLength bounds a run's summary line, in bytes, as the database does.
const maximumSummaryLength = 500

// objectIDPattern is a git object id, SHA-1 or SHA-256, as git prints it.
var objectIDPattern = regexp.MustCompile(`^[0-9a-f]{40}([0-9a-f]{24})?$`)

// Run is one request to judge a tree with a project's recipe. The times say when it entered
// each state; Verdict is empty until it finished.
type Run struct {
	ID          uuid.UUID
	ProjectID   uuid.UUID
	Project     string
	Recipe      string
	State       RunState
	Verdict     Verdict
	Commit      string
	Tree        string
	ExitCode    *int
	Summary     string
	RequestedBy uuid.UUID
	CancelledBy *uuid.UUID
	CreatedAt   time.Time
	QueuedAt    *time.Time
	StartedAt   *time.Time
	FinishedAt  *time.Time
	CancelledAt *time.Time
}

// RefName is the ref a run's snapshot is pushed to (B10).
func (r Run) RefName() string { return "refs/runs/" + r.ID.String() }

// Snapshot is the tree a run judges: the pushed commit and its tree.
type Snapshot struct {
	Commit string
	Tree   string
}

// Outcome is what a finished run reports: its verdict, the recipe's exit code when it exited,
// and one summary line.
type Outcome struct {
	Verdict  Verdict
	ExitCode *int
	Summary  string
}

// Queued answers the run queued with its snapshot: its push arrived.
func (r Run) Queued(snapshot Snapshot) (Run, error) {
	broken := violations{}
	if !objectIDPattern.MatchString(snapshot.Commit) {
		broken.add("commit", "a git object id")
	}
	if !objectIDPattern.MatchString(snapshot.Tree) {
		broken.add("tree", "a git object id")
	}
	if err := broken.err(); err != nil {
		return Run{}, err
	}
	moved, err := r.moved(RunStateQueued)
	moved.Commit, moved.Tree = snapshot.Commit, snapshot.Tree
	return moved, err
}

// Started answers the run running: a sandbox took it.
func (r Run) Started() (Run, error) {
	return r.moved(RunStateRunning)
}

// Finished answers the run finished with its outcome. A green run exited 0 and a red one
// exited otherwise (B14); an errored one may not have exited at all.
func (r Run) Finished(outcome Outcome) (Run, error) {
	if err := outcome.validate(); err != nil {
		return Run{}, err
	}
	moved, err := r.moved(RunStateFinished)
	moved.Verdict, moved.ExitCode, moved.Summary = outcome.Verdict, outcome.ExitCode, outcome.Summary
	return moved, err
}

// Cancelled answers the run cancelled by caller, who must be its requester or an admin.
func (r Run) Cancelled(caller Caller) (Run, error) {
	if !CanCancel(r, caller) {
		return Run{}, fmt.Errorf("cancel run %s: %w", r.ID, ErrPermissionDenied)
	}
	moved, err := r.moved(RunStateCancelled)
	moved.CancelledBy = &caller.KeyID
	return moved, err
}

// CanCancel says whether caller may cancel the run: its requester or an admin.
func CanCancel(run Run, caller Caller) bool {
	return caller.IsAdmin() || run.RequestedBy == caller.KeyID
}

func (r Run) moved(next RunState) (Run, error) {
	if !r.State.CanBecome(next) {
		return Run{}, fmt.Errorf("run %s is %s, it cannot become %s: %w", r.ID, r.State, next, ErrConflict)
	}
	moved := r
	moved.State = next
	return moved, nil
}

func (o Outcome) validate() error {
	broken := violations{}
	switch o.Verdict {
	case VerdictGreen:
		if o.ExitCode == nil || *o.ExitCode != 0 {
			broken.add("exitCode", "0 for a green run")
		}
	case VerdictRed:
		if o.ExitCode == nil || *o.ExitCode == 0 {
			broken.add("exitCode", "not 0 for a red run")
		}
	case VerdictErrored:
	default:
		broken.add("verdict", "green, red or errored")
	}
	if o.Summary != SummaryLine(o.Summary) {
		broken.add("summary", "one line of valid UTF-8, at most 500 bytes")
	}
	return broken.err()
}

// SummaryLine cuts text to what a run's summary holds: its first line, at most 500 bytes of
// valid UTF-8, never splitting a character.
func SummaryLine(text string) string {
	line, _, _ := strings.Cut(strings.ToValidUTF8(text, "�"), "\n")
	line = strings.TrimSuffix(line, "\r")
	if len(line) <= maximumSummaryLength {
		return line
	}
	cut := maximumSummaryLength
	for !utf8.RuneStart(line[cut]) {
		cut--
	}
	return line[:cut]
}

// NewRun is a run to request: the project and recipe by name, and the commit when the caller's
// commit is on the project's origin already (B11).
type NewRun struct {
	Project string
	Recipe  string
	Ref     *string
}

// Validate names the fields of the run that break a rule.
func (r NewRun) Validate() error {
	broken := violations{}
	if r.Project == "" {
		broken.add("project", "required")
	}
	if r.Recipe == "" {
		broken.add("recipe", "required")
	}
	if r.Ref != nil && !objectIDPattern.MatchString(*r.Ref) {
		broken.add("ref", "a commit hash: 40 or 64 lower-case hex digits")
	}
	return broken.err()
}

// InitialState is the state a requested run starts in: queued when its commit is given, else
// waiting for its push.
func (r NewRun) InitialState() RunState {
	if r.Ref != nil {
		return RunStateQueued
	}
	return RunStateWaiting
}

// RequestedRun is a run just requested, with the push token that is shown this once; empty for
// a run that waits for no push.
type RequestedRun struct {
	Run
	PushToken string
}
