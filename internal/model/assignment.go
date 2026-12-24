package model

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// AssignmentKind is what an assignment runs (B123): an M3 run's command, a units run's build, or
// one attempt of one of its units.
type AssignmentKind string

// The kinds of assignments.
const (
	AssignmentKindCommand AssignmentKind = "command"
	AssignmentKindBuild   AssignmentKind = "build"
	AssignmentKindUnit    AssignmentKind = "unit"
)

// AssignmentState is how far an assignment is: `assigned` while the agent's slot is taken, then
// `finished` with the agent's verdict or `given_up` when the leader ended it without one (the
// agent lost, restarted or revoked, its backstop passed, or its run cancelled; B83, B85, B86).
type AssignmentState string

// The states of an assignment.
const (
	AssignmentStateAssigned AssignmentState = "assigned"
	AssignmentStateFinished AssignmentState = "finished"
	AssignmentStateGivenUp  AssignmentState = "given_up"
)

// Assignment is what the leader handed to an agent (B83, B123): its id (an M3 run's one
// assignment has the run's id, B130), its run and kind, the agent's key and the session of its
// process that took it, and its fence, which every frame about it carries and which a new
// assignment of the same id raises. Its outcome and the stages the leader saw and the agent
// reported are its own; the run of an M3 assignment is a copy of it.
type Assignment struct {
	ID   uuid.UUID
	Run  uuid.UUID
	Kind AssignmentKind
	// Unit and Attempt name a unit's assignment: the unit (its package's import path) and which
	// attempt of it (B125); empty for a command and a build.
	Unit    string
	Attempt int
	Agent   uuid.UUID
	Session uuid.UUID
	Fence   int64
	State   AssignmentState
	// AssignedAt is when it was written, by the database's clock; EndedAt when it left
	// `assigned`, nil while it holds the slot.
	AssignedAt time.Time
	EndedAt    *time.Time
	// Outcome is its end's: the agent's verdict, or the leader's errored summary.
	Outcome Outcome
	// ImageDigest is the image the agent ran (B91), LogBytes the length of its log (B89).
	ImageDigest string
	LogBytes    *int64
	// Delivered and Reported are when the leader sent it and read its verdict (B99), AgentStages
	// the stages its agent reported.
	Delivered   *time.Time
	Reported    *time.Time
	AgentStages AgentStages
	// Load is the load on its command as its agent reported it (B133), nil while unknown.
	Load *Load
	// SandboxKind is the sandbox the agent ran it in, `ready` or `cold` (its accepted, B91);
	// SandboxID the sandbox's id (its released, B90). Empty while unknown.
	SandboxKind string
	SandboxID   string
	// Payload is what a build's or unit's assign carries beside its run's (B123, B130), as the
	// protocol encodes it; nil for an M3 command.
	Payload json.RawMessage
	// Moved, a command's, is why its run left its first agent; nil for one that did not.
	Moved *Moved
}

// FinishedOn answers the assignment finished as its agent reported it under fence (B83): a report
// of another agent, of another fence, or of an assignment that holds no slot any more, is
// ErrConflict. The digest, the log's length and the stages the leader saw come with it.
func (a Assignment) FinishedOn(verdict AgentVerdict) (Assignment, error) {
	if !a.IsOf(verdict.Agent, verdict.Fence) {
		return Assignment{}, fmt.Errorf("finish assignment %s of fence %d for agent %s: it is %s with fence %d: %w",
			a.ID, verdict.Fence, verdict.Agent, a.State, a.Fence, ErrConflict)
	}
	if err := verdict.Outcome.validate(); err != nil {
		return Assignment{}, err
	}
	if verdict.Digest != "" && !imageDigestPattern.MatchString(verdict.Digest) {
		return Assignment{}, violations{"digest": "an image digest such as sha256:<hex>"}.err()
	}
	ended := a
	ended.State, ended.Outcome, ended.ImageDigest = AssignmentStateFinished, verdict.Outcome, verdict.Digest
	ended.LogBytes = new(verdict.LogBytes)
	ended.Delivered, ended.Reported = verdict.Stages.Delivered, verdict.Stages.Reported
	ended.AgentStages, ended.SandboxKind, ended.Load = verdict.Stages.Agent, verdict.SandboxKind, verdict.Load
	return ended, nil
}

// GiveUp is the leader's end of an agent's assignment without its verdict (B85, B86): the agent and
// fence that hold it, the summary of why, and the stages the leader saw of it (its delivery).
type GiveUp struct {
	Agent   uuid.UUID
	Fence   int64
	Summary string
	Seen    Stages
}

// GivenUpOn answers the assignment given up errored as the leader ends it without its agent's
// verdict (B85, B86): one that is not held by the give-up's agent and fence any more is
// ErrConflict, so the end is never written twice. What the leader saw of it (its delivery) stays.
func (a Assignment) GivenUpOn(end GiveUp) (Assignment, error) {
	if !a.IsOf(end.Agent, end.Fence) {
		return Assignment{}, fmt.Errorf("give up assignment %s of fence %d for agent %s: it is %s with fence %d: %w",
			a.ID, end.Fence, end.Agent, a.State, a.Fence, ErrConflict)
	}
	outcome := Errored(end.Summary)
	if err := outcome.validate(); err != nil {
		return Assignment{}, err
	}
	ended := a
	ended.State, ended.Outcome = AssignmentStateGivenUp, outcome
	ended.Delivered = end.Seen.Delivered
	return ended, nil
}

// TakenAgain answers a unit's given-up assignment held again, by agent on session with payload,
// under the next fence (B143): a run has one assignment per unit attempt. Everything the agent
// before it reported goes; one that was not given up, or no unit's, is ErrConflict.
func (a Assignment) TakenAgain(agent, session uuid.UUID, payload json.RawMessage) (Assignment, error) {
	if a.Kind != AssignmentKindUnit || a.State != AssignmentStateGivenUp {
		return Assignment{}, fmt.Errorf("take assignment %s again: it is a %s, %s: %w", a.ID, a.Kind, a.State, ErrConflict)
	}
	return Assignment{
		ID: a.ID, Run: a.Run, Kind: a.Kind, Unit: a.Unit, Attempt: a.Attempt,
		Agent: agent, Session: session, Fence: a.Fence + 1, State: AssignmentStateAssigned, Payload: payload,
	}, nil
}

// Held says whether the assignment still holds its agent's slot.
func (a Assignment) Held() bool { return a.State == AssignmentStateAssigned }

// IsOf says whether the assignment is held by agent under fence: the guard every frame of an
// agent about it passes (B83).
func (a Assignment) IsOf(agent uuid.UUID, fence int64) bool {
	return a.Held() && a.Agent == agent && a.Fence == fence
}

// UnitSandboxGrace is what a unit's sandbox lives beyond its test binary's timeout: the agent
// ends the sandbox at timeoutSeconds plus it, so the binary's own timeout reports first (B123).
const UnitSandboxGrace = 30 * time.Second

// BuildUploadBound is what a build's agent has after the build to store its test binaries on
// the server (B143, B144).
const BuildUploadBound = 15 * time.Minute

// AssignmentBound is how long an assignment of the run may run on its agent (B85's backstop
// counts it): a command the recipe's timeout, a build that and the upload of its binaries, a unit
// its timeout plus its sandbox's grace.
func (r Run) AssignmentBound(kind AssignmentKind) time.Duration {
	if kind == AssignmentKindUnit && r.Recipe.Units != nil {
		return r.Recipe.Units.WithDefaults(r.Recipe.Timeout).Timeout + UnitSandboxGrace
	}
	if kind == AssignmentKindBuild {
		return r.Recipe.Timeout + BuildUploadBound
	}
	return r.Recipe.Timeout
}
