package model

import (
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
	ID      uuid.UUID
	Run     uuid.UUID
	Kind    AssignmentKind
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
}

// Held says whether the assignment still holds its agent's slot.
func (a Assignment) Held() bool { return a.State == AssignmentStateAssigned }

// IsOf says whether the assignment is held by agent under fence: the guard every frame of an
// agent about it passes (B83).
func (a Assignment) IsOf(agent uuid.UUID, fence int64) bool {
	return a.Held() && a.Agent == agent && a.Fence == fence
}
