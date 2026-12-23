package service

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

// UnitsSource is the planning of units runs (W11, PR 4) as the agents' dispatch uses it: what a
// run's build carries, which units an agent runs next, and what each build's or unit's end, a
// cancel and a lost agent mean for their runs (B120 to B125). Every assignment of a units run goes
// to the run's one agent, its build's (the lead's ruling 2).
type UnitsSource interface {
	UnitsCanceller
	// BuildOf answers the payload of the run's build: its plan and the frozen Go environment
	// (B120). ErrRunEnded: the source ended the run itself (its plan is no longer the one checked
	// at the queue), so no build is written and the dispatch takes the next run. Any other error is
	// the infrastructure's: the run stays queued and is tried again.
	BuildOf(ctx context.Context, run model.Run) (protocol.BuildAssignment, error)
	// Next hands out up to free units of the units runs pinned to agent, in B123's order (the
	// source's), each made by create in the source's transaction, which ctx carries
	// (livewire.WithTransaction), together with the unit's own move to assigned. It is called when
	// a slot of the agent frees and after a build's end was decided, before leftover slots go to
	// the queued runs.
	Next(ctx context.Context, agent uuid.UUID, free int, create func(ctx context.Context, next NewAssignment) (model.Assignment, error)) error
	// AgentLost is called once every assignment of a lost agent (revoked, or past its grace) was
	// given up, in a transaction of its own, and again from the reconciliation of a start or a
	// resume; it is idempotent: the agent's runs that still have queued units end errored "lost the
	// agent".
	AgentLost(ctx context.Context, agent uuid.UUID) error
	// PinnedAgents answers the agents of running units runs that still have queued units: a start
	// or a resume arms their grace, so a lost one gets AgentLost although it holds nothing.
	PinnedAgents(ctx context.Context) ([]uuid.UUID, error)
}

// UnitsCanceller is what a units run's cancel asks of the planning, in the cancel's transaction.
type UnitsCanceller interface {
	AssignmentDecider
	// RunCancelled is called after the run's guarded move: its queued units are cancelled with it.
	// Its units on the agent are then given up in the same transaction, each decided as given up.
	RunCancelled(ctx context.Context, run model.Run) error
}

// ErrRunEnded is BuildOf's answer for a run the source ended itself instead of building it.
var ErrRunEnded = errors.New("the run ended instead of being built")

// NewAssignment is a unit's assignment the source hands out (B123): its run, the unit (its
// package's import path) and the attempt, and its payload, whose timeout bounds its backstop.
type NewAssignment struct {
	Run     uuid.UUID
	Unit    string
	Attempt int
	Payload protocol.UnitAssignment
}

// payloadOf encodes an assignment's payload as its row keeps it.
func payloadOf(payload any) (json.RawMessage, error) {
	return json.Marshal(payload)
}
