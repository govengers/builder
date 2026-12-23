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
// run's build carries, which units an agent runs next, and what each build's or unit's end and a
// cancel mean for their runs (B120 to B125, B143).
type UnitsSource interface {
	UnitsCanceller
	// BuildOf answers the payload of the run's build: its plan and the frozen Go environment
	// (B120). ErrRunEnded: the source ended the run itself (its plan is no longer the one checked
	// at the queue), so no build is written and the dispatch takes the next run. Any other error is
	// the infrastructure's: the run stays queued and is tried again.
	BuildOf(ctx context.Context, run model.Run) (protocol.BuildAssignment, error)
	// Waiting answers what each of the projects' running units runs have waiting for a slot.
	Waiting(ctx context.Context, projects []uuid.UUID) ([]model.WaitingUnits, error)
	// Next hands out to agent at most quota's waiting units of each of its projects, of the runs
	// it may take only, in the source's order, each made by create in the source's transaction, which ctx carries
	// (livewire.WithTransaction), together with the unit's own move to assigned. It is called when
	// a slot of the agent frees and after a build's end was decided, before leftover slots go to
	// the queued runs.
	Next(
		ctx context.Context, agent uuid.UUID, runs map[uuid.UUID]bool, quota map[uuid.UUID]int,
		create func(ctx context.Context, next NewAssignment) (model.Assignment, error),
	) error
	// Unserved ends a running run no agent came for "no agent" (B143), its waiting units
	// cancelled; one that has none waiting stays as it is.
	// still answers whether the run is still to end, and with which summary.
	Unserved(ctx context.Context, run uuid.UUID, still func(model.Run) (string, bool)) error
}

// UnitsCanceller is what a units run's cancel asks of the planning, in the cancel's transaction.
type UnitsCanceller interface {
	AssignmentDecider
	// RunQueued checks a units run's plan in its queue's transaction, and may end the run (B120).
	RunQueued(ctx context.Context, run model.Run) error
	// RunCancelled is called after the run's guarded move: its queued units are cancelled with it.
	// Its units on the agent are then given up in the same transaction, each decided as given up.
	RunCancelled(ctx context.Context, run model.Run) error
}

// ErrAgentUnfit is the answer of Next's create for a unit it wrote no assignment for: the agent
// does not have what the run needs (B143).
var ErrAgentUnfit = errors.New("the agent does not have the run's image under its execution policy")

// ErrRunEnded is BuildOf's answer for a run the source ended itself instead of building it.
var ErrRunEnded = errors.New("the run ended instead of being built")

// NewAssignment is a unit's assignment the source hands out (B123): its run, the unit (its
// package's import path) and the attempt, and its payload, whose timeout bounds its backstop.
type NewAssignment struct {
	// Of is the unit's run as the source read it, by which the agent is judged to take the unit.
	Of model.Run
	// Retake is the given-up assignment a unit waiting again keeps (B143), uuid.Nil for a unit
	// that has none yet.
	Retake  uuid.UUID
	Run     uuid.UUID
	Unit    string
	Attempt int
	Payload protocol.UnitAssignment
}

// payloadOf encodes an assignment's payload as its row keeps it.
func payloadOf(payload any) (json.RawMessage, error) {
	return json.Marshal(payload)
}
