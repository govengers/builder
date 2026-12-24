package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository/internal/sqlc"
)

// writeAssignment writes the assignment a run's move decided (B83, B123), in the move's
// transaction: a new one, a new fence of the same id, or its end. It takes the run's row lock
// first (the lock order at MoveAssignment). It answers false when the assignment is no longer the
// one the move saw (another move of it won), so the caller decides again; nothing when the move
// left it as it was.
func writeAssignment(ctx context.Context, queries *sqlc.Queries, next, current *model.Assignment) (bool, error) {
	if next == nil || (current != nil && sameAssignment(*next, *current)) {
		return true, nil
	}
	if _, err := queries.LockRun(ctx, next.Run); err != nil {
		return false, err
	}
	if next.Held() && (current == nil || next.Fence != current.Fence) {
		if err := holdAgent(ctx, queries, next.Agent); err != nil {
			return false, err
		}
	}
	var expectedFence int64
	expectedState := ""
	if current != nil {
		expectedFence, expectedState = current.Fence, string(current.State)
	}
	parameters := sqlc.WriteAssignmentParams{
		ID: next.ID, RunID: next.Run, Kind: string(next.Kind), Unit: optionalText(next.Unit), AgentID: next.Agent, AgentSession: next.Session, Fence: next.Fence,
		State: string(next.State), Verdict: optionalText(string(next.Outcome.Verdict)), Summary: next.Outcome.Summary, TimedOut: next.Outcome.TimedOut,
		ImageDigest: optionalText(next.ImageDigest), LogBytes: next.LogBytes, DeliveredAt: next.Delivered, ReportedAt: next.Reported,
		AgentStages: agentStagesOf(next.AgentStages), Load: loadColumnOf(next.Load), SandboxKind: optionalText(next.SandboxKind), Payload: payloadOf(*next),
		ExpectedFence: expectedFence, ExpectedState: expectedState,
	}
	if next.Attempt > 0 {
		parameters.Attempt = new(int64(next.Attempt))
	}
	if next.Outcome.ExitCode != nil {
		parameters.ExitCode = new(int32(*next.Outcome.ExitCode)) //nolint:gosec // G115: an exit code fits 32 bits
	}
	written, err := queries.WriteAssignment(ctx, parameters)
	// a units run's log is owed from its build on, before the build may end (B128)
	if err == nil && written > 0 && current == nil && next.Kind == model.AssignmentKindBuild {
		err = queries.OweRunUnitLog(ctx, next.Run)
	}
	return written > 0, err
}

// holdAgent holds the key of the agent a new fence goes to (FOR SHARE) until the transaction
// ends, so its revocation either precedes the take, which then fails with model.ErrKeyRevoked and
// leaves the run as it was, or waits for the take's commit and finds the assignment (B82).
func holdAgent(ctx context.Context, queries *sqlc.Queries, agent uuid.UUID) error {
	_, err := queries.ShareActiveAPIKey(ctx, agent)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("agent %s: %w", agent, model.ErrKeyRevoked)
	}
	return err
}

// holdBinding holds the key of the agent whose frame is written (FOR SHARE) while it is active and
// allows the run's project, or fails with model.ErrKeyExcludes (B82, B175).
func holdBinding(ctx context.Context, queries *sqlc.Queries, agent, run uuid.UUID) error {
	_, err := queries.ShareKeyAllowingRun(ctx, sqlc.ShareKeyAllowingRunParams{ID: agent, RunID: run})
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("agent %s, run %s: %w", agent, run, model.ErrKeyExcludes)
	}
	return err
}

// sameAssignment says whether a move left the assignment as it was: same fence and state.
func sameAssignment(next, current model.Assignment) bool {
	return next.ID == current.ID && next.Fence == current.Fence && next.State == current.State
}

// withAssignments sets each agent run's first assignment: an M3 run's command, whose id is the
// run's (B130), or a units run's build (B120); runs no agent took have none.
func withAssignments(ctx context.Context, queries *sqlc.Queries, runs []*model.Run) error {
	ids := make([]uuid.UUID, 0, len(runs))
	for _, run := range runs {
		if run.AgentID != nil {
			ids = append(ids, run.ID)
		}
	}
	if len(ids) == 0 {
		return nil
	}
	rows, err := queries.ListHeadAssignmentsOfRuns(ctx, ids)
	if err != nil {
		return fmt.Errorf("read the runs' assignments: %w", err)
	}
	assignments := make(map[uuid.UUID]*model.Assignment, len(rows))
	for _, row := range rows {
		assignments[row.RunID] = toAssignment(row)
	}
	for _, run := range runs {
		run.Assignment = assignments[run.ID]
	}
	return nil
}

func toAssignment(row sqlc.Assignment) *model.Assignment {
	assignment := &model.Assignment{
		ID: row.ID, Run: row.RunID, Kind: model.AssignmentKind(row.Kind), Agent: row.AgentID, Session: row.AgentSession, Fence: row.Fence,
		State: model.AssignmentState(row.State), AssignedAt: row.AssignedAt, EndedAt: row.EndedAt,
		Outcome: model.Outcome{Summary: row.Summary, TimedOut: row.TimedOut}, LogBytes: row.LogBytes, Delivered: row.DeliveredAt, Reported: row.ReportedAt,
		AgentStages: agentStagesFrom(row.AgentStages), Load: loadFrom(row.Load),
	}
	if row.Verdict != nil {
		assignment.Outcome.Verdict = model.Verdict(*row.Verdict)
	}
	if row.ExitCode != nil {
		assignment.Outcome.ExitCode = new(int(*row.ExitCode))
	}
	if row.ImageDigest != nil {
		assignment.ImageDigest = *row.ImageDigest
	}
	if row.Unit != nil && row.Attempt != nil {
		assignment.Unit, assignment.Attempt = *row.Unit, int(*row.Attempt)
	}
	if row.SandboxKind != nil {
		assignment.SandboxKind = *row.SandboxKind
	}
	if row.SandboxID != nil {
		assignment.SandboxID = *row.SandboxID
	}
	setPayload(assignment, row.Payload)
	return assignment
}

// commandPayload is what a command's assignment keeps in its payload column; a build's and unit's
// column holds what their assign carries.
type commandPayload struct {
	Moved *model.Moved `json:"moved,omitempty"`
}

func payloadOf(assignment model.Assignment) json.RawMessage {
	if assignment.Kind != model.AssignmentKindCommand || assignment.Moved == nil {
		return assignment.Payload
	}
	payload, _ := json.Marshal(commandPayload{Moved: assignment.Moved}) //nolint:errchkjson // strings and an id always encode
	return payload
}

func setPayload(assignment *model.Assignment, payload json.RawMessage) {
	if assignment.Kind != model.AssignmentKindCommand {
		assignment.Payload = payload
		return
	}
	var kept commandPayload
	if json.Unmarshal(payload, &kept) == nil {
		assignment.Moved = kept.Moved
	}
}

// MoveAssignment reads an assignment, asks move for its next state and writes it guarded by the
// fence and state move saw (B83), in a transaction of its own unless ctx carries the engine's; then
// decided, when set, runs in the same transaction with the written assignment, and its error rolls
// the move back as a *model.DecisionError, which matches no condition of the model whatever its
// cause. A move that lost its guard is model.ErrConflict and writes nothing. The run of a
// build or unit assignment does not move: its verdict is its planning's (W11).
//
// The one lock order (B143): the planning's handing mutex, then the run's row (several in the order
// of their ids), then the rows of its assignments and units. It holds for every transaction: one
// that locks or writes an assignment or a unit takes the run's row first, also when the run itself
// is written last or not at all (writeAssignment does it for every write of an assignment, an
// upload before it shares the assignment's row). A statement of its own that locks one row and
// nothing else (the record of a sandbox) needs no run lock. Inside that, the dispatch's mutex is
// taken only briefly, to fit a unit to its agent.
func (r *RunRepository) MoveAssignment(ctx context.Context, id uuid.UUID, operation string, move func(current model.Assignment) (model.Assignment, error),
	decided func(ctx context.Context, ended model.Assignment) error,
) (*model.Assignment, error) {
	return r.moveAssignment(ctx, id, assignmentMove{operation: operation, move: move, decided: decided})
}

// FinishAssignment is MoveAssignment to the end agent reported: none where its key does not allow
// the run's project (model.ErrKeyExcludes, B175).
func (r *RunRepository) FinishAssignment(ctx context.Context, id, agent uuid.UUID, move func(current model.Assignment) (model.Assignment, error),
	decided func(ctx context.Context, ended model.Assignment) error,
) (*model.Assignment, error) {
	return r.moveAssignment(ctx, id, assignmentMove{operation: "finishAssignment", judge: &agent, move: move, decided: decided})
}

// assignmentMove is what moveAssignment does: MoveAssignment's operation, move and decided, and
// judge, the agent whose verdict it writes (nil: no agent's).
type assignmentMove struct {
	operation string
	judge     *uuid.UUID
	move      func(current model.Assignment) (model.Assignment, error)
	decided   func(ctx context.Context, ended model.Assignment) error
}

func (r *RunRepository) moveAssignment(ctx context.Context, id uuid.UUID, how assignmentMove) (*model.Assignment, error) {
	var moved *model.Assignment
	change := Change{Operation: how.operation, Parameters: map[string]string{"id": id.String()}}
	err := r.transactions.write(ctx, change, func(ctx context.Context, queries *sqlc.Queries) error {
		row, err := assignmentUnderItsRun(ctx, queries, id)
		if err != nil {
			return err
		}
		current := toAssignment(row)
		next, err := how.move(*current)
		if err != nil {
			return err
		}
		if how.judge != nil { // after move: one that is not the agent's is model.ErrConflict, not this
			if err := holdBinding(ctx, queries, *how.judge, current.Run); err != nil {
				return err
			}
		}
		if moved, err = writeMovedAssignment(ctx, queries, next, current); err != nil {
			return err
		}
		if how.decided == nil {
			return nil
		}
		if err := how.decided(ctx, *moved); err != nil {
			return &model.DecisionError{Cause: err}
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("move assignment %s: %w", id, mapError(err))
	}
	return moved, nil
}

// writeMovedAssignment writes next guarded by what move saw of current, and answers the row
// written; a build's image goes to its run with it.
func writeMovedAssignment(ctx context.Context, queries *sqlc.Queries, next model.Assignment, current *model.Assignment) (*model.Assignment, error) {
	kept, err := writeAssignment(ctx, queries, &next, current)
	if err != nil {
		return nil, err
	}
	if !kept {
		return nil, fmt.Errorf("assignment %s moved meanwhile: %w", current.ID, model.ErrConflict)
	}
	row, err := queries.GetAssignment(ctx, current.ID)
	if err != nil {
		return nil, err
	}
	written := toAssignment(row)
	return written, writeBuildImage(ctx, queries, *written)
}

// assignmentUnderItsRun reads an assignment with its run's row locked first (B143): read before
// the lock only to learn the run.
func assignmentUnderItsRun(ctx context.Context, queries *sqlc.Queries, id uuid.UUID) (sqlc.Assignment, error) {
	row, err := queries.GetAssignment(ctx, id)
	if err != nil {
		return row, err
	}
	if _, err := queries.LockRun(ctx, row.RunID); err != nil {
		return row, err
	}
	return queries.GetAssignment(ctx, id)
}

// writeBuildImage writes the image a build ran in to its run (B91): the run's units go out with
// it. Nothing for any other assignment, or a build that named none.
func writeBuildImage(ctx context.Context, queries *sqlc.Queries, ended model.Assignment) error {
	if ended.Kind != model.AssignmentKindBuild || ended.ImageDigest == "" {
		return nil
	}
	return queries.SetRunImageDigest(ctx, sqlc.SetRunImageDigestParams{ID: ended.Run, ImageDigest: optionalText(ended.ImageDigest)})
}

// GiveUpUnits gives up, with summary, every unit assignment of the run an agent holds, each decided
// as MoveAssignment's is, in the transaction ctx carries (B123: a cancel's). One that ended
// meanwhile stays as it ended.
func (r *RunRepository) GiveUpUnits(ctx context.Context, run uuid.UUID, summary string, decided func(ctx context.Context, ended model.Assignment) error) error {
	held, err := sqlc.New(r.transactions.database(ctx)).LockHeldAssignmentsOfRun(ctx, run)
	if err != nil {
		return fmt.Errorf("list the held units of run %s: %w", run, mapError(err))
	}
	if len(held) > heldUnitAssignmentsOfRunBound {
		return fmt.Errorf("list the held units of run %s: more than %d", run, heldUnitAssignmentsOfRunBound)
	}
	for _, id := range held {
		_, err := r.MoveAssignment(ctx, id, "giveUpAssignment", func(current model.Assignment) (model.Assignment, error) {
			return current.GivenUpOn(model.GiveUp{Agent: current.Agent, Fence: current.Fence, Summary: summary})
		}, decided)
		if err != nil && !errors.Is(err, model.ErrConflict) {
			return err
		}
	}
	return nil
}

// AssignmentByID reads an assignment, or model.ErrNotFound.
func (r *RunRepository) AssignmentByID(ctx context.Context, id uuid.UUID) (*model.Assignment, error) {
	row, err := sqlc.New(r.transactions.database(ctx)).GetAssignment(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("assignment %s: %w", id, mapError(err))
	}
	return toAssignment(row), nil
}

// BuildAssignment reads a units run's build, model.ErrNotFound while it has none.
func (r *RunRepository) BuildAssignment(ctx context.Context, run uuid.UUID) (*model.Assignment, error) {
	row, err := sqlc.New(r.transactions.database(ctx)).GetBuildAssignment(ctx, run)
	if err != nil {
		return nil, fmt.Errorf("the build of run %s: %w", run, mapError(err))
	}
	return toAssignment(row), nil
}

// UnitAssignmentsEndedSince answers every build's and unit's assignment that ended since a time
// (B89), in pages.
func (r *RunRepository) UnitAssignmentsEndedSince(ctx context.Context, since time.Time, page int) ([]model.Assignment, error) {
	var ended []model.Assignment
	after, afterID := since, uuid.Nil
	for {
		rows, err := sqlc.New(r.transactions.database(ctx)).ListUnitAssignmentsEndedSince(ctx, sqlc.ListUnitAssignmentsEndedSinceParams{
			Since: since, AfterEndedAt: after, AfterID: afterID, Maximum: int32(page), //nolint:gosec // G115: a page's bound
		})
		if err != nil {
			return nil, fmt.Errorf("list the unit assignments ended since %s: %w", since, mapError(err))
		}
		ended = append(ended, toAssignments(rows)...)
		if len(rows) < page {
			return ended, nil
		}
		last := rows[len(rows)-1]
		after, afterID = *last.EndedAt, last.ID
	}
}

// The bounds of the held builds' and units' assignments read at once: all agents' and one agent's,
// far beyond their slots. A read beyond one fails rather than leave an assignment unknown.
const (
	heldUnitAssignmentsBound        = 10000
	heldUnitAssignmentsOfAgentBound = 1000
	// a run's: every unit of it (B120) and its build, spread over the agents
	heldUnitAssignmentsOfRunBound = 2501
)

// HeldUnitAssignments answers the builds' and units' assignments agents hold, oldest first (B83,
// B85); an M3 run's one is its run's (Run.Assignment).
func (r *RunRepository) HeldUnitAssignments(ctx context.Context) ([]model.Assignment, error) {
	rows, err := sqlc.New(r.transactions.database(ctx)).ListHeldUnitAssignments(ctx)
	if err != nil {
		return nil, fmt.Errorf("list the held unit assignments: %w", mapError(err))
	}
	if len(rows) > heldUnitAssignmentsBound {
		return nil, fmt.Errorf("list the held unit assignments: more than %d", heldUnitAssignmentsBound)
	}
	return toAssignments(rows), nil
}

// HeldUnitAssignmentsOfAgent answers the builds' and units' assignments an agent holds (B83, B86).
func (r *RunRepository) HeldUnitAssignmentsOfAgent(ctx context.Context, agent uuid.UUID) ([]model.Assignment, error) {
	rows, err := sqlc.New(r.transactions.database(ctx)).ListHeldUnitAssignmentsOfAgent(ctx, agent)
	if err != nil {
		return nil, fmt.Errorf("list the held unit assignments of agent %s: %w", agent, mapError(err))
	}
	if len(rows) > heldUnitAssignmentsOfAgentBound {
		return nil, fmt.Errorf("list the held unit assignments of agent %s: more than %d", agent, heldUnitAssignmentsOfAgentBound)
	}
	return toAssignments(rows), nil
}

func toAssignments(rows []sqlc.Assignment) []model.Assignment {
	held := make([]model.Assignment, 0, len(rows))
	for _, row := range rows {
		held = append(held, *toAssignment(row))
	}
	return held
}

// CreateAssignment writes a new assignment, a unit's the planning hands out (B123), in the
// transaction ctx carries; model.ErrConflict when its run is not running, or when its id, or its
// run's kind, unit and attempt, exist already (00045).
func (r *RunRepository) CreateAssignment(ctx context.Context, assignment model.Assignment) (*model.Assignment, error) {
	queries := sqlc.New(r.transactions.database(ctx))
	if _, err := queries.LockRunForBlobs(ctx, assignment.Run); err != nil { // running, and locked (B143)
		if errors.Is(err, pgx.ErrNoRows) {
			err = model.ErrConflict
		}
		return nil, fmt.Errorf("create assignment %s of run %s: %w", assignment.ID, assignment.Run, mapError(err))
	}
	kept, err := writeAssignment(ctx, queries, &assignment, nil)
	switch {
	case err != nil:
		return nil, fmt.Errorf("create assignment %s: %w", assignment.ID, mapError(err))
	case !kept:
		return nil, fmt.Errorf("create assignment %s: %w", assignment.ID, model.ErrConflict)
	}
	row, err := queries.GetAssignment(ctx, assignment.ID)
	if err != nil {
		return nil, fmt.Errorf("read assignment %s: %w", assignment.ID, mapError(err))
	}
	return toAssignment(row), nil
}
