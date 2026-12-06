package repository

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository/internal/sqlc"
)

// writeAssignment writes the assignment a run's move decided (B83, B123), in the move's
// transaction: a new one, a new fence of the same id, or its end. It answers false when the
// assignment is no longer the one the move saw (another move of it won), so the caller decides
// again; nothing when the move left it as it was.
func writeAssignment(ctx context.Context, queries *sqlc.Queries, next, current *model.Assignment) (bool, error) {
	if next == nil || (current != nil && sameAssignment(*next, *current)) {
		return true, nil
	}
	var expectedFence int64
	expectedState := ""
	if current != nil {
		expectedFence, expectedState = current.Fence, string(current.State)
	}
	parameters := sqlc.WriteAssignmentParams{
		ID: next.ID, RunID: next.Run, Kind: string(next.Kind), AgentID: next.Agent, AgentSession: next.Session, Fence: next.Fence,
		State: string(next.State), Verdict: optionalText(string(next.Outcome.Verdict)), Summary: next.Outcome.Summary,
		ImageDigest: optionalText(next.ImageDigest), LogBytes: next.LogBytes, DeliveredAt: next.Delivered, ReportedAt: next.Reported,
		AgentStages: agentStagesOf(next.AgentStages), SandboxKind: optionalText(next.SandboxKind),
		ExpectedFence: expectedFence, ExpectedState: expectedState,
	}
	if next.Outcome.ExitCode != nil {
		parameters.ExitCode = new(int32(*next.Outcome.ExitCode)) //nolint:gosec // G115: an exit code fits 32 bits
	}
	written, err := queries.WriteAssignment(ctx, parameters)
	return written > 0, err
}

// sameAssignment says whether a move left the assignment as it was: same fence and state.
func sameAssignment(next, current model.Assignment) bool {
	return next.ID == current.ID && next.Fence == current.Fence && next.State == current.State
}

// withAssignments sets each agent run's one assignment, an M3 run's whose id is the run's (B130);
// runs no agent took have none.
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
	rows, err := queries.ListAssignmentsByIDs(ctx, ids)
	if err != nil {
		return fmt.Errorf("read the runs' assignments: %w", err)
	}
	assignments := make(map[uuid.UUID]*model.Assignment, len(rows))
	for _, row := range rows {
		assignments[row.ID] = toAssignment(row)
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
		Outcome: model.Outcome{Summary: row.Summary}, LogBytes: row.LogBytes, Delivered: row.DeliveredAt, Reported: row.ReportedAt,
		AgentStages: agentStagesFrom(row.AgentStages),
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
	if row.SandboxKind != nil {
		assignment.SandboxKind = *row.SandboxKind
	}
	if row.SandboxID != nil {
		assignment.SandboxID = *row.SandboxID
	}
	return assignment
}
