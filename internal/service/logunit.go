package service

import (
	"context"
	"fmt"
	"path"
	"strings"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/model"
)

// FollowUnit starts reading the log of one attempt of a unit of run (B128), named by import path
// or directory, the newest attempt for 0. An attempt an agent holds or held has that
// assignment's log at its fence; one decided without an agent answers its compiler output, or one
// line that says how it ended. model.ErrNotFound for an unknown unit and ErrUnitWaits for one
// that waits for an agent, taken back ones too; model.ErrFilesPruned and ErrFilesPruning as for
// the run's log.
func (s *LogService) FollowUnit(ctx context.Context, run uuid.UUID, name string, attempt int) (*LogReader, error) {
	wideevent.FromContext(ctx).UUID("run.id", run).String("log.unit", name)
	if s.units == nil {
		return nil, fmt.Errorf("the units of run %s: %w", run, model.ErrNotFound)
	}
	// a directory is named as a shell names it too (`./b`, `b/`); an import path is clean as it is
	found, err := s.units.Find(ctx, run, path.Clean(name), attempt)
	if err != nil {
		return nil, err
	}
	if s.found != nil {
		s.found()
	}
	unit := found.RunUnit
	switch {
	case unit.State == model.UnitQueued && !found.RunState.Ended():
		return nil, fmt.Errorf("unit %s of run %s: %w", unit.Unit, run, ErrUnitWaits)
	case unit.Assignment == nil || unit.State == model.UnitQueued ||
		unit.State == model.UnitDecided && unit.Decision.Source != model.UnitExecuted:
		return s.answerUnit(ctx, run, unit)
	}
	return s.followAttempt(ctx, run, attemptOf{assignment: *unit.Assignment, fence: found.Fence, kind: "unit", number: unit.Attempt})
}

// attemptOf names the log of one execution of a build or of a unit's attempt: the fence of its
// assignment, and what its reader says it is.
type attemptOf struct {
	assignment uuid.UUID
	fence      int64
	kind       string
	number     int
}

// followAttempt starts reading the log of one execution.
func (s *LogService) followAttempt(ctx context.Context, run uuid.UUID, attempt attemptOf) (*LogReader, error) {
	reader, _, err := s.follow(ctx, run, attempt.assignment, attempt.fence)
	if err != nil {
		return nil, err
	}
	reader.Kind, reader.Attempt, reader.generation = attempt.kind, attempt.number, attempt.fence
	reader.wait = func(ctx context.Context, offset int64) (int64, bool, error) {
		return reader.waitAttempt(ctx, attempt.assignment, offset)
	}
	return reader, nil
}

// answerUnit is the reader of an attempt whose log is made from the record.
func (s *LogService) answerUnit(ctx context.Context, run uuid.UUID, unit model.RunUnit) (*LogReader, error) {
	reader, _, err := s.follow(ctx, run, run, 1)
	if err != nil {
		return nil, err
	}
	reader.Kind, reader.Attempt, reader.answer = "unit", unit.Attempt, []byte(unitAnswer(unit))
	ending := LogEnding{State: unitRunState(unit.State)}
	if unit.State == model.UnitQueued { // its run ended over it
		ending.State = model.RunStateCancelled
	}
	if unit.Decision != nil {
		ending.Verdict = unit.Decision.Outcome
	}
	reader.ending = func(ctx context.Context) (LogEnding, error) {
		current, err := s.read(ctx, run)
		if err != nil {
			return LogEnding{}, err
		}
		ending.Pruned = current.FilesPrunedAt != nil
		return ending, nil
	}
	return reader, nil
}

// FollowBuild starts reading the whole log of a units run's build (B128), which the run's own log
// holds a bounded share of. model.ErrNotFound for a run without a build.
func (s *LogService) FollowBuild(ctx context.Context, run uuid.UUID) (*LogReader, error) {
	wideevent.FromContext(ctx).UUID("run.id", run)
	build, err := s.runs.BuildAssignment(ctx, run)
	if err != nil {
		return nil, err
	}
	return s.followAttempt(ctx, run, attemptOf{assignment: build.ID, fence: build.Fence, kind: "build"})
}

// unitAnswer is the log of an attempt no agent ran: the compiler output of a compile red, else
// how it ended.
func unitAnswer(unit model.RunUnit) string {
	if unit.Decision == nil {
		return "unit " + unit.Unit + " was cancelled before an agent ran it\n"
	}
	if source := unit.Decision.Replayed; source != nil {
		return fmt.Sprintf("unit %s passed in run %s and was not run again (its inputs are the same); that run's log: builder log %s --unit %s\n",
			unit.Unit, source.Run, source.Run, source.Unit)
	}
	if unit.Decision.Log != "" {
		return strings.TrimSuffix(unit.Decision.Log, "\n") + "\n"
	}
	return fmt.Sprintf("unit %s ended %s (%s) without a log of its own\n", unit.Unit, unit.Decision.Outcome, unit.Decision.Source)
}

func unitRunState(state model.RunUnitState) model.RunState {
	switch state {
	case model.UnitDecided:
		return model.RunStateFinished
	case model.UnitCancelled:
		return model.RunStateCancelled
	case model.UnitAssigned:
		return model.RunStateRunning
	default:
		return model.RunStateQueued
	}
}
