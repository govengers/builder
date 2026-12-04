package service

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/model"
)

// cancelledStagesBudget bounds the attempts of one execution to write a cancelled run's stages;
// what is still refused then waits in the run's outcome file.
const cancelledStagesBudget = time.Minute

// recordCancelledStages writes the stages a cancelled run passed beside the cancel (B8, B62). They
// go into the run's outcome file first (synced once the record refused a write, keepOutcome) and
// stay there until the guarded write succeeded: each attempt is bounded and retried with backoff
// within cancelledStagesBudget while the server lives; a write that ran out of it leaves the file, which the next start (Dispatcher.reconcile) and the
// next contact with the record (settleCancelled) write through the same guarded update.
func (s *ExecutionService) recordCancelledStages(server context.Context, run uuid.UUID, stages model.Stages) {
	we := wideevent.FromContext(server)
	directory := s.logs.Directory(run)
	if err := saveOutcome(directory, keptOutcome{Stages: &stages, Cancelled: true}); err != nil {
		we.Err("run.outcome_error", err).Bool("degraded", true)
	}
	budget, cancel := context.WithTimeout(server, cancelledStagesBudget)
	defer cancel()
	synced := false
	attempts, err := retry(budget, func() error {
		// A paused server writes nothing (B81): the attempt waits for the leader within the
		// budget; past it the file keeps the stages for the next contact with the record.
		if err := awaitLeader(budget, s.leader); err != nil {
			return err
		}
		err := s.writeCancelledStages(budget, run, stages)
		if !synced && s.keepOutcome(budget, directory, err) {
			synced = true
		}
		return err
	}, finalError)
	if attempts > 1 {
		we.Int("run.stages_attempts", attempts)
	}
	if err != nil {
		we.Err("run.stages_error", err).Bool("degraded", true).Bool("run.stages_kept", true)
		s.mutex.Lock()
		s.pendingStages[run] = struct{}{}
		s.mutex.Unlock()
		return
	}
	removeOutcome(directory)
}

// writeCancelledStages is one bounded attempt of the guarded write, fenced by the leadership (a
// pause ends it, B81): only while the run is cancelled, only columns still empty
// (RunService.RecordCancelledStages).
func (s *ExecutionService) writeCancelledStages(ctx context.Context, run uuid.UUID, stages model.Stages) error {
	fenced, release := fence(ctx, s.leader)
	defer release()
	attempt, cancel := context.WithTimeout(fenced, recordAttemptTimeout)
	defer cancel()
	return s.runs.RecordCancelledStages(attempt, run, stages)
}

// settleCancelled writes the stages that wait in outcome files for the record, one bounded attempt
// each, and removes each file the record took; the others stay pending. Cheap without any.
func (s *ExecutionService) settleCancelled(ctx context.Context) {
	s.mutex.Lock()
	pending := make([]uuid.UUID, 0, len(s.pendingStages))
	for run := range s.pendingStages {
		pending = append(pending, run)
	}
	s.mutex.Unlock()
	if len(pending) == 0 {
		return
	}
	we := wideevent.Begin(s.emitter, "run.settle_stages")
	defer we.Emit()
	ctx = wideevent.NewContext(ctx, we) // a failed sync of a kept file lands on this settling
	var failures []error
	for _, run := range pending {
		// Either form is a source of stages: a verdict file whose run was cancelled before the
		// execution replaced it with the stages-only form (a crash between) is pending too.
		kept, found := loadOutcome(s.logs.Directory(run))
		if !found {
			s.forgetPending(run)
			continue
		}
		if err := s.settleKeptStages(ctx, run, kept); err != nil {
			failures = append(failures, err)
		}
	}
	we.Int("runs.pending", len(pending)).Int("runs.still_pending", len(failures))
	if err := errors.Join(failures...); err != nil {
		we.Failure(err)
		return
	}
	we.Success()
}

// settleKeptStages writes the stages an outcome file kept for a cancelled run in one bounded
// attempt and removes the file once the record has them (a run that is not cancelled takes
// none: the guarded update changes nothing). A refused write stays pending for settleCancelled,
// its file synced: a stopped server may have left it unsynced, and from now on it carries the
// stages over a crash of the machine (B66, at startup as during the execution).
func (s *ExecutionService) settleKeptStages(ctx context.Context, run uuid.UUID, kept keptOutcome) error {
	if err := s.writeCancelledStages(ctx, run, kept.stages()); err != nil && !finalError(err) {
		s.keepOutcome(ctx, s.logs.Directory(run), err)
		s.mutex.Lock()
		s.pendingStages[run] = struct{}{}
		s.mutex.Unlock()
		return err
	}
	removeOutcome(s.logs.Directory(run))
	s.forgetPending(run)
	return nil
}

// stagesPending says whether stages of a cancelled run wait for the record (settleCancelled).
func (s *ExecutionService) stagesPending() bool {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return len(s.pendingStages) > 0
}

func (s *ExecutionService) forgetPending(run uuid.UUID) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	delete(s.pendingStages, run)
}
