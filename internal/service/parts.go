package service

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/runlog"
)

// PartsService merges the parts of split runs into their parents (design B138): each ended
// part's line, and a failed one's log, go into the split run's log, and when every part is in it
// the split run finishes with their one verdict. It cancels the open parts of a split run that
// ended without them. Everything it does is decided from the record, so it may be asked any number
// of times, after a restart or a pause too; a crash between a part's block and its mark writes
// that block twice and changes nothing else.
type PartsService struct {
	runs        *RunService
	logs        *runlog.Logs
	emitter     wideevent.Emitter
	leader      Leadership
	partLogWait time.Duration
	mutex       sync.Mutex
	// working are the split runs a worker settles now; true: it was asked again meanwhile.
	working map[uuid.UUID]bool
	// written are the parts whose block is in the log and whose mark is not in the record yet: a
	// mark that fails is tried again without writing the block again.
	written map[uuid.UUID]bool
}

// PartsServiceOptions are the dependencies of a PartsService; all are required but Leadership, nil
// for a server that always leads.
type PartsServiceOptions struct {
	RunService *RunService
	Logs       *runlog.Logs
	Emitter    wideevent.Emitter
	Leadership Leadership
}

// defaultPartLogWait bounds the wait for an ended part's whole log: an agent's copy closes within
// logCompletion of the run's end.
const defaultPartLogWait = logCompletion + 30*time.Second

// NewPartsService fails without a dependency.
func NewPartsService(options *PartsServiceOptions) (*PartsService, error) {
	if options == nil || options.RunService == nil || options.Logs == nil || options.Emitter == nil {
		return nil, errors.New("parts service: RunService, Logs and Emitter are required")
	}
	return &PartsService{
		runs: options.RunService, logs: options.Logs, emitter: options.Emitter, leader: options.Leadership,
		partLogWait: defaultPartLogWait, working: map[uuid.UUID]bool{}, written: map[uuid.UUID]bool{},
	}, nil
}

// Submit asks for the split run to be settled, on a goroutine spawn starts: one worker per split
// run, and a request while it works makes it look once more. ctx is the server's.
func (s *PartsService) Submit(ctx context.Context, parent uuid.UUID, spawn func(work func())) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if _, working := s.working[parent]; working {
		s.working[parent] = true
		return
	}
	s.working[parent] = false
	// spawn does not call back into the service, so it may run under the lock
	spawn(func() { s.work(ctx, parent) })
}

// Due answers the split runs a start or a resynchronisation submits again.
func (s *PartsService) Due(ctx context.Context) ([]uuid.UUID, error) {
	return s.runs.SplitRunsDue(ctx)
}

func (s *PartsService) work(ctx context.Context, parent uuid.UUID) {
	idle := false
	defer func() {
		if !idle { // a panic: the next Submit starts another worker
			s.mutex.Lock()
			delete(s.working, parent)
			s.mutex.Unlock()
		}
	}()
	for !idle {
		s.settleWithRetry(ctx, parent)
		s.mutex.Lock()
		if s.working[parent] && ctx.Err() == nil {
			s.working[parent] = false
		} else {
			delete(s.working, parent)
			idle = true
		}
		s.mutex.Unlock()
	}
}

// settleWithRetry settles the split run, a unit of work of its own, again with backoff while the
// server lives; a paused server waits for its lead (B81).
func (s *PartsService) settleWithRetry(ctx context.Context, parent uuid.UUID) {
	we := wideevent.Begin(s.emitter, "run.merge_parts")
	defer we.Emit()
	we.UUID("run.id", parent)
	attempts, err := retry(ctx, func() error {
		if err := awaitLeader(ctx, s.leader); err != nil {
			return err
		}
		fenced, release := fence(wideevent.NewContext(ctx, we), s.leader)
		defer release()
		return s.Settle(fenced, parent)
	}, finalError)
	we.Int("run.merge_attempts", attempts)
	if err != nil {
		we.Failure(err)
		return
	}
	we.Success()
}

// Settle does what the record says is left to do for the split run: a running one takes its ended
// parts, and finishes once it has all of them; an ended one's open parts are cancelled.
func (s *PartsService) Settle(ctx context.Context, id uuid.UUID) error {
	parent, err := s.runs.ByID(ctx, id)
	if err != nil {
		return err
	}
	if !parent.Split() || parent.State != model.RunStateRunning && !parent.State.Ended() {
		return nil
	}
	parts, err := s.runs.Parts(ctx, id)
	if err != nil {
		return err
	}
	if parent.State.Ended() {
		return s.abort(ctx, *parent, parts)
	}
	// a split run with a part missing is never judged by the ones it has
	if declared := len(parent.PartRuns("")); len(parts) != declared {
		return fmt.Errorf("run %s declares %d parts and holds %d: %w", id, declared, len(parts), model.ErrInvalid)
	}
	return s.merge(ctx, *parent, parts)
}

// abort cancels the open parts of a split run that ended without them.
func (s *PartsService) abort(ctx context.Context, parent model.Run, parts []model.Run) error {
	for _, part := range parts {
		if part.State.Ended() {
			continue
		}
		if _, err := s.runs.Abort(ctx, part.ID, model.SummaryCancelled(parent)); err != nil && !errors.Is(err, model.ErrConflict) {
			return err
		}
	}
	return nil
}

func (s *PartsService) merge(ctx context.Context, parent model.Run, parts []model.Run) error {
	pending := slices.DeleteFunc(slices.Clone(parts), func(part model.Run) bool { return !part.Unmerged() })
	slices.SortStableFunc(pending, func(left, right model.Run) int { return endedAt(left).Compare(endedAt(right)) })
	if err := s.open(parent, parts); err != nil {
		return err
	}
	for _, part := range pending {
		if err := s.take(ctx, parent, part, len(parts)); err != nil {
			return err
		}
	}
	// read again: what was marked now, and what ended meanwhile (its change submits the run again)
	parts, err := s.runs.Parts(ctx, parent.ID)
	if err != nil {
		return err
	}
	if slices.ContainsFunc(parts, func(part model.Run) bool { return part.PartMergedAt == nil }) {
		return nil
	}
	slices.SortStableFunc(parts, func(left, right model.Run) int { return left.PartMergedAt.Compare(*right.PartMergedAt) })
	size := int64(0)
	if err := s.append(parent.ID, func(log *runlog.Writer) error { size = log.Size(); return nil }); err != nil {
		return err
	}
	_, err = s.runs.Finish(ctx, parent.ID, model.MergeParts(parts), model.Stages{LogBytes: &size})
	if errors.Is(err, model.ErrConflict) {
		return nil // cancelled meanwhile: its cancel stands
	}
	if err != nil {
		return err
	}
	s.logs.End(parent.ID)
	return nil
}

// open writes the split run's first line, which names its parts, once.
func (s *PartsService) open(parent model.Run, parts []model.Run) error {
	return s.append(parent.ID, func(log *runlog.Writer) error {
		if log.Size() > 0 {
			return nil
		}
		labels := make([]string, 0, len(parts))
		for _, part := range parts {
			labels = append(labels, part.PartLabel())
		}
		_, err := fmt.Fprintf(log, "[builder] %d parts: %s\n", len(parts), strings.Join(labels, ", "))
		return err
	})
}

// append opens the split run's log, has write add to it and makes it durable.
func (s *PartsService) append(run uuid.UUID, write func(log *runlog.Writer) error) error {
	log, err := s.logs.Create(run)
	if err != nil {
		return err
	}
	return errors.Join(write(log), log.CloseDurably())
}

// take puts an ended part's block into the split run's log and only then marks it merged.
func (s *PartsService) take(ctx context.Context, parent, part model.Run, total int) error {
	if !s.isWritten(part.ID) {
		if err := s.writeBlock(ctx, parent.ID, part, total); err != nil {
			return err
		}
		s.setWritten(part.ID, true)
	}
	if err := s.runs.MarkPartMerged(ctx, part.ID); err != nil {
		return err
	}
	s.setWritten(part.ID, false)
	return nil
}

// writeBlock appends an ended part's line, and a failed one's log, to the split run's log.
func (s *PartsService) writeBlock(ctx context.Context, parent uuid.UUID, part model.Run, total int) error {
	block := bytes.NewBufferString(partLine(part))
	if part.Verdict != model.VerdictGreen {
		if err := s.partLog(ctx, block, part, s.partBudget(total)); err != nil {
			return err
		}
	}
	return s.append(parent, func(log *runlog.Writer) error {
		_, err := log.Write(block.Bytes())
		return err
	})
}

func (s *PartsService) isWritten(part uuid.UUID) bool {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return s.written[part]
}

func (s *PartsService) setWritten(part uuid.UUID, written bool) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if written {
		s.written[part] = true
		return
	}
	delete(s.written, part)
}

// partBudget is how much of one failed part's log the split run's log takes: every part's share
// of three quarters of a log's bound (B71), so all of them fit whatever fails.
func (s *PartsService) partBudget(total int) int64 {
	head, tail := s.logs.Bounds()
	return int64(head+tail) * 3 / 4 / int64(total)
}

// partLine says how a part ended.
func partLine(part model.Run) string {
	verdict := "ERRORED"
	switch part.Verdict {
	case model.VerdictGreen:
		verdict = "ok"
	case model.VerdictRed:
		verdict = "RED"
	case model.VerdictErrored:
	}
	took := time.Duration(0)
	if part.StartedAt != nil {
		took = max(0, endedAt(part).Sub(*part.StartedAt))
	}
	line := fmt.Sprintf("[builder] %s %s %d s", verdict, part.PartLabel(), int(took/time.Second))
	switch {
	case part.AnsweredFrom != nil:
		line += ", from the record of run " + part.AnsweredFrom.String()
	case part.State == model.RunStateCancelled:
		line += ": " + cmp.Or(part.Summary, "cancelled")
	case part.Verdict != model.VerdictGreen && part.Summary != "":
		line += ": " + part.Summary
	}
	return line + "\n"
}

// partLog appends a failed part's log to block, its beginning and its end when it is longer than
// budget: the reason of a failure stands at the end.
func (s *PartsService) partLog(ctx context.Context, block *bytes.Buffer, part model.Run, budget int64) (err error) {
	follower, err := s.logs.Follow(part.ID)
	if errors.Is(err, runlog.ErrPruned) {
		return nil
	}
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, follower.Close()) }()
	s.logs.End(part.ID) // the part ended: what is left is its writer's close
	size, err := s.wholeLog(ctx, follower)
	if err != nil || size == 0 {
		return err
	}
	head, tail := size, int64(0)
	if size > budget {
		head, tail = budget/4, budget-budget/4
	}
	if _, err := io.Copy(block, io.NewSectionReader(follower, 0, head)); err != nil {
		return fmt.Errorf("read the log of part %s: %w", part.ID, err)
	}
	if tail > 0 {
		fmt.Fprintf(block, "\n[builder] %d bytes left out here; the whole log: builder log --source %s\n", size-budget, part.ID)
		if _, err := io.Copy(block, io.NewSectionReader(follower, size-tail, tail)); err != nil {
			return fmt.Errorf("read the log of part %s: %w", part.ID, err)
		}
	}
	if block.Bytes()[block.Len()-1] != '\n' {
		block.WriteByte('\n')
	}
	fmt.Fprintf(block, "[builder] end of %s\n", part.PartLabel())
	return nil
}

// wholeLog waits until the log is complete and answers its size; a log still not complete after
// partLogWait is taken as far as it got, so one lost agent never holds the merge.
func (s *PartsService) wholeLog(ctx context.Context, follower *runlog.Follower) (int64, error) {
	bounded, cancel := context.WithTimeout(ctx, s.partLogWait)
	defer cancel()
	offset := int64(0)
	for {
		size, complete, err := follower.Wait(bounded, offset)
		switch {
		case errors.Is(err, runlog.ErrPruned):
			return 0, nil
		case err != nil && ctx.Err() == nil:
			wideevent.FromContext(ctx).Bool("run.part_log_incomplete", true)
			return size, nil
		case err != nil:
			return 0, err
		case complete:
			return size, nil
		}
		offset = size
	}
}

// endedAt is when an ended run finished or was cancelled.
func endedAt(run model.Run) time.Time {
	switch {
	case run.FinishedAt != nil:
		return *run.FinishedAt
	case run.CancelledAt != nil:
		return *run.CancelledAt
	}
	return time.Time{}
}
