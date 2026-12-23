package service

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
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
	// working are the split runs a worker settles now; a value in one's channel: it was asked
	// again meanwhile.
	working map[uuid.UUID]chan struct{}
	// late are the ended parts whose log is not complete yet, since when the merge found it so.
	late map[uuid.UUID]time.Time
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

// partLogPoll is how often a worker looks whether a log it waits for is complete.
const partLogPoll = 100 * time.Millisecond

// NewPartsService fails without a dependency.
func NewPartsService(options *PartsServiceOptions) (*PartsService, error) {
	if options == nil || options.RunService == nil || options.Logs == nil || options.Emitter == nil {
		return nil, errors.New("parts service: RunService, Logs and Emitter are required")
	}
	return &PartsService{
		runs: options.RunService, logs: options.Logs, emitter: options.Emitter, leader: options.Leadership,
		partLogWait: defaultPartLogWait, working: map[uuid.UUID]chan struct{}{}, late: map[uuid.UUID]time.Time{}, written: map[uuid.UUID]bool{},
	}, nil
}

// Submit asks for the split run to be settled, on a goroutine spawn starts: one worker per split
// run, and a request while it works makes it look once more. ctx is the server's.
func (s *PartsService) Submit(ctx context.Context, parent uuid.UUID, spawn func(work func())) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if again, working := s.working[parent]; working {
		select {
		case again <- struct{}{}:
		default: // asked again already
		}
		return
	}
	s.working[parent] = make(chan struct{}, 1)
	// spawn does not call back into the service, so it may run under the lock
	spawn(func() { s.work(ctx, parent) })
}

// Recover does at once what no part may run before (B138): it cancels the open parts of every
// split run that ended without them, and ends every running one whose parts are not the ones it
// declares. It reads them in batches, and answers the split runs due, which the caller submits
// for their merge. A start, a resume and a resynchronisation call it before they recover or offer
// a run.
func (s *PartsService) Recover(ctx context.Context) ([]uuid.UUID, error) {
	due, err := s.runs.SplitRunsDue(ctx)
	if err != nil {
		return nil, err
	}
	var failures []error
	for batch := range slices.Chunk(due, repository.SplitRunsBatch) {
		parents, parts, err := s.runs.withParts(ctx, batch)
		if err != nil {
			return due, errors.Join(append(failures, err)...)
		}
		for _, parent := range parents {
			switch {
			case !parent.Split():
			case parent.State.Ended():
				failures = append(failures, s.abort(ctx, parent, parts[parent.ID]))
			case parent.State == model.RunStateRunning && !parent.Holds(parts[parent.ID]):
				failures = append(failures, s.refuse(ctx, parent, parts[parent.ID]))
			}
		}
	}
	return due, errors.Join(failures...)
}

// read reads a split run that runs or ended, with its parts; nil for any other run.
func (s *PartsService) read(ctx context.Context, id uuid.UUID) (*model.Run, []model.Run, error) {
	parent, err := s.runs.ByID(ctx, id)
	if err != nil {
		return nil, nil, err
	}
	if !parent.Split() || parent.State != model.RunStateRunning && !parent.State.Ended() {
		return nil, nil, nil
	}
	parts, err := s.runs.partsOf(ctx, id)
	if err != nil {
		return nil, nil, err
	}
	return parent, parts, nil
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
		select {
		case <-s.working[parent]:
			idle = ctx.Err() != nil
		default:
			idle = true
		}
		if idle {
			delete(s.working, parent)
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
// parts, and finishes once it has all of them; an ended one's open parts are cancelled. While the
// log of an ended part is not complete it waits for it, and looks again at once when the split run
// is asked for, so a cancel or another part's end never waits behind that log.
func (s *PartsService) Settle(ctx context.Context, id uuid.UUID) error {
	for {
		parent, parts, err := s.read(ctx, id)
		switch {
		case err != nil || parent == nil:
			return err
		case parent.State.Ended():
			return s.abort(ctx, *parent, parts)
		// a split run is never judged by other parts than the ones it declares
		case !parent.Holds(parts):
			return s.refuse(ctx, *parent, parts)
		}
		late, err := s.merge(ctx, *parent, parts)
		if err != nil || len(late) == 0 {
			return err
		}
		if err := s.awaitLogs(ctx, id, late); err != nil {
			return err
		}
	}
}

// awaitLogs waits until the log of one of the late parts is complete or has been waited for long
// enough, or the split run is asked for again.
func (s *PartsService) awaitLogs(ctx context.Context, parent uuid.UUID, late []uuid.UUID) (err error) {
	followers := failedLogs{}
	defer func() { err = errors.Join(err, followers.close()) }()
	for _, part := range late {
		follower, err := s.logs.Follow(part)
		if errors.Is(err, runlog.ErrPruned) {
			return nil
		}
		if err != nil {
			return err
		}
		followers[part] = failedLog{follower: follower}
	}
	s.mutex.Lock()
	again := s.working[parent] // nil without a worker
	s.mutex.Unlock()
	ticker := time.NewTicker(partLogPoll)
	defer ticker.Stop()
	for {
		for part, log := range followers {
			if _, complete, err := log.follower.State(); complete || err != nil || s.overdue(part) {
				return nil // the next look at the split run takes it, or finds it pruned
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-again:
			return nil
		case <-ticker.C:
		}
	}
}

// overdue says whether the merge has waited for the part's log for partLogWait: it is taken as
// far as it got then, so one lost agent never holds the merge.
func (s *PartsService) overdue(part uuid.UUID) bool {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	since, found := s.late[part]
	if !found {
		since = time.Now()
		s.late[part] = since
	}
	return time.Since(since) >= s.partLogWait
}

func (s *PartsService) forget(part uuid.UUID) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	delete(s.late, part)
}

// refuse ends a running split run errored whose parts it cannot read, or are not the ones it has,
// and cancels what is open of them.
func (s *PartsService) refuse(ctx context.Context, parent model.Run, parts []model.Run) error {
	ended, err := s.runs.Finish(ctx, parent.ID, model.Errored(model.SummaryUnreadableParts), model.Stages{})
	if errors.Is(err, model.ErrConflict) {
		return nil // cancelled meanwhile: its change settles it again
	}
	if err != nil {
		return err
	}
	s.logs.End(parent.ID)
	return s.abort(ctx, *ended, parts)
}

// abort cancels the open parts of a split run that ended without them. A part that moves meanwhile
// (a queued one starting) is read again and cancelled as it is then.
func (s *PartsService) abort(ctx context.Context, parent model.Run, parts []model.Run) error {
	for _, part := range parts {
		s.forget(part.ID)
		for !part.State.Ended() {
			_, err := s.runs.Abort(ctx, part.ID, model.SummaryParentEnded(parent))
			if err == nil {
				break
			}
			if !errors.Is(err, model.ErrConflict) || ctx.Err() != nil {
				return err
			}
			current, err := s.runs.ByID(ctx, part.ID)
			if err != nil {
				return err
			}
			part = *current
		}
	}
	return nil
}

// merge takes the ended parts into the split run's log and, once all are in, finishes the split
// run. It answers the ended parts it left out because their log is not complete yet.
func (s *PartsService) merge(ctx context.Context, parent model.Run, parts []model.Run) ([]uuid.UUID, error) {
	pending := slices.DeleteFunc(slices.Clone(parts), func(part model.Run) bool { return !part.Unmerged() })
	slices.SortStableFunc(pending, func(left, right model.Run) int { return endedAt(left).Compare(endedAt(right)) })
	size, err := s.open(parent, parts)
	if err != nil {
		return nil, err
	}
	late, err := s.takeAll(ctx, parent, parts, pending, size)
	if err != nil {
		return nil, err
	}
	// read again: what was marked now, and what ended meanwhile (its change submits the run again)
	declared := len(parts)
	parts, err = s.runs.partsOf(ctx, parent.ID)
	if err != nil {
		return nil, err
	}
	if slices.ContainsFunc(parts, func(part model.Run) bool { return part.PartMergedAt == nil }) {
		return late, nil
	}
	return nil, s.finish(ctx, parent.ID, declared, parts)
}

// finish gives the split run whose parts are all in its log their one verdict (B138).
func (s *PartsService) finish(ctx context.Context, parent uuid.UUID, declared int, parts []model.Run) error {
	slices.SortStableFunc(parts, func(left, right model.Run) int { return left.PartMergedAt.Compare(*right.PartMergedAt) })
	size := int64(0)
	if err := s.append(parent, func(log *runlog.Writer) error { size = log.Size(); return nil }); err != nil {
		return err
	}
	_, err := s.runs.Finish(ctx, parent, model.MergeParts(declared, parts), model.Stages{LogBytes: &size})
	if errors.Is(err, model.ErrConflict) {
		return nil // cancelled meanwhile: its cancel stands
	}
	if err != nil {
		return err
	}
	s.logs.End(parent)
	return nil
}

// open writes the split run's first line, which names its parts, once, and answers the log's size.
func (s *PartsService) open(parent model.Run, parts []model.Run) (int64, error) {
	size := int64(0)
	err := s.append(parent.ID, func(log *runlog.Writer) error {
		var err error
		if log.Size() == 0 {
			labels := make([]string, 0, len(parts))
			for _, part := range parts {
				labels = append(labels, part.PartLabel())
			}
			_, err = fmt.Fprintf(log, "[builder] %d parts: %s\n", len(parts), strings.Join(labels, ", "))
		}
		size = log.Size()
		return err
	})
	return size, err
}

// append opens the split run's log, has write add to it and makes it durable.
func (s *PartsService) append(run uuid.UUID, write func(log *runlog.Writer) error) error {
	log, err := s.logs.Create(run)
	if err != nil {
		return err
	}
	return errors.Join(write(log), log.CloseDurably())
}

// takeAll puts the pending parts' blocks into the split run's log, size bytes long so far, and
// marks each merged once its block is durable there. It leaves out, and answers, those whose log
// is not complete yet.
func (s *PartsService) takeAll(ctx context.Context, parent model.Run, parts, pending []model.Run, size int64) (late []uuid.UUID, err error) {
	logs, late, err := s.failedLogs(ctx, pending)
	defer func() { err = errors.Join(err, logs.close()) }()
	if err != nil {
		return nil, err
	}
	limit := s.partLimit(parts, logs, late, size)
	for _, part := range pending {
		if slices.Contains(late, part.ID) {
			continue
		}
		if err := s.take(ctx, parent.ID, part, logs[part.ID], limit); err != nil {
			return nil, err
		}
	}
	return late, nil
}

// failedLog is an ended part's log that goes into the split run's log.
type failedLog struct {
	follower *runlog.Follower
	size     int64
}

type failedLogs map[uuid.UUID]failedLog

func (l failedLogs) close() error {
	var failures []error
	for _, log := range l {
		failures = append(failures, log.follower.Close())
	}
	return errors.Join(failures...)
}

// failedLogs opens the logs of the pending parts that are not green and whose block is not written
// yet: the whole ones, and those waited for long enough. The others are late.
func (s *PartsService) failedLogs(ctx context.Context, pending []model.Run) (logs failedLogs, late []uuid.UUID, err error) {
	logs = failedLogs{}
	for _, part := range pending {
		if part.Verdict == model.VerdictGreen || s.isWritten(part.ID) {
			continue
		}
		follower, err := s.logs.Follow(part.ID)
		if errors.Is(err, runlog.ErrPruned) {
			continue
		}
		if err != nil {
			return logs, nil, err
		}
		s.logs.End(part.ID) // the part ended: what is left is its writer's close
		size, complete, err := follower.State()
		switch {
		case err != nil: // pruned since it was opened: the part's line alone
			err = follower.Close()
		case complete:
			logs[part.ID] = failedLog{follower: follower, size: size}
		case s.overdue(part.ID):
			wideevent.FromContext(ctx).Bool("run.part_log_incomplete", true)
			logs[part.ID] = failedLog{follower: follower, size: size}
		default:
			late = append(late, part.ID)
			err = follower.Close()
		}
		if err != nil {
			return logs, nil, err
		}
	}
	return logs, late, nil
}

// The room the split run's log keeps for each part that is still to come, so a later failure shows
// its end whatever the earlier ones took, and for the line that says a log was cut.
const (
	partLineRoom  = 1 << 10
	partLogFloor  = 32 << 10
	cutNoticeRoom = 160
)

// partLimit is how much of one failed part's log the split run's log takes: all of it, as long as
// the logs to add fit what is left of the part of the split run's log that is written at once
// (B71), beside the lines around them; else the longest are cut to one length, at which they do.
func (s *PartsService) partLimit(parts []model.Run, logs failedLogs, late []uuid.UUID, size int64) int64 {
	head, _ := s.logs.Bounds()
	floor := min(int64(partLogFloor), int64(head)/int64(4*len(parts)))
	room := int64(head) - size
	for _, part := range parts {
		switch {
		case part.PartMergedAt != nil || s.isWritten(part.ID):
		case !part.State.Ended() || slices.Contains(late, part.ID):
			room -= min(int64(partLineRoom), floor) + floor
		default:
			room -= int64(len(partLine(part)))
			if logs[part.ID].size > 0 {
				room -= int64(len("\n" + partEndLine(part)))
			}
		}
	}
	sizes := make([]int64, 0, len(logs))
	for _, log := range logs {
		sizes = append(sizes, log.size)
	}
	slices.Sort(sizes)
	for index, length := range sizes {
		share := room / int64(len(sizes)-index)
		if length > share {
			return max(share-cutNoticeRoom, floor)
		}
		room -= length
	}
	return math.MaxInt64
}

// take puts an ended part's block into the split run's log and only then marks it merged.
func (s *PartsService) take(ctx context.Context, parent uuid.UUID, part model.Run, log failedLog, limit int64) error {
	if !s.isWritten(part.ID) {
		if err := s.writeBlock(parent, part, log, limit); err != nil {
			return err
		}
		s.setWritten(part.ID, true)
	}
	if err := s.runs.MarkPartMerged(ctx, part.ID); err != nil {
		return err
	}
	s.setWritten(part.ID, false)
	s.forget(part.ID)
	return nil
}

// writeBlock appends an ended part's line, and a failed one's log, to the split run's log.
func (s *PartsService) writeBlock(parent uuid.UUID, part model.Run, log failedLog, limit int64) error {
	block := bytes.NewBufferString(partLine(part))
	if log.size > 0 {
		if err := partLog(block, part, log, limit); err != nil {
			return err
		}
	}
	return s.append(parent, func(writer *runlog.Writer) error {
		_, err := writer.Write(block.Bytes())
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
// limit: the reason of a failure stands at the end.
func partLog(block *bytes.Buffer, part model.Run, log failedLog, limit int64) error {
	head, tail := log.size, int64(0)
	if log.size > limit {
		head, tail = limit/4, limit-limit/4
	}
	if _, err := io.Copy(block, io.NewSectionReader(log.follower, 0, head)); err != nil {
		return fmt.Errorf("read the log of part %s: %w", part.ID, err)
	}
	if log.size > limit {
		fmt.Fprintf(block, "\n[builder] %d bytes left out here; the whole log: builder log %s\n", log.size-limit, part.ID)
		if _, err := io.Copy(block, io.NewSectionReader(log.follower, log.size-tail, tail)); err != nil {
			return fmt.Errorf("read the log of part %s: %w", part.ID, err)
		}
	}
	if block.Bytes()[block.Len()-1] != '\n' {
		block.WriteByte('\n')
	}
	block.WriteString(partEndLine(part))
	return nil
}

// partEndLine closes a failed part's log in the split run's.
func partEndLine(part model.Run) string { return "[builder] end of " + part.PartLabel() + "\n" }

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
