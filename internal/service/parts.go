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
// ended without them. A follower's runs (B168) it inserts once the parts they need are in the
// log. Everything it does is decided from the record, so it may be asked any number
// of times, after a restart or a pause too; a crash between a part's block and its mark writes
// that block twice and changes nothing else.
type PartsService struct {
	runs        *RunService
	remote      Remote
	logs        *runlog.Logs
	emitter     wideevent.Emitter
	leader      Leadership
	logOwed     func(run uuid.UUID) bool
	mender      *LogMender
	partLogWait time.Duration
	workers     runWorkers
	within      boundedBy
	coming      func(split model.Run, unqueued int, queued []uuid.UUID)
	mutex       sync.Mutex
	// late are the ended parts whose log is not complete yet, since when the merge found it so.
	late map[uuid.UUID]time.Time
	// written are the parts whose block is in the log and whose mark is not in the record yet: a
	// mark that fails is tried again without writing the block again.
	written map[uuid.UUID]bool
	// owing are the split runs last told to have parts to come (tellComing).
	owing map[uuid.UUID]bool
}

// PartsServiceOptions are the dependencies of a PartsService; all are required but Leadership, nil
// for a server that always leads, LogOwed (Agents.OwesLog), nil where no log is owed, and Coming
// (Agents.Coming), nil where nothing is told.
type PartsServiceOptions struct {
	RunService *RunService
	Remote     Remote // cuts the trees of followers with inputs (B141, B168)
	Logs       *runlog.Logs
	Emitter    wideevent.Emitter
	Leadership Leadership
	LogOwed    func(run uuid.UUID) bool
	Coming     func(split model.Run, unqueued int, queued []uuid.UUID)
	// Mender claims a part's short log before it goes into the split run's (design B163); nil
	// without standbys.
	Mender *LogMender
	// WithTimeout is database.BoundContext but in a test.
	WithTimeout boundedBy
}

// defaultPartLogWait bounds the wait for an ended part's whole log: an agent's copy closes within
// logCompletion of the run's end.
const defaultPartLogWait = logCompletion + 30*time.Second

// NewPartsService fails without a dependency.
func NewPartsService(options *PartsServiceOptions) (*PartsService, error) {
	if options == nil || options.RunService == nil || options.Remote == nil || options.Logs == nil || options.Emitter == nil {
		return nil, errors.New("parts service: RunService, Remote, Logs and Emitter are required")
	}
	logOwed := options.LogOwed
	if logOwed == nil {
		logOwed = func(uuid.UUID) bool { return false }
	}
	coming := options.Coming
	if coming == nil {
		coming = func(model.Run, int, []uuid.UUID) {}
	}
	service := &PartsService{
		coming: coming, logOwed: logOwed, mender: options.Mender, within: boundedByDefault(options.WithTimeout),
		runs: options.RunService, remote: options.Remote, logs: options.Logs, emitter: options.Emitter, leader: options.Leadership,
		partLogWait: defaultPartLogWait, late: map[uuid.UUID]time.Time{}, written: map[uuid.UUID]bool{}, owing: map[uuid.UUID]bool{},
	}
	service.workers = runWorkers{emitter: options.Emitter, leader: options.Leadership, event: "run.merge_parts", settle: service.Settle, final: finalError}
	return service, nil
}

// Submit asks for the split run to be settled, on a goroutine spawn starts: one worker per split
// run, and a request while it works makes it look once more. ctx is the server's.
func (s *PartsService) Submit(ctx context.Context, parent uuid.UUID, spawn func(work func())) {
	s.workers.submit(ctx, parent, spawn)
}

// Recover does at once what no part may run before (B138): it cancels the open parts of every
// split run that ended without them, and ends every running one whose parts are not the ones it
// declares. It reads them in batches, and answers the split runs due, which the caller submits
// for their merge. A start, a resume and a resynchronisation call it before they recover or offer
// a run. A server that executes runs itself first ends those that move files between parts (B140).
// Each page, batch and write has a bound of its own.
func (s *PartsService) Recover(ctx context.Context) ([]uuid.UUID, error) {
	if s.runs.serverExecutes {
		if err := s.refuseFiles(ctx); err != nil {
			return nil, err
		}
	}
	listed, err := s.runs.splitRunsDueEachPageWithin(ctx, s.reading)
	if err != nil {
		return nil, err
	}
	due := make([]uuid.UUID, len(listed))
	for index, run := range listed {
		due[index] = run.ID
	}
	due = s.alsoOwing(due)
	var failures []error
	for batch := range slices.Chunk(due, repository.SplitRunsBatch) {
		var parents []model.Run
		var parts map[uuid.UUID][]model.Run
		err := s.step(ctx, func(ctx context.Context) (err error) {
			parents, parts, err = s.runs.withParts(ctx, batch)
			return err
		})
		if err != nil {
			return due, errors.Join(append(failures, err)...)
		}
		for _, parent := range parents {
			failures = append(failures, s.recover(ctx, parent, parts[parent.ID]))
		}
	}
	return due, errors.Join(failures...)
}

// step is one read of the record, or one write to it, within a bound of its own: never one over a
// loop, so a slow database gets through a split run of any size.
func (s *PartsService) step(ctx context.Context, call func(ctx context.Context) error) error {
	ctx, cancel := s.within(ctx, recordAttemptTimeout)
	defer cancel()
	return call(ctx)
}

// reading is ctx within the bound of one page of a read.
func (s *PartsService) reading(ctx context.Context) (context.Context, context.CancelFunc) {
	return s.within(ctx, recordAttemptTimeout)
}

// recover is what Recover does for one split run.
func (s *PartsService) recover(ctx context.Context, parent model.Run, parts []model.Run) error {
	switch {
	case !parent.Split():
		return nil
	case parent.State.Ended():
		s.tellComing(parent, parts)
		return s.end(ctx, parent, parts)
	case parent.State != model.RunStateRunning:
		return nil
	}
	summary, err := s.unfit(ctx, parent, parts)
	if err != nil || summary == "" {
		if err == nil {
			s.tellComing(parent, parts)
		}
		return err
	}
	return s.refuse(ctx, parent, parts, summary)
}

func (s *PartsService) refuseFiles(ctx context.Context) error {
	open, err := s.runs.InStatesEachPageWithin(ctx, s.reading, model.RunStateWaiting, model.RunStateQueued, model.RunStateRunning)
	if err != nil {
		return err
	}
	var failures []error
	for _, run := range open {
		if run.Split() && run.Recipe.MovesFiles() {
			failures = append(failures, s.refuseFile(ctx, run))
		}
	}
	return errors.Join(failures...)
}

// refuseFile ends one split run that moves files, and what is open of it.
func (s *PartsService) refuseFile(ctx context.Context, run model.Run) error {
	var ended *model.Run
	err := s.step(ctx, func(ctx context.Context) (err error) {
		ended, err = s.endMovingFiles(ctx, run)
		return err
	})
	if errors.Is(err, model.ErrConflict) {
		return nil // ended meanwhile
	}
	if err != nil {
		return err
	}
	parts, err := s.partsOf(ctx, run.ID)
	if err != nil {
		return err
	}
	return s.end(ctx, *ended, parts)
}

func (s *PartsService) endMovingFiles(ctx context.Context, run model.Run) (*model.Run, error) {
	if run.State == model.RunStateWaiting && run.Commit == "" {
		return s.runs.AbortWaiting(ctx, run.ID, model.SummaryMovesFiles)
	}
	return s.runs.Finish(ctx, run.ID, model.Errored(model.SummaryMovesFiles), model.Stages{})
}

func (s *PartsService) byID(ctx context.Context, id uuid.UUID) (run *model.Run, err error) {
	err = s.step(ctx, func(ctx context.Context) (err error) {
		run, err = s.runs.ByID(ctx, id)
		return err
	})
	return run, err
}

func (s *PartsService) partsOf(ctx context.Context, id uuid.UUID) (parts []model.Run, err error) {
	err = s.step(ctx, func(ctx context.Context) (err error) {
		parts, err = s.runs.partsOf(ctx, id)
		return err
	})
	return parts, err
}

// finishRun ends the split run in the record.
func (s *PartsService) finishRun(ctx context.Context, id uuid.UUID, outcome model.Outcome, stages model.Stages) (run *model.Run, err error) {
	err = s.step(ctx, func(ctx context.Context) (err error) {
		run, err = s.runs.Finish(ctx, id, outcome, stages)
		return err
	})
	return run, err
}

// read reads a split run that runs or ended, with its parts; nil for any other run.
func (s *PartsService) read(ctx context.Context, id uuid.UUID) (*model.Run, []model.Run, error) {
	parent, err := s.byID(ctx, id)
	if err != nil {
		return nil, nil, err
	}
	if !parent.Split() || parent.State != model.RunStateRunning && !parent.State.Ended() {
		return nil, nil, nil
	}
	parts, err := s.partsOf(ctx, id)
	if err != nil {
		return nil, nil, err
	}
	return parent, parts, nil
}

// Settle does what the record says is left to do for the split run: a running one takes its ended
// parts, and finishes once it has all of them; an ended one's open parts are cancelled. While the
// log of an ended part is not complete it waits for it, and looks again at once when the split run
// is asked for, so a cancel or another part's end never waits behind that log.
func (s *PartsService) Settle(ctx context.Context, id uuid.UUID) error {
	for {
		late, again, err := s.look(ctx, id)
		if err == nil && !again && len(late) > 0 {
			err, again = s.awaitLogs(ctx, id, late), true
		}
		if err = errors.Join(err, late.close()); err != nil || !again {
			return err
		}
	}
}

// look is one pass of Settle. It answers the logs it waits for, still
// followed, or that the split run is to be read again.
func (s *PartsService) look(ctx context.Context, id uuid.UUID) (late failedLogs, again bool, err error) {
	parent, parts, err := s.read(ctx, id)
	switch {
	case err != nil || parent == nil:
		return nil, false, err
	case parent.State.Ended():
		s.tellComing(*parent, parts)
		return nil, false, s.end(ctx, *parent, parts)
	}
	summary, err := s.unfit(ctx, *parent, parts)
	if err != nil {
		return nil, false, err
	}
	if summary != "" {
		return nil, false, s.refuse(ctx, *parent, parts, summary)
	}
	s.tellComing(*parent, parts)
	late, inserted, err := s.merge(ctx, *parent, parts)
	// read again: a follower's run may have ended as it was queued
	return late, err == nil && inserted, err
}

// tellComing says what the split run has still to bring into the queue: nothing once it ended or
// when it goes last itself. Its followers not queued yet count with all the shards they declare,
// its closing part while every part that ended is green.
func (s *PartsService) tellComing(parent model.Run, parts []model.Run) {
	if parent.State.Ended() || parent.Last {
		s.tell(parent, 0, nil)
		return
	}
	unqueued := parent.Followers(parts).Coming()
	if _, unrun := pendingClosing(parent, parts); unrun && !slices.ContainsFunc(parts, func(part model.Run) bool {
		return part.State.Ended() && part.Verdict != model.VerdictGreen
	}) {
		unqueued++
	}
	var queued []uuid.UUID
	for _, part := range parts {
		if part.State == model.RunStateQueued {
			queued = append(queued, part.ID)
		}
	}
	s.tell(parent, unqueued, queued)
}

// tell hands on what tellComing found and notes whether the split run is owed anything.
func (s *PartsService) tell(parent model.Run, unqueued int, queued []uuid.UUID) {
	s.mutex.Lock()
	if unqueued+len(queued) > 0 {
		s.owing[parent.ID] = true
	} else {
		delete(s.owing, parent.ID)
	}
	s.mutex.Unlock()
	s.coming(parent, unqueued, queued)
}

// alsoOwing is due with the split runs told to have parts to come that it lacks: one that ended
// while its change was missed is looked at once more, or its places stayed kept free.
func (s *PartsService) alsoOwing(due []uuid.UUID) []uuid.UUID {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	for id := range s.owing {
		if !slices.Contains(due, id) {
			due = append(due, id)
		}
	}
	return due
}

// awaitLogs waits until one of the late logs, followed since the merge found it incomplete, is
// complete, pruned or has been waited for long enough, or the split run is asked for again. It
// waits on the logs' changes.
func (s *PartsService) awaitLogs(ctx context.Context, parent uuid.UUID, late failedLogs) error {
	again := s.workers.again(parent)
	wait := s.waitFor(late)
	waiting, stop := context.WithTimeout(ctx, max(wait, 0))
	var followers sync.WaitGroup
	defer followers.Wait()
	defer stop()
	complete := make(chan struct{}, len(late))
	for _, log := range late {
		followers.Go(func() {
			// no size is above the bound: it answers once the log is complete or pruned
			above := int64(math.MaxInt64)
			if log.awaited > 0 {
				above = log.awaited - 1
			}
			_, _, _ = log.follower.Wait(waiting, above) // the next look reads what happened
			complete <- struct{}{}
		})
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-waiting.Done():
	case <-again:
	case <-complete:
	}
	return nil
}

// waitFor is how long until one of the late logs is taken as far as it got.
func (s *PartsService) waitFor(late failedLogs) time.Duration {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	wait := s.partLogWait
	for part := range late {
		if since, found := s.late[part]; found { // timed by the merge itself, without standbys
			wait = min(wait, s.partLogWait-time.Since(since))
		}
	}
	return wait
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

// unfit is why the record's runs cannot be judged as the split run's parts, "" when they can: a
// split run is never judged by other parts than the ones it declares (B136), nor by a follower
// or a closing part that was not given all it is owed (B140, B168).
func (s *PartsService) unfit(ctx context.Context, parent model.Run, parts []model.Run) (string, error) {
	if !parent.Holds(parts) {
		return model.SummaryUnreadableParts, nil
	}
	err := s.step(ctx, func(ctx context.Context) error { return s.runs.GivenWhole(ctx, parent) })
	if broken, lacks := errors.AsType[model.PartInputsError](err); lacks {
		return string(broken), nil
	}
	return "", err
}

// refuse ends a running split run errored whose parts it cannot read, or are not the ones it has,
// and cancels what is open of them.
func (s *PartsService) refuse(ctx context.Context, parent model.Run, parts []model.Run, summary string) error {
	ended, err := s.finishRun(ctx, parent.ID, model.Errored(summary), model.Stages{})
	if errors.Is(err, model.ErrConflict) {
		return nil // cancelled meanwhile: its change settles it again
	}
	if err != nil {
		return err
	}
	return s.end(ctx, *ended, parts)
}

// end does what a split run that ended leaves to do: its open parts are cancelled, and its log is
// ended. That is only once what the log begins with stands, or the run is pruned: else it stays
// open and the error has the run's worker try again, so no reader takes an empty log for all of
// it. Where the file is gone (a server that took over without it),
// what the log begins with is written first, or nothing would ever write it; a part's log goes in
// as far as it is here, for no claim is waited for once the run is over (design B163).
func (s *PartsService) end(ctx context.Context, parent model.Run, parts []model.Run) error {
	aborted := s.abort(ctx, parent, parts)
	var restored error
	if len(parts) > 0 && parent.FilesPrunedAt == nil {
		_, _, restored = s.open(ctx, parent, parts)
		if errors.Is(restored, runlog.ErrPruned) {
			restored = nil
		}
	}
	if restored == nil {
		s.logs.End(parent.ID)
	}
	return errors.Join(aborted, restored)
}

// abort cancels the open parts of a split run that ended without them. A part that moves meanwhile
// (a queued one starting) is read again and cancelled as it is then.
func (s *PartsService) abort(ctx context.Context, parent model.Run, parts []model.Run) error {
	for _, part := range parts {
		s.forget(part.ID)
		for !part.State.Ended() {
			err := s.step(ctx, func(ctx context.Context) error {
				_, err := s.runs.Abort(ctx, part.ID, model.SummaryParentEnded(parent))
				return err
			})
			if err == nil {
				break
			}
			if !errors.Is(err, model.ErrConflict) || ctx.Err() != nil {
				return err
			}
			current, err := s.byID(ctx, part.ID)
			if err != nil {
				return err
			}
			part = *current
		}
	}
	return nil
}

// merge takes the ended parts into the split run's log, inserts the followers that are due by
// then, which it says with inserted, and, once all parts are in, finishes the split run. It answers
// the logs, still followed, of the ended parts it left out because theirs is not complete yet; the
// caller closes them.
func (s *PartsService) merge(ctx context.Context, parent model.Run, parts []model.Run) (late failedLogs, inserted bool, err error) {
	pending := slices.DeleteFunc(slices.Clone(parts), func(part model.Run) bool { return !part.Unmerged() })
	slices.SortStableFunc(pending, func(left, right model.Run) int { return endedAt(left).Compare(endedAt(right)) })
	size, late, err := s.open(ctx, parent, parts)
	if err != nil || len(late) > 0 {
		return late, false, err
	}
	late, err = s.takeAll(ctx, parent, parts, pending, size)
	if err != nil {
		return late, false, err
	}
	// read again: what was marked now, and what ended meanwhile (its change submits the run again)
	declared := len(parts)
	parts, err = s.partsOf(ctx, parent.ID)
	if err != nil {
		return late, false, err
	}
	// with the parts just marked: the followers of a red one are not to come any more
	s.tellComing(parent, parts)
	// before the other parts are all in: a slow one never delays the followers
	if due := parent.Followers(parts).Due; len(due) > 0 {
		inserted, err = s.queueFollowers(ctx, parent, parts, due)
		return late, inserted, err
	}
	if slices.ContainsFunc(parts, func(part model.Run) bool { return part.PartMergedAt == nil }) {
		return late, false, nil
	}
	return late, false, s.finish(ctx, parent, declared, parts)
}

// finish gives the split run whose parts are all in its log their one verdict (B138). A declared
// closing part that has not run is inserted instead while every part is green (B140).
func (s *PartsService) finish(ctx context.Context, parent model.Run, declared int, parts []model.Run) error {
	followers := parent.Followers(parts)
	closing, unrun := pendingClosing(parent, parts)
	if unrun && followers.Unrun() == 0 && !slices.ContainsFunc(parts, func(part model.Run) bool { return part.Verdict != model.VerdictGreen }) {
		// on the whole tree: a part with inputs sits at the commit of its own cut tree (B141)
		commit, err := workspaceCommit(parent)
		if err != nil {
			return err
		}
		closing.Commit = commit
		err = s.step(ctx, func(ctx context.Context) error { return s.runs.InsertClosing(ctx, closing) }) // its end brings the split run here again
		refused, over := errors.AsType[model.PartInputsError](err)
		if !over {
			return err
		}
		return s.conclude(ctx, parent.ID, model.Errored(string(refused)), "[builder] "+string(refused)+"\n")
	}
	slices.SortStableFunc(parts, func(left, right model.Run) int { return left.PartMergedAt.Compare(*right.PartMergedAt) })
	outcome, line := model.MergeParts(parent, declared, parts), ""
	if reason := model.ClosingNotRun(parts); unrun && reason != "" {
		line = "[builder] " + reason + "\n"
	}
	return s.conclude(ctx, parent.ID, outcome, followers.Lines()+line)
}

// conclude ends the split run with its outcome, line the last its log gets.
func (s *PartsService) conclude(ctx context.Context, parent uuid.UUID, outcome model.Outcome, line string) error {
	size := int64(0)
	if err := s.append(parent, func(log *runlog.Writer) error {
		_, err := log.Write([]byte(line))
		return err
	}); err != nil {
		return err
	}
	// read after the durable close: what a full log held back is written by then
	if err := s.append(parent, func(log *runlog.Writer) error { size = log.Size(); return nil }); err != nil {
		return err
	}
	_, err := s.finishRun(ctx, parent, outcome, model.Stages{LogBytes: &size})
	if errors.Is(err, model.ErrConflict) {
		return nil // cancelled meanwhile: its cancel stands
	}
	if err != nil {
		return err
	}
	s.logs.End(parent)
	return nil
}

// pendingClosing is the split run's closing part while the record holds no run of it (B140).
func pendingClosing(parent model.Run, parts []model.Run) (model.Run, bool) {
	closing, declared := parent.ClosingRun("")
	if !declared || slices.ContainsFunc(parts, func(part model.Run) bool { return part.Part == closing.Part }) {
		return model.Run{}, false
	}
	return closing, true
}

// open writes what the split run's log begins with, once, and answers the log's size: its first
// line, which names its parts, and, where the file is gone (a server that took over without it),
// the blocks of the parts merged already, in the order they were merged. It comes into its place
// whole (runlog.Logs.Place), so a failed attempt leaves none for the next. While the log of a
// merged part is still coming it writes nothing and answers that log, still followed.
func (s *PartsService) open(ctx context.Context, parent model.Run, parts []model.Run) (size int64, late failedLogs, err error) {
	size, err = s.logs.FileSize(parent.ID, 1)
	if err != nil || size > 0 {
		return size, nil, err
	}
	if _, err := s.logs.Place(ctx, parent.ID, func(put func([]byte) error) (err error) {
		var begin []byte
		begin, late, err = s.beginning(ctx, parent, parts)
		if err != nil || len(late) > 0 {
			return err
		}
		return put(begin)
	}); err != nil || len(late) > 0 {
		return 0, late, err
	}
	size, err = s.logs.FileSize(parent.ID, 1)
	if err == nil && size == 0 { // somebody else was at it and left none: the next change tries again
		err = fmt.Errorf("the log of run %s has no beginning yet: %w", parent.ID, runlog.ErrWriting)
	}
	return size, nil, err
}

// beginning is the split run's log as far as the record has it: its first line, the blocks of its
// merged parts and, where they stood, the lines of the followers queued between them.
func (s *PartsService) beginning(ctx context.Context, parent model.Run, parts []model.Run) (begin []byte, late failedLogs, err error) {
	merged := slices.DeleteFunc(slices.Clone(parts), func(part model.Run) bool { return part.PartMergedAt == nil })
	block := bytes.NewBufferString(partsLine(parent, parts))
	followed := followerBatches(parent, parts)
	// follow puts the lines of the followers queued until then
	follow := func(until time.Time) {
		for ; len(followed) > 0 && !followed[0][0].CreatedAt.After(until); followed = followed[1:] {
			block.WriteString(followedLine(followed[0]))
		}
	}
	if len(merged) > 0 {
		slices.SortStableFunc(merged, func(left, right model.Run) int { return left.PartMergedAt.Compare(*right.PartMergedAt) })
		logs, late, err := s.failedLogs(ctx, merged, parent.State.Ended())
		defer func() { err = errors.Join(err, logs.close()) }()
		if err != nil || len(late) > 0 {
			return nil, late, err
		}
		// as if nothing were merged yet: that is what each block's room was measured against
		unmerged := slices.Clone(parts)
		for index := range unmerged {
			unmerged[index].PartMergedAt = nil
		}
		limit := s.partLimit(unmerged, parent.Followers(unmerged).Coming(), logs, late, int64(block.Len()))
		for _, part := range merged {
			follow(*part.PartMergedAt)
			if err := partBlock(block, part, logs[part.ID], limit); err != nil {
				return nil, nil, err
			}
			s.forget(part.ID)
		}
	}
	if len(followed) > 0 {
		follow(followed[len(followed)-1][0].CreatedAt)
	}
	return block.Bytes(), nil, nil
}

// isFollower says whether the run is one of a part that follows others (B168).
func isFollower(parent, run model.Run) bool {
	return slices.ContainsFunc(parent.Recipe.Parts, func(part model.Part) bool { return part.Name == run.Part && len(part.Needs) > 0 })
}

// partsLine is the split run's first line: the parts it began with, and what its followers wait
// for. Followers and the closing part are queued later and are not among them, whenever the line
// is written.
func partsLine(parent model.Run, parts []model.Run) string {
	closing, declaresClosing := parent.ClosingRun("")
	began := slices.DeleteFunc(slices.Clone(parts), func(part model.Run) bool {
		return isFollower(parent, part) || declaresClosing && part.Part == closing.Part
	})
	for index := range began {
		began[index].PartMergedAt = nil // as when they began: no follower is due or given up
	}
	return fmt.Sprintf("[builder] %d parts: %s%s\n", len(began), partLabels(began), parent.Followers(began).Waiting())
}

// followedLine says that the runs of followers were queued.
func followedLine(runs []model.Run) string { return "[builder] then " + partLabels(runs) + "\n" }

func partLabels(runs []model.Run) string {
	labels := make([]string, 0, len(runs))
	for _, run := range runs {
		labels = append(labels, run.PartLabel())
	}
	return strings.Join(labels, ", ")
}

// followerBatches are the followers' runs, those queued together in one batch (they are inserted
// in one transaction, so they have one creation time), the earliest first.
func followerBatches(parent model.Run, parts []model.Run) [][]model.Run {
	followers := slices.DeleteFunc(slices.Clone(parts), func(part model.Run) bool { return !isFollower(parent, part) })
	slices.SortStableFunc(followers, func(left, right model.Run) int { return left.CreatedAt.Compare(right.CreatedAt) })
	var batches [][]model.Run
	for _, run := range followers {
		if last := len(batches) - 1; last >= 0 && batches[last][0].CreatedAt.Equal(run.CreatedAt) {
			batches[last] = append(batches[last], run)
			continue
		}
		batches = append(batches, []model.Run{run})
	}
	return batches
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
func (s *PartsService) takeAll(ctx context.Context, parent model.Run, parts, pending []model.Run, size int64) (late failedLogs, err error) {
	logs, late, err := s.failedLogs(ctx, pending, false)
	defer func() { err = errors.Join(err, logs.close()) }()
	if err != nil {
		return late, err
	}
	limit := s.partLimit(parts, parent.Followers(parts).Coming(), logs, late, size)
	for _, part := range pending {
		if _, left := late[part.ID]; left {
			continue
		}
		if err := s.take(ctx, parent.ID, part, logs[part.ID], limit); err != nil {
			return late, err
		}
	}
	return late, nil
}

// failedLog is an ended part's log that goes into the split run's log.
type failedLog struct {
	follower *runlog.Follower
	size     int64
	// awaited is the length a late log is waited for to reach, 0 where its end is.
	awaited int64
	// lacking is how many bytes of the recorded length are not here (B163).
	lacking int64
	// unended says the log's last line has no line break, which its block adds.
	unended bool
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
// yet: the whole ones, and those waited for long enough. The others are late and stay followed.
// A log an agent still owes is not ended here: the dispatcher ends it once its copy says so.
// Once the split run is over none is waited for.
func (s *PartsService) failedLogs(ctx context.Context, pending []model.Run, over bool) (logs, late failedLogs, err error) {
	logs, late = failedLogs{}, failedLogs{}
	s.claim(ctx, pending)
	for _, part := range pending {
		if part.Verdict == model.VerdictGreen || s.isWritten(part.ID) {
			continue
		}
		if err := s.openPartLog(ctx, part, logs, late, over); err != nil {
			return logs, late, err
		}
	}
	return logs, late, nil
}

// claim has the logs of the failed parts that are short here claimed, all at once.
func (s *PartsService) claim(ctx context.Context, parts []model.Run) {
	var short []OwedLog
	for _, part := range parts {
		if log, found := runLogOf(part); found && part.Verdict != model.VerdictGreen && !s.isWritten(part.ID) {
			short = append(short, log)
		}
	}
	s.mender.Claim(ctx, short...)
}

// openPartLog puts one failed part's log into logs, or into late while more of it is waited for:
// while its writer has it, and on a server with standbys, where its length is recorded, only while
// it is claimed and shorter (design B163). With over it goes into logs as it is.
func (s *PartsService) openPartLog(ctx context.Context, part model.Run, logs, late failedLogs, over bool) error {
	follower, err := s.logs.Follow(part.ID)
	if errors.Is(err, runlog.ErrPruned) {
		return nil
	}
	if err != nil {
		return err
	}
	// followed before the question, so the end of one owed now reaches the follower
	owed := s.logOwed(part.ID)
	state, recorded, err := s.owedPart(part)
	if errors.Is(err, runlog.ErrPruned) {
		return follower.Close()
	}
	if err != nil {
		return errors.Join(err, follower.Close())
	}
	if !owed {
		s.logs.End(part.ID) // the part ended: what is left is its writer's close
	}
	size, complete, err := follower.State()
	switch {
	case err != nil: // pruned since it was opened: the part's line alone
		return follower.Close()
	case over || complete || recorded > 0 && !state.waiting:
	case s.mender == nil && s.overdue(part.ID):
		wideevent.FromContext(ctx).Bool("run.part_log_incomplete", true)
	default:
		late[part.ID] = failedLog{follower: follower, awaited: recorded}
		return nil
	}
	whole := failedLog{follower: follower, size: size, lacking: max(state.want-size, 0)}
	logs[part.ID] = whole
	if whole.unended, err = unendedLine(follower, size); err != nil {
		return fmt.Errorf("read the log of part %s: %w", part.ID, err)
	}
	logs[part.ID] = whole
	return nil
}

// owedPart is how a part's claimed log stands on a server with standbys, and its recorded length,
// 0 without one.
func (s *PartsService) owedPart(part model.Run) (Owing, int64, error) {
	log, found := runLogOf(part)
	if s.mender == nil || !found || log.Length == nil {
		return Owing{}, 0, nil
	}
	state, err := s.mender.Owed(log)
	return state, state.want, err
}

// unendedLine says whether the log of size bytes ends within a line.
func unendedLine(log io.ReaderAt, size int64) (bool, error) {
	if size == 0 {
		return false, nil
	}
	last := make([]byte, 1)
	if _, err := log.ReadAt(last, size-1); err != nil {
		return false, err
	}
	return last[0] != '\n', nil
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
func (s *PartsService) partLimit(parts []model.Run, coming int, logs, late failedLogs, size int64) int64 {
	head, _ := s.logs.Bounds()
	floor := min(int64(partLogFloor), int64(head)/int64(4*(len(parts)+coming)))
	room := int64(head) - size - int64(coming)*(min(int64(partLineRoom), floor)+floor)
	for _, part := range parts {
		_, left := late[part.ID]
		switch {
		case part.PartMergedAt != nil || s.isWritten(part.ID):
		case !part.State.Ended() || left:
			room -= min(int64(partLineRoom), floor) + floor
		default:
			room -= int64(len(partLine(part)))
			if logs[part.ID].size > 0 {
				room -= int64(len(partEndLine(part)))
				if logs[part.ID].unended {
					room--
				}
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
	if err := s.step(ctx, func(ctx context.Context) error { return s.runs.MarkPartMerged(ctx, part.ID) }); err != nil {
		return err
	}
	s.setWritten(part.ID, false)
	s.forget(part.ID)
	return nil
}

// writeBlock appends an ended part's line, and a failed one's log, to the split run's log.
func (s *PartsService) writeBlock(parent uuid.UUID, part model.Run, log failedLog, limit int64) error {
	block := &bytes.Buffer{}
	if err := partBlock(block, part, log, limit); err != nil {
		return err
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

// partBlock appends an ended part's block to block: its line, and a failed one's log.
func partBlock(block *bytes.Buffer, part model.Run, log failedLog, limit int64) error {
	block.WriteString(partLine(part))
	if log.size > 0 {
		if err := partLog(block, part, log, limit); err != nil {
			return err
		}
	}
	if log.lacking > 0 {
		fmt.Fprintf(block, "[builder] %d bytes of this part's log are missing here\n", log.lacking)
	}
	return nil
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
	if moved := part.Moved(); moved != nil {
		line += ", moved from " + moved.Name + ": " + moved.Reason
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
