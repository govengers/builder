package service

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/runlog"
)

// LogService serves the log of a run to its readers (B72): from an offset, then live, until the
// run ended and every byte was read. Any API key reads any run's log, as it reads the run.
type LogService struct {
	runs        *RunService
	units       *RunUnitViewService
	logs        *runlog.Logs
	leader      Leadership
	readers     prometheus.Gauge
	dropped     prometheus.Counter
	logOwed     func(run uuid.UUID) bool
	settleSplit func(run uuid.UUID)
	mender      *LogMender
	// found, nil outside tests, is called once a unit's attempt is read, before its log is
	// followed.
	found func()
	// standingRead, nil outside tests, is called once a waiting reader read how an attempt stands,
	// before it looks at the log again.
	standingRead func()
}

// LogServiceOptions are the dependencies of a LogService; all are required but Leadership, nil for
// a server that always leads, and Units, nil for one that serves no unit's log.
type LogServiceOptions struct {
	RunService *RunService
	Units      *RunUnitViewService
	Logs       *runlog.Logs
	Leadership Leadership
	// LogOwed says whether an agent may still send bytes of an ended run's log (Agents.OwesLog);
	// nil where no log is owed.
	LogOwed func(run uuid.UUID) bool
	// SettleSplit asks the merge of an ended split run whose log has nothing yet to write what it
	// begins with and end it (Dispatcher.SettleSplit); nil where no split run is merged.
	SettleSplit func(run uuid.UUID)
	// Mender claims an ended log that is short here before it is read, and says at its end what
	// is missing (design B163); nil on a server without standbys.
	Mender     *LogMender
	Registerer prometheus.Registerer
	Namespace  string
}

// NewLogService fails without a dependency or when its metrics are registered already.
func NewLogService(options *LogServiceOptions) (*LogService, error) {
	if options == nil || options.RunService == nil || options.Logs == nil || options.Registerer == nil {
		return nil, errors.New("log service: RunService, Logs and Registerer are required")
	}
	service := &LogService{
		runs: options.RunService, units: options.Units, logs: options.Logs, leader: options.Leadership, logOwed: options.LogOwed, settleSplit: options.SettleSplit, mender: options.Mender,
		readers: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: options.Namespace, Subsystem: "log", Name: "readers", Help: "Readers following a run's log now.",
		}),
		dropped: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: options.Namespace, Subsystem: "log", Name: "readers_dropped_total",
			Help: "Readers dropped because they fell behind; they resume by offset (B72).",
		}),
	}
	for _, collector := range []prometheus.Collector{service.readers, service.dropped} {
		if err := options.Registerer.Register(collector); err != nil {
			return nil, fmt.Errorf("log service: register metrics: %w", err)
		}
	}
	return service, nil
}

// LogEnding is how what a log belongs to stands once the log is complete, for its end frame.
type LogEnding struct {
	State    model.RunState
	Verdict  model.Verdict
	ExitCode *int
	TimedOut bool
	// Pruned says housekeeping took the run's files: no end is told then (B75).
	Pruned bool
}

// LogReader follows one log, a run's or one unit attempt's; Close it when done. The log of a run
// answered from the record is no file: it is its one line, made from the record
// (model.Run.AnswerLine, B74), the same bytes every time, so offsets hold as in any log (B72).
type LogReader struct {
	*runlog.Follower
	run     uuid.UUID
	service *LogService
	answer  []byte // the bytes of a log made from the record, instead of a file's
	ending  func(ctx context.Context) (LogEnding, error)
	closing sync.Once
	// Kind is what the log belongs to, "unit" or "build", empty for a run's log; Attempt is the
	// unit's attempt, 0 for the others.
	Kind    string
	Attempt int
	// generation is the fence of the assignment whose log is read, 0 for a log made from the
	// record.
	generation int64
	// wait, nil for the log of a run that is not a units run, waits by the record (B128).
	wait func(ctx context.Context, offset int64) (int64, bool, error)
	// log is the id the log is stored under; short what a complete one lacks, nil for nothing to
	// say (design B163).
	log   uuid.UUID
	short *shortfall
}

// readerLook bounds how long a waiting reader of a units run's logs goes without asking the
// record again.
const readerLook = 5 * time.Second

// ErrTakenBack is a unit's log that will not be whole: its unit was taken back from the agent that
// wrote it, and another takes it again (B143). The reader comes back and reads that one's.
var ErrTakenBack = errors.New("the unit was taken back from its agent")

// ErrUnitWaits is a unit no agent has taken yet: its log comes (AwaitLog).
var ErrUnitWaits = fmt.Errorf("the unit waits for an agent: %w", model.ErrNotFound)

// AwaitLog asks follow again, on the backoff ladder, while it answers ErrUnitWaits. ctx is the
// reader's, which no request's end cuts, so each look has a bound of its own; one it cut is
// looked again at the next turn.
func AwaitLog(ctx context.Context, follow func(ctx context.Context) (*LogReader, error)) (*LogReader, error) {
	return awaitLog(ctx, recordAttemptTimeout, follow)
}

func awaitLog(ctx context.Context, bound time.Duration, follow func(ctx context.Context) (*LogReader, error)) (*LogReader, error) {
	for rung := 1; ; rung++ {
		looking, cancel := context.WithTimeout(ctx, bound)
		reader, err := follow(looking)
		cut := err != nil && errors.Is(looking.Err(), context.DeadlineExceeded) && ctx.Err() == nil
		cancel()
		if !cut && !errors.Is(err, ErrUnitWaits) {
			return reader, err
		}
		if err := sleep(ctx, min(retryBackoff(rung), readerLook)); err != nil {
			return nil, err
		}
	}
}

// Follow starts reading a run's log; model.ErrNotFound for an unknown run, model.ErrFilesPruned
// for a run whose log housekeeping took (B75). A units run's log is read as far as the record
// counts it (B128).
func (s *LogService) Follow(ctx context.Context, run uuid.UUID) (*LogReader, error) {
	wideevent.FromContext(ctx).UUID("run.id", run)
	reader, current, err := s.follow(ctx, run, run, 1)
	if err != nil {
		return nil, err
	}
	reader.ending = reader.runEnding
	switch {
	case current.AnsweredFrom != nil:
		reader.answer = []byte(current.AnswerLine())
	case current.IsUnits():
		reader.wait = reader.waitJournal
	case current.State.Ended():
		if err := s.takeUp(ctx, reader, *current); err != nil {
			return nil, errors.Join(err, reader.Close())
		}
		if s.logOwed != nil && s.logOwed(run) {
			break
		}
		// A log an agent still owes is not ended here: the dispatcher ends it (B89). Ending it would
		// complete it, for this reader and for a split run's merge, before its first byte.
		unbegun, err := s.unbegun(*current)
		if err != nil {
			return nil, errors.Join(err, reader.Close())
		}
		if unbegun { // its merge writes what it begins with, then ends it (B163)
			s.settleSplit(run)
			break
		}
		s.logs.End(run)
	}
	return reader, nil
}

// unbegun says whether the ended run is a split run whose log has nothing yet.
func (s *LogService) unbegun(run model.Run) (bool, error) {
	if s.settleSplit == nil || !run.Split() {
		return false, nil
	}
	size, err := s.logs.FileSize(run.ID, 1)
	return size == 0, err
}

// takeUp has an ended run's log, short here, made whole before it is read on a server with
// standbys: an agent's is claimed, a split run's own is taken from another server (design B163).
func (s *LogService) takeUp(ctx context.Context, reader *LogReader, run model.Run) error {
	if s.mender == nil {
		return nil
	}
	if log, found := runLogOf(run); found {
		s.mender.Claim(ctx, log)
		return nil
	}
	// A split run without a recorded length is written from the record by its merge, and asked of
	// no other server: an older part placed first would keep the record's beginning out.
	if !run.Split() || run.Stages.LogBytes == nil {
		return nil
	}
	length := *run.Stages.LogBytes
	if _, err := s.mender.Replace(ctx, run.ID, length); err != nil {
		if errors.Is(err, runlog.ErrPruned) {
			return fmt.Errorf("the log of run %s: %w", run.ID, model.ErrFilesPruning)
		}
		return err
	}
	// followed anew, also where another reader replaced it meanwhile: that reads the file's size
	follower, err := s.logs.Follow(run.ID)
	if err != nil {
		return err
	}
	old := reader.Follower
	reader.Follower = follower
	return old.Close()
}

// follow starts reading one generation of the log stored under log, the run's own id or an
// assignment's, and answers the run. The reader follows before the run is read, so an end between
// the two is not missed, and so is a prune: housekeeping marks the run before it removes the log,
// so a log found missing here belongs to a run this read sees marked.
func (s *LogService) follow(ctx context.Context, run, log uuid.UUID, generation int64) (*LogReader, *model.Run, error) {
	var parent uuid.UUID
	if log != run { // an assignment's log goes with its run's files (B75)
		parent = run
	}
	follower, err := s.logs.FollowUnder(log, generation, parent)
	if errors.Is(err, runlog.ErrPruned) {
		return nil, nil, fmt.Errorf("the log of run %s: %w", run, model.ErrFilesPruning)
	}
	if err != nil {
		return nil, nil, err
	}
	current, err := s.runs.ByID(ctx, run)
	if err != nil {
		return nil, nil, errors.Join(err, follower.Close())
	}
	if current.FilesPrunedAt != nil {
		return nil, nil, errors.Join(fmt.Errorf("the log of run %s: %w", run, model.ErrFilesPruned), follower.Close())
	}
	s.readers.Inc()
	return &LogReader{Follower: follower, run: run, log: log, service: s}, current, nil
}

// Wait blocks until the log holds more than offset bytes, or is complete, and answers its size
// (runlog.Follower.Wait). ErrTakenBack for a unit's log that will not be whole. A run that ends
// without a log of its own is read once more: answered from the record, its log is the answer's
// line.
func (r *LogReader) Wait(ctx context.Context, offset int64) (int64, bool, error) {
	if r.answer != nil {
		return int64(len(r.answer)), true, nil
	}
	wait := r.wait
	if wait == nil {
		wait = r.Follower.Wait
	}
	size, complete, err := wait(ctx, offset)
	if err == nil && complete && r.service.mender != nil {
		err = r.measure(ctx, size)
	}
	if err != nil || !complete || size > 0 || r.Kind != "" {
		return size, complete, err
	}
	current, err := r.service.read(ctx, r.run)
	if err != nil {
		return 0, false, err
	}
	if current.AnsweredFrom != nil {
		r.answer = []byte(current.AnswerLine())
		return int64(len(r.answer)), true, nil
	}
	return size, complete, nil
}

// waitJournal is Wait of a units run's log: the record counts what there is to read, and the log
// is complete once the run ended and nothing more comes into it.
func (r *LogReader) waitJournal(ctx context.Context, offset int64) (int64, bool, error) {
	replace := r.service.mender != nil
	for {
		// looked at first, so what the record counts after its read wakes the wait
		look, err := r.service.logs.Look(r.run, 1, uuid.Nil)
		if err != nil {
			return 0, false, err
		}
		size, complete, err := r.journalSize(ctx, &replace)
		if err != nil {
			return 0, false, err
		}
		if size > offset || complete {
			return size, complete, nil
		}
		if err := awaitChange(ctx, look.Changed, nil); err != nil {
			return size, false, err
		}
	}
}

// journalSize is how much of a units run's log can be read now and whether that is all of it.
// replace is cleared once the ended run's log was asked of another server.
func (r *LogReader) journalSize(ctx context.Context, replace *bool) (int64, bool, error) {
	journal, err := awaitRead(ctx, r.service, func(ctx context.Context) (*model.UnitJournal, error) {
		return r.service.runs.UnitJournal(ctx, r.run)
	})
	if err != nil {
		return 0, false, err
	}
	complete := journal.FilesPruned || journal.RunState.Ended() && !journal.Owed
	switch {
	case journal.FilesPruned:
		return journal.Length, complete, nil
	case r.service.mender != nil && complete && *replace:
		*replace = false
		return r.replacedJournal(ctx, journal.Length)
	}
	return r.heldJournal(journal.Length, complete)
}

// replacedJournal is heldJournal of an ended run's log after its file was taken from another
// server where that one has more of it.
func (r *LogReader) replacedJournal(ctx context.Context, length int64) (int64, bool, error) {
	if _, err := r.service.mender.Replace(ctx, r.run, length); err != nil {
		return 0, false, err
	}
	return r.heldJournal(length, true)
}

// heldJournal is how much of the length the record counts of a units run's log can be read from
// its file, with and without standbys: nothing while the file is shorter, one written anew after a
// takeover or a lost disk, and what there is once the log is complete (design B163). It costs a
// wait one stat.
func (r *LogReader) heldJournal(length int64, complete bool) (int64, bool, error) {
	look, err := r.service.logs.Look(r.run, 1, uuid.Nil)
	if err != nil {
		return 0, false, err
	}
	here, err := r.service.logs.FileSize(r.run, 1)
	if err != nil {
		return 0, false, err
	}
	switch {
	case here >= length:
		return length, complete, nil
	case complete && look.Claimed: // somebody writes it anew
		return 0, false, nil
	case complete:
		r.short = &shortfall{length: length, size: here}
		return here, true, nil
	}
	return 0, false, nil
}

// shortfall is what a complete log of size bytes may lack.
type shortfall struct {
	length, size int64
	// lost is a log given up with its agent, of which the record has no length.
	lost bool
}

// agentStopped is what a reader is told of a log whose agent was given up: there is no length to
// count against.
const agentStopped = "\n[builder] the agent did not finish this run: the end of its log may be missing\n"

// measure holds a complete log of size bytes against what the record says of it. A units run's is
// measured by its journal.
func (r *LogReader) measure(ctx context.Context, size int64) error {
	if r.answer != nil {
		return nil
	}
	var length *int64
	var lost bool
	if r.Kind != "" {
		assignment, err := r.assignment(ctx)
		if err != nil || assignment.Fence != r.generation {
			return err
		}
		length, lost = assignment.LogBytes, lostItsLog(assignment.State, assignment.Outcome.Summary)
	} else {
		run, err := r.service.read(ctx, r.run)
		if err != nil || run.IsUnits() {
			return err
		}
		length, lost = run.Stages.LogBytes, owesNoLogEnd(*run)
	}
	switch {
	case length != nil:
		r.short = &shortfall{length: min(*length, r.service.logs.CopyBound()), size: size}
	case lost:
		r.short = &shortfall{size: size, lost: true}
	}
	return nil
}

// Lacking is the line a reader that stands at offset gets before the end frame of a log this server
// does not have whole, nil for none. It is never part of the log (design B163).
func (r *LogReader) Lacking(offset int64) []byte {
	if r.short == nil {
		return nil
	}
	if missing := r.short.length - max(offset, r.short.size); missing > 0 {
		return fmt.Appendf(nil, "\n[builder] %d bytes of this log are missing here\n", missing)
	}
	if r.short.lost {
		return []byte(agentStopped)
	}
	return nil
}

// PastEndIsEnd says whether an offset past the end of the complete log is answered with its end
// frame: a reader may have read more of it from the former leader (design B163).
func (r *LogReader) PastEndIsEnd() bool { return r.service.mender != nil }

// assignment reads the assignment the log is of, for its reader.
func (r *LogReader) assignment(ctx context.Context) (*model.Assignment, error) {
	return awaitRead(ctx, r.service, func(ctx context.Context) (*model.Assignment, error) { return r.service.runs.AssignmentByID(ctx, r.log) })
}

// claimAttempt claims the log of an execution the record shows ended, and says whether it did.
func (r *LogReader) claimAttempt(ctx context.Context) (bool, error) {
	assignment, err := r.assignment(ctx)
	if err != nil {
		return false, err
	}
	log, ended := assignmentLogOf(*assignment)
	if !ended || assignment.Fence != r.generation {
		return false, nil
	}
	r.service.mender.Claim(ctx, log)
	return true, nil
}

// claimEnded claims the log once the record shows the execution ended, unless claimed says that is
// done; it says whether it is now.
func (r *LogReader) claimEnded(ctx context.Context, standing model.AttemptStanding, claimed bool) (bool, error) {
	if claimed || standing.State == model.AssignmentStateAssigned {
		return claimed, nil
	}
	return r.claimAttempt(ctx)
}

// waitAttempt is Wait of a build's or unit's log, the file of one fence of its assignment: more
// comes while the record says the attempt is under way or somebody claims to write it.
func (r *LogReader) waitAttempt(ctx context.Context, assignment uuid.UUID, offset int64) (int64, bool, error) {
	claimed := r.service.mender == nil
	for {
		look, err := r.service.logs.Look(assignment, r.generation, r.run)
		if err != nil || look.Size > offset {
			return look.Size, false, err
		}
		standing, err := awaitRead(ctx, r.service, func(ctx context.Context) (*model.AttemptStanding, error) {
			return r.service.runs.AttemptStanding(ctx, r.run, assignment)
		})
		if err != nil {
			return 0, false, err
		}
		if r.service.standingRead != nil {
			r.service.standingRead()
		}
		if claimed, err = r.claimEnded(ctx, *standing, claimed); err != nil {
			return 0, false, err
		}
		// after the record: a log nobody claims now, of an attempt the record ended, is final
		now, err := r.service.logs.Look(assignment, r.generation, r.run)
		if err != nil || now.Size > offset {
			return now.Size, false, err
		}
		switch judgeAttempt(*standing, r.generation, now.Claimed) {
		case logTakenBack:
			return now.Size, false, ErrTakenBack
		case logPruned, logComplete:
			ending := attemptEnding(*standing)
			r.ending = func(context.Context) (LogEnding, error) { return ending, nil }
			return now.Size, true, nil
		case logComing, logClaimed:
		}
		// the channels taken before the record was read, so what changed meanwhile wakes; a
		// claim made since has its own
		changed, released := cmp.Or(look.Changed, now.Changed), cmp.Or(look.Released, now.Released)
		if err := awaitChange(ctx, changed, released); err != nil {
			return look.Size, false, err
		}
	}
}

// awaitChange waits for one of the channels, or until the record is to be asked again.
func awaitChange(ctx context.Context, changed, released <-chan struct{}) error {
	timer := time.NewTimer(readerLook)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-changed:
	case <-released:
	case <-timer.C:
	}
	return nil
}

// attemptLog is where an attempt's log stands, judged in the order of its values.
type attemptLog int

const (
	logPruned    attemptLog = iota // the run's files are gone
	logTakenBack                   // another execution's log is, or will be, the attempt's
	logComing                      // the attempt is under way
	logClaimed                     // it ended, and somebody may still write
	logComplete
)

// judgeAttempt says where the log of fence stands, by what the record says and then whether it is
// claimed (B128).
func judgeAttempt(standing model.AttemptStanding, fence int64, claimed bool) attemptLog {
	ended := standing.RunState.Ended()
	switch {
	case standing.FilesPruned:
		return logPruned
	case standing.Fence > fence, standing.Unit == model.UnitQueued && !ended,
		standing.Unit == model.UnitDecided && standing.Source != model.UnitExecuted:
		return logTakenBack
	case standing.State == model.AssignmentStateAssigned && !ended:
		return logComing
	case claimed:
		return logClaimed
	}
	return logComplete
}

// attemptEnding is how an attempt whose log is complete stands, in the words of a run's states.
func attemptEnding(standing model.AttemptStanding) LogEnding {
	ending := LogEnding{Pruned: standing.FilesPruned, TimedOut: standing.Outcome.TimedOut, ExitCode: standing.Outcome.ExitCode}
	switch {
	case standing.Unit != "":
		ending.State, ending.Verdict = unitRunState(standing.Unit), standing.UnitVerdict
		if standing.RunState.Ended() && standing.Unit != model.UnitDecided {
			ending.State = model.RunStateCancelled
		}
	case standing.State == model.AssignmentStateAssigned: // still held in an ended run
		ending.State, ending.Verdict = standing.RunState, standing.RunVerdict
	default:
		ending.State, ending.Verdict = model.RunStateFinished, standing.Outcome.Verdict
	}
	return ending
}

// Generation is the fence whose log is read, 0 for one made from the record.
func (r *LogReader) Generation() int64 { return r.generation }

// ReadAt reads the log's bytes at offset (io.ReaderAt).
func (r *LogReader) ReadAt(data []byte, offset int64) (int, error) {
	if r.answer == nil {
		return r.Follower.ReadAt(data, offset)
	}
	if offset >= int64(len(r.answer)) {
		return 0, io.EOF
	}
	return copy(data, r.answer[offset:]), nil
}

// Ended answers how the run or unit attempt stands of a log Wait reported complete, for its end
// frame.
func (r *LogReader) Ended(ctx context.Context) (LogEnding, error) {
	return r.ending(ctx)
}

// runEnding is Ended of a run's log.
func (r *LogReader) runEnding(ctx context.Context) (LogEnding, error) {
	run, err := r.service.read(ctx, r.run)
	if err != nil {
		return LogEnding{}, err
	}
	return LogEnding{State: run.State, Verdict: run.Verdict, ExitCode: run.ExitCode, TimedOut: run.TimedOut, Pruned: run.FilesPrunedAt != nil}, nil
}

// read reads the run of a complete log for its reader.
func (s *LogService) read(ctx context.Context, run uuid.UUID) (*model.Run, error) {
	return awaitRead(ctx, s, func(ctx context.Context) (*model.Run, error) { return s.runs.ByID(ctx, run) })
}

// awaitRead reads the record for a reader whose socket stays meanwhile: a paused server has a
// run's end only once it leads again (B72, B81), so the read awaits the leader and is tried again
// with backoff until it succeeds, what is read is unknown or the reader goes (ctx).
func awaitRead[T any](ctx context.Context, logs *LogService, read func(ctx context.Context) (T, error)) (T, error) {
	var value T
	_, err := retry(ctx, func() error {
		if err := awaitLeader(ctx, logs.leader); err != nil {
			return err
		}
		attempt, cancel := context.WithTimeout(ctx, recordAttemptTimeout)
		defer cancel()
		var err error
		value, err = read(attempt)
		return err
	}, finalError)
	return value, err
}

// Dropped records that the reader fell behind and was dropped.
func (r *LogReader) Dropped() {
	r.service.dropped.Inc()
}

// Close stops reading; closing twice is harmless.
func (r *LogReader) Close() error {
	r.closing.Do(r.service.readers.Dec)
	return r.Follower.Close()
}
