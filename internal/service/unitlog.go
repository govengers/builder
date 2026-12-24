package service

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/runlog"
)

// UnitLogService writes the log of a units run (design B128), the one place that does: the
// build's log as it arrives, the middle of a long one left out, then, in the order the units end,
// one line per unit and the log of a red or flaky one. The record holds the log's whole state,
// from the run's build or first unit on: how much of the file counts, whether the build's share is
// in, and whether nothing more comes. A writer remembers nothing between two looks, so it may be
// asked any number of times, after a restart, a failure or a panic, and nothing is written twice.
type UnitLogService struct {
	within  boundedBy
	runs    *repository.RunRepository
	units   *repository.RunUnitRepository
	logs    *runlog.Logs
	emitter wideevent.Emitter
	mender  *LogMender
	workers runWorkers
	// copying, nil outside tests, is called as the build's log is about to be followed.
	copying func()
	// listing is the one worker that asks for every owed log, under the server's context and on
	// goroutines spawn starts, as Relist gave them.
	listing runWorkers
	mutex   sync.Mutex
	serving context.Context //nolint:containedctx // the listed logs' workers outlive the look that lists them
	spawn   func(work func())
}

// UnitLogServiceOptions are the dependencies of a UnitLogService; all are required but
// Leadership, nil for a server that always leads.
type UnitLogServiceOptions struct {
	RunRepository     *repository.RunRepository
	RunUnitRepository *repository.RunUnitRepository
	Logs              *runlog.Logs
	Emitter           wideevent.Emitter
	Leadership        Leadership
	// Mender makes a build's or unit's log whole before it goes into the run's (design B163).
	Mender *LogMender
	// WithTimeout is context.WithTimeout but in a test.
	WithTimeout boundedBy
}

// NewUnitLogService fails without a dependency.
func NewUnitLogService(options *UnitLogServiceOptions) (*UnitLogService, error) {
	if options == nil || options.RunRepository == nil || options.RunUnitRepository == nil || options.Logs == nil || options.Emitter == nil {
		return nil, errors.New("unit log service: RunRepository, RunUnitRepository, Logs and Emitter are required")
	}
	service := &UnitLogService{
		runs: options.RunRepository, units: options.RunUnitRepository, logs: options.Logs, emitter: options.Emitter, mender: options.Mender,
		within: boundedByDefault(options.WithTimeout),
	}
	service.workers = runWorkers{emitter: options.Emitter, leader: options.Leadership, event: "run.unit_log", settle: service.Settle}
	service.listing = runWorkers{emitter: options.Emitter, leader: options.Leadership, event: "run.unit_log_list", settle: service.listOwed}
	return service, nil
}

// Submit asks for the run's log to be brought up to the record, on a goroutine spawn starts.
func (s *UnitLogService) Submit(ctx context.Context, run uuid.UUID, spawn func(work func())) {
	s.workers.submit(ctx, run, spawn)
}

// Relist asks for every log the record owes, on goroutines spawn starts: as the server begins to
// lead, after a resume and after a resynchronisation. A signal is not lost inside a process, so
// only what happened outside this leading period can have been missed. A listing the record does
// not give is tried again until it does, or ctx ends.
func (s *UnitLogService) Relist(ctx context.Context, spawn func(work func())) {
	s.mutex.Lock()
	s.serving, s.spawn = ctx, spawn
	s.mutex.Unlock()
	s.listing.submit(ctx, uuid.Nil, spawn)
}

// listOwed asks for every owed log.
func (s *UnitLogService) listOwed(ctx context.Context, _ uuid.UUID) error {
	owed, err := s.units.LogsOwedEachPageWithin(ctx, s.reading)
	if err != nil {
		return err
	}
	s.mutex.Lock()
	serving, spawn := s.serving, s.spawn
	s.mutex.Unlock()
	for _, run := range owed {
		s.Submit(serving, run, spawn) // not ctx: that ends with this look
	}
	return nil
}

// step is one read of the record, or one write to it, within a bound of its own: never one over a
// loop, so a slow database gets through a log of any size.
func (s *UnitLogService) step(ctx context.Context, call func(ctx context.Context) error) error {
	ctx, cancel := s.within(ctx, recordAttemptTimeout)
	defer cancel()
	return cutBy(ctx, call(ctx))
}

// reading is ctx within the bound of one page of a read.
func (s *UnitLogService) reading(ctx context.Context) (context.Context, context.CancelFunc) {
	return s.within(ctx, recordAttemptTimeout)
}

// Pending are the runs whose log the server still owes.
func (s *UnitLogService) Pending(ctx context.Context) ([]uuid.UUID, error) {
	return s.units.LogsOwed(ctx)
}

// Settle looks once at what the record and the file say and writes what the units run's log
// lacks of it; it settles the log once the record says nothing more comes. Until then it answers a
// pendingError: the log is owed, its readers wait while it is (LogService). Signals only make the
// next look come sooner; none is needed.
func (s *UnitLogService) Settle(ctx context.Context, id uuid.UUID) (err error) {
	var journal *model.UnitJournal
	err = s.step(ctx, func(ctx context.Context) (err error) {
		journal, err = s.runs.UnitJournal(ctx, id)
		return err
	})
	if errors.Is(err, model.ErrNotFound) || err == nil && !journal.Owed {
		return nil // no row or settled: no debt, and no file is opened for it
	}
	if err != nil {
		return err
	}
	if journal.FilesPruned { // the log is gone with the run's files
		return s.settle(ctx, id)
	}
	if journal.Build == nil && !journal.RunState.Ended() {
		return &pendingError{} // no unit is decided before the build
	}
	if err := s.rebuild(ctx, id, journal); err != nil {
		return err
	}
	if err := s.write(ctx, id, journal); err != nil {
		return err
	}
	return s.settle(ctx, id) // only over a file that closed well
}

// write appends to the units run's log what it lacks of what the record says, and closes it.
func (s *UnitLogService) write(ctx context.Context, id uuid.UUID, journal *model.UnitJournal) (err error) {
	file, err := s.logs.Journal(id)
	if err != nil {
		return err // an announced prune too: the record says whether it happened
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	writing := &unitLog{service: s, run: id, file: file, length: journal.Length, buildDone: journal.BuildDone}
	if file.Size() == 0 && writing.length > 0 {
		return &pendingError{} // who wrote it anew meanwhile left none: the next look does
	}
	if err := writing.resume(ctx); err != nil {
		return err
	}
	if !writing.buildDone {
		if err := writing.appendBuild(ctx, journal); err != nil {
			return err
		}
	}
	if err := writing.appendUnits(ctx); err != nil {
		return err
	}
	return file.Sync() // a log is never ended over bytes no sync vouched for
}

// ended claims an ended execution's log and says the length the record has of it, 0 where none
// is; a pendingError while it is claimed and shorter than that (design B163). Nothing of one the
// record still holds assigned, and nothing without standbys.
func (s *UnitLogService) ended(ctx context.Context, assignment uuid.UUID, fence int64) (want int64, err error) {
	if s.mender == nil {
		return 0, nil
	}
	current, err := s.assignment(ctx, assignment)
	if err != nil || current.Fence != fence {
		return 0, err
	}
	return s.claimed(ctx, *current)
}

func (s *UnitLogService) assignment(ctx context.Context, id uuid.UUID) (assignment *model.Assignment, err error) {
	err = s.step(ctx, func(ctx context.Context) (err error) {
		assignment, err = s.runs.AssignmentByID(ctx, id)
		return err
	})
	return assignment, err
}

// commit counts what the log got in the record.
func (s *UnitLogService) commit(ctx context.Context, commit model.UnitLogCommit) error {
	return s.step(ctx, func(ctx context.Context) error { return s.units.CommitLog(ctx, commit) })
}

// claimed is ended of an execution as it was read.
func (s *UnitLogService) claimed(ctx context.Context, execution model.Assignment) (want int64, err error) {
	log, found := assignmentLogOf(execution)
	if s.mender == nil || !found {
		return 0, nil
	}
	s.mender.Claim(ctx, log)
	state, err := s.mender.Owed(log)
	if err != nil {
		return 0, err
	}
	if state.waiting {
		return state.want, &pendingError{wake: wakeOn(state.changed, state.released)}
	}
	return state.want, nil
}

// claimUnits claims the logs the units' entries will take, and others, all at once.
func (s *UnitLogService) claimUnits(ctx context.Context, units []model.RunUnitView, others ...OwedLog) {
	if s.mender == nil {
		return
	}
	logs := others
	for _, unit := range units {
		red := unit.Decision.Outcome == model.VerdictRed || unit.Decision.Notice == model.UnitFlaky
		if !red || unit.Decision.Log != "" || unit.Execution == nil {
			continue
		}
		if log, found := assignmentLogOf(*unit.Execution); found {
			logs = append(logs, log)
		}
	}
	s.mender.Claim(ctx, logs...)
}

// settle ends the run's log if the record says nothing more comes, and only then wakes its
// readers.
func (s *UnitLogService) settle(ctx context.Context, id uuid.UUID) error {
	var settled bool
	err := s.step(ctx, func(ctx context.Context) (err error) {
		settled, err = s.units.SettleLog(ctx, id)
		return err
	})
	if err != nil {
		return err
	}
	if !settled {
		return &pendingError{}
	}
	s.logs.Wake(id)
	return nil
}

// unitLog is one look's writing of a run's log: what the record counts of the file, and the file.
type unitLog struct {
	service   *UnitLogService
	run       uuid.UUID
	file      *runlog.Journal
	length    int64
	buildDone bool
}

// rebuild writes anew a log whose file is gone, as that of a server that took over without it: the
// build's share and the lines of the units the record counts in it. One that comes out shorter than
// the record counts is filled up to it, a longer one is counted anew, so that offsets a reader
// holds stay valid as far as the parts' own logs are whole. It comes into its place whole
// (runlog.Logs.Place). A longer one is counted before it takes its place: whoever finds a file
// cuts it to what the record counts, and no file at all is written anew and filled up to it. No
// reader is promised more than the file holds meanwhile. journal is brought to what the record
// counts.
func (s *UnitLogService) rebuild(ctx context.Context, id uuid.UUID, journal *model.UnitJournal) error {
	if size, err := s.logs.FileSize(id, 1); err != nil || size > 0 || journal.Length == 0 {
		return err
	}
	writing := &unitLog{service: s, run: id, length: journal.Length, buildDone: journal.BuildDone}
	_, err := s.logs.Place(ctx, id, func(put func([]byte) error) error {
		content, err := writing.anew(ctx, journal)
		if err != nil {
			return err
		}
		if err := put(content); err != nil {
			return err
		}
		written := int64(len(content))
		if written <= journal.Length {
			return nil
		}
		if err := s.commit(ctx, model.UnitLogCommit{Run: id, Counted: journal.Length, Length: written, BuildDone: journal.BuildDone}); err != nil {
			return err
		}
		journal.Length = written
		return nil
	})
	return err
}

// anew is the whole of a log written anew, filled up to what the record counts.
func (w *unitLog) anew(ctx context.Context, journal *model.UnitJournal) ([]byte, error) {
	logged, err := w.claimRebuild(ctx, journal)
	if err != nil {
		return nil, err
	}
	content, err := w.share(ctx, journal)
	if err != nil {
		return nil, err
	}
	for _, unit := range logged {
		entry, err := w.service.entry(ctx, unit, w.service.logs.Room(int64(len(content))))
		if err != nil {
			return nil, err
		}
		content = append(content, entry...)
	}
	lost := w.length - int64(len(content))
	if lost <= 0 {
		return content, nil
	}
	if err := w.counted(ctx); err != nil {
		return nil, err
	}
	w.sayLost(lost)
	return runlog.Filled(content, w.lostNote(lost), w.length), nil
}

// claimRebuild reads the units whose lines the record counts and claims every log the writing anew
// will take, the build's and theirs, before the first line is made: none of them waits for another
// to be claimed while the server that has it may still forget it.
func (w *unitLog) claimRebuild(ctx context.Context, journal *model.UnitJournal) (logged []model.RunUnitView, err error) {
	for w.buildDone {
		var page []model.RunUnitView
		err := w.service.step(ctx, func(ctx context.Context) (err error) {
			page, err = w.service.units.Logged(ctx, w.run, len(logged))
			return err
		})
		if err != nil {
			return nil, err
		}
		if len(page) == 0 {
			break
		}
		logged = append(logged, page...)
	}
	var build []OwedLog
	if w.service.mender != nil && journal.Build != nil {
		current, err := w.service.assignment(ctx, journal.Build.ID)
		if err != nil {
			return nil, err
		}
		if log, found := assignmentLogOf(*current); found && current.Fence == journal.Build.Fence {
			build = append(build, log)
		}
	}
	w.service.claimUnits(ctx, logged, build...)
	return logged, nil
}

// share is the build's part of the log: its head and tail once the record counts them in, else as
// far as the record counts, for which it waits until the build's log has as many bytes again.
func (w *unitLog) share(ctx context.Context, journal *model.UnitJournal) (share []byte, err error) {
	build := journal.Build
	if build == nil {
		return nil, nil
	}
	want, owed := w.service.ended(ctx, build.ID, build.Fence)
	if owed != nil && !isPending(owed) {
		return nil, owed
	}
	follower, err := w.service.logs.FollowUnder(build.ID, build.Fence, w.run)
	if err != nil {
		return nil, fmt.Errorf("copy the log of build %s: %w", build.ID, err)
	}
	defer func() { err = errors.Join(err, follower.Close()) }()
	look, err := w.service.logs.Look(build.ID, build.Fence, w.run)
	if err != nil {
		return nil, fmt.Errorf("copy the log of build %s: %w", build.ID, err)
	}
	head := min(look.Size, buildHeadBytes)
	// an ended build's share waits as long as its log is owed
	if owed != nil && (w.buildDone || look.Size < w.length) {
		return nil, owed
	}
	if !w.buildDone {
		head = min(w.length, look.Size)
	}
	if w.growing(journal, look) {
		return nil, &pendingError{wake: wakeOn(look.Changed, look.Released)}
	}
	share = make([]byte, head)
	if _, err := follower.ReadAt(share, 0); err != nil && head > 0 {
		return nil, fmt.Errorf("copy the log of build %s: %w", build.ID, err)
	}
	if !w.buildDone {
		return share, nil
	}
	rest, err := w.buildRest(follower, build, head, look.Size, max(want-look.Size, 0))
	if err != nil {
		return nil, fmt.Errorf("copy the log of build %s: %w", build.ID, err)
	}
	return append(share, rest...), nil
}

// growing says whether the build's log, as far as the share takes it, can still grow: the running
// build's up to what was counted of it, an ended one's while somebody writes it.
func (w *unitLog) growing(journal *model.UnitJournal, look runlog.Look) bool {
	build := journal.Build
	if w.buildDone {
		return look.Claimed
	}
	return look.Size < w.length && (look.Claimed || build.State == model.AssignmentStateAssigned && !journal.RunState.Ended())
}

// isPending says whether the error is that something is still to come.
func isPending(err error) bool {
	_, pending := errors.AsType[*pendingError](err)
	return pending
}

// wakeOn waits for a log's growth or the release of its claim.
func wakeOn(grown, released <-chan struct{}) func(context.Context) {
	return func(ctx context.Context) {
		select {
		case <-grown:
		case <-released:
		case <-ctx.Done():
		}
	}
}

// resume brings the file to what the record counts. What lies past it was never shown and is
// cut. A file that lost counted bytes is filled up to it, so that offsets and lines stay (B128).
func (w *unitLog) resume(ctx context.Context) error {
	if w.file.Size() == w.length {
		return nil
	}
	if err := w.counted(ctx); err != nil {
		return err
	}
	lost := w.length - w.file.Size()
	if lost < 0 {
		return w.file.Truncate(w.length)
	}
	if err := w.file.Fill(w.lostNote(lost), w.length); err != nil { // the worker says it, at its own rate
		return fmt.Errorf("the run's log lost %d bytes, not filled: %w", lost, err)
	}
	w.sayLost(lost)
	return nil
}

// counted says nil once no commit still under way counts the log otherwise than this look read;
// else it is pending: the commit landed, and the next look goes by it.
func (w *unitLog) counted(ctx context.Context) error {
	var counted int64
	err := w.service.step(ctx, func(ctx context.Context) (err error) {
		counted, err = w.service.units.CountedLog(ctx, w.run)
		return err
	})
	if err == nil && counted != w.length {
		err = &pendingError{}
	}
	return err
}

// lostNote is the line a log that lost counted bytes is filled with.
func (w *unitLog) lostNote(lost int64) string {
	return fmt.Sprintf("\n[builder] %d bytes of this log were lost here; the build's and each unit's log is whole: builder log %s --build, --unit <unit>\n", lost, w.run)
}

// sayLost reports that the run's log lost bytes.
func (w *unitLog) sayLost(lost int64) {
	we := wideevent.Begin(w.service.emitter, "run.unit_log")
	we.UUID("run.id", w.run).Int64("log.lost_bytes", lost).Failure(errors.New("the run's log lost bytes"))
	we.Emit()
}

// append writes data at the log's end, then has the record count it, with the lines it holds, and
// only then shows it to the readers.
func (w *unitLog) append(ctx context.Context, data []byte, buildDone bool, lines []model.RunUnitView) error {
	if err := w.file.Append(data); err != nil {
		return err
	}
	if err := w.service.commit(ctx, model.UnitLogCommit{Run: w.run, Counted: w.length, Length: w.length + int64(len(data)), BuildDone: buildDone, Lines: lines}); err != nil {
		return err
	}
	w.length, w.buildDone = w.length+int64(len(data)), buildDone
	w.service.logs.Wake(w.run)
	return nil
}

// The build's share of its run's log (B128): its head as it arrives and its tail once it is
// complete, so the units' lines and the first failure always fit behind it at once.
const (
	buildHeadBytes = 1 << 20
	buildTailBytes = 256 << 10
)

// appendBuild appends what the log lacks of the build's: its head as far as it has arrived, and
// once no more of it comes, its tail. Until the build's share is in, the log's length is how far
// into the build's log it is. A pendingError until then, woken by the build log's growth and by
// the release of its claim.
func (w *unitLog) appendBuild(ctx context.Context, journal *model.UnitJournal) (err error) {
	build := journal.Build
	if build == nil {
		return w.append(ctx, nil, true, nil) // the run ended before it had one
	}
	if w.service.copying != nil {
		w.service.copying()
	}
	want, owed := w.service.ended(ctx, build.ID, build.Fence)
	if owed != nil && !isPending(owed) {
		return owed
	}
	// The record was read first: a log nobody claims now, of a build that no longer writes by that
	// read, has its final size.
	follower, err := w.service.logs.FollowUnder(build.ID, build.Fence, w.run)
	if err != nil {
		return fmt.Errorf("copy the log of build %s: %w", build.ID, err)
	}
	defer func() { err = errors.Join(err, follower.Close()) }()
	look, err := w.service.logs.Look(build.ID, build.Fence, w.run)
	if err != nil {
		return fmt.Errorf("copy the log of build %s: %w", build.ID, err)
	}
	complete := !look.Claimed && (build.State != model.AssignmentStateAssigned || journal.RunState.Ended())
	chunk := make([]byte, frameChunk)
	for w.length < min(look.Size, buildHeadBytes) {
		read, err := follower.ReadAt(chunk[:min(int64(len(chunk)), look.Size-w.length, buildHeadBytes-w.length)], w.length)
		if err != nil {
			return fmt.Errorf("copy the log of build %s: %w", build.ID, err)
		}
		if err := w.append(ctx, chunk[:read], false, nil); err != nil {
			return err
		}
	}
	if owed != nil {
		return owed // its end is still coming
	}
	if !complete {
		grown, released := look.Changed, look.Released
		if w.length >= buildHeadBytes {
			grown = nil // only its end matters now
		}
		return &pendingError{wake: wakeOn(grown, released)}
	}
	rest, err := w.buildRest(follower, build, w.length, look.Size, max(want-look.Size, 0))
	if err != nil {
		return fmt.Errorf("copy the log of build %s: %w", build.ID, err)
	}
	return w.append(ctx, rest, true, nil)
}

// buildRest is what follows the head bytes of a build's log that is over, of size bytes and missing
// more: its tail, what is missing, and its steps. Writing the log and writing it anew render it
// here alike.
func (w *unitLog) buildRest(follower *runlog.Follower, build *model.BuildLogSource, head, size, missing int64) ([]byte, error) {
	rest, err := w.buildTail(follower, head, size)
	if err != nil {
		return nil, err
	}
	said := build.Stages.BuildSummary()
	if missing == 0 && said == "" {
		return rest, nil
	}
	if size > 0 { // on lines of their own, also where the log ends within one
		last := make([]byte, 1)
		if _, err := follower.ReadAt(last, size-1); err != nil {
			return nil, err
		}
		if last[0] != '\n' {
			rest = append(rest, '\n')
		}
	}
	if missing > 0 {
		rest = fmt.Appendf(rest, "[builder] %d bytes of the build's log are missing here\n", missing)
	}
	if said != "" {
		rest = fmt.Appendf(rest, "[builder] build steps: %s\n", said)
	}
	return rest, nil
}

// buildTail is what follows the head bytes of a complete build's log of size bytes: its last bytes,
// after the line that says what was left out between.
func (w *unitLog) buildTail(follower *runlog.Follower, head, size int64) ([]byte, error) {
	if size <= head {
		return nil, nil
	}
	from := max(head, size-buildTailBytes)
	var tail []byte
	if from > head {
		tail = fmt.Appendf(nil, "\n[builder] %d bytes of the build's log were cut here; read it whole: builder log %s --build\n", from-head, w.run)
	}
	rest := make([]byte, size-from)
	if _, err := follower.ReadAt(rest, from); err != nil {
		return nil, err
	}
	return append(tail, rest...), nil
}

// frameChunk is how much of the build's log is copied at once.
const frameChunk = 32 << 10

// appendUnits appends the lines the run's log lacks, a page of them at once.
func (w *unitLog) appendUnits(ctx context.Context) error {
	for {
		var pending []model.RunUnitView
		err := w.service.step(ctx, func(ctx context.Context) (err error) {
			pending, err = w.service.units.Unlogged(ctx, w.run)
			return err
		})
		if err != nil || len(pending) == 0 {
			return err
		}
		w.service.claimUnits(ctx, pending)
		var page []byte
		for _, unit := range pending {
			entry, err := w.service.entry(ctx, unit, w.file.Room()-int64(len(page)))
			if err != nil {
				return err
			}
			page = append(page, entry...)
		}
		if err := w.append(ctx, page, true, pending); err != nil {
			return err
		}
	}
}

// unitTailBytes is what of a unit's log that does not fit whole the run's log still takes.
const unitTailBytes = 256 << 10

// entry is a decided unit's part of the run's log: its line, and the log of a red or flaky one as
// far as the server has it, which is never waited for. A log goes in whole if it fits the room the
// run's log has left (B71), else its end if that fits, else the line says it is not there.
func (s *UnitLogService) entry(ctx context.Context, unit model.RunUnitView, room int64) ([]byte, error) {
	decision := unit.Decision
	if decision.Outcome != model.VerdictRed && decision.Notice != model.UnitFlaky {
		return []byte(unitLine(unit, "") + "\n"), nil
	}
	log, missing := []byte(decision.Log), ""
	if decision.Log == "" && unit.Execution != nil {
		var err error
		if log, err = s.wholeUnitLog(ctx, unit.Run, *unit.Execution); err != nil {
			return nil, err
		}
		switch reported := unit.Execution.LogBytes; {
		case reported != nil && int64(len(log)) < *reported:
			missing = fmt.Sprintf("its log is cut at %d of %d bytes", len(log), *reported)
		case len(log) == 0:
			missing = "it has no log"
		}
	}
	entry := unitEntry(unit, missing, log)
	if int64(len(entry)) <= room {
		return entry, nil
	}
	if len(log) > unitTailBytes {
		cut := fmt.Sprintf("only the last %d bytes of its log are here", unitTailBytes)
		if entry = unitEntry(unit, cut, log[len(log)-unitTailBytes:]); int64(len(entry)) <= room {
			return entry, nil
		}
	}
	return unitEntry(unit, "its log does not fit into the run's", nil), nil
}

// unitEntry is the unit's line and its log, ended by a newline.
func unitEntry(unit model.RunUnitView, missing string, log []byte) []byte {
	entry := append([]byte(unitLine(unit, missing)+"\n"), log...)
	if entry[len(entry)-1] != '\n' {
		entry = append(entry, '\n')
	}
	return entry
}

// unitLog is what the server has of an assignment's log, empty without one.
func (s *UnitLogService) unitLog(run, assignment uuid.UUID, fence int64) (log []byte, err error) {
	follower, err := s.logs.FollowUnder(assignment, fence, run)
	if err != nil {
		return nil, fmt.Errorf("read the log of assignment %s: %w", assignment, err)
	}
	defer func() { err = errors.Join(err, follower.Close()) }()
	size, _, err := follower.State()
	if err != nil {
		return nil, fmt.Errorf("read the log of assignment %s: %w", assignment, err)
	}
	if size == 0 {
		return nil, nil
	}
	log = make([]byte, size)
	if _, err := follower.ReadAt(log, 0); err != nil {
		return nil, fmt.Errorf("read the log of assignment %s: %w", assignment, err)
	}
	return log, nil
}

// wholeUnitLog is unitLog of the assignment that decided the unit, once it is owed no more (design
// B163).
func (s *UnitLogService) wholeUnitLog(ctx context.Context, run uuid.UUID, execution model.Assignment) ([]byte, error) {
	if _, err := s.claimed(ctx, execution); err != nil {
		return nil, err
	}
	return s.unitLog(run, execution.ID, execution.Fence)
}

// unitLine is the unit's one line: how it ended, what is special about it, its time and agent,
// and for one that is not green the command that shows its log whole.
func unitLine(unit model.RunUnitView, missing string) string {
	decision := unit.Decision
	word := map[model.Verdict]string{model.VerdictGreen: "ok", model.VerdictRed: "FAIL", model.VerdictErrored: "ERRORED"}[decision.Outcome]
	line := []string{"[builder]", word, unit.Unit}
	if decision.Duration != nil {
		line = append(line, fmt.Sprintf("%.1f s", decision.Duration.Round(100*time.Millisecond).Seconds()))
	}
	if unit.AgentName != "" {
		line = append(line, "on "+unit.AgentName)
	}
	var notes []string
	if decision.Source == model.UnitReplayed || decision.Source == model.UnitAttached {
		notes = append(notes, string(decision.Source))
	}
	if unit.Attempt > 1 {
		notes = append(notes, fmt.Sprintf("retried: attempt %d", unit.Attempt))
	}
	if decision.Notice != "" {
		notes = append(notes, strings.ReplaceAll(string(decision.Notice), "-", " "))
	}
	if missing != "" {
		notes = append(notes, missing)
	}
	if len(notes) > 0 {
		line = append(line, "("+strings.Join(notes, ", ")+")")
	}
	if decision.Outcome != model.VerdictGreen {
		line = append(line, fmt.Sprintf("- whole log: builder log %s --unit %s", unit.Run, unit.Unit))
	}
	return strings.Join(line, " ")
}
