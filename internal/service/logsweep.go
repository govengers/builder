package service

import (
	"context"
	"slices"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/runlog"
)

// A leader names every ended log to its standbys once its end is committed (design B166): one
// look at the record each second covers every way a log ends, and needs no call at any of them.
// What it misses, the list at a follower's next connection has.

// logSweepEvery is how long an ended log may wait to be named, and logSweepWindow how long after
// its end it is looked at: the time a new leader takes up short logs for, plus the longest wait
// before a log is over, which is the longest grace of an agent and what a new leader adds to it.
const (
	logSweepEvery  = time.Second
	logSweepMargin = time.Minute
	logSweepWindow = takeoverWindow + protocol.MaximumStandbyGraceSeconds*time.Second + formerLeaderReach
)

// LogSweep is what a sweep needs; all fields are required.
type LogSweep struct {
	// Ended answers the logs that ended within that long.
	Ended func(ctx context.Context, within time.Duration) ([]model.LogEnd, error)
	// Size is a log's file here, false without one.
	Size func(name string) (int64, bool, error)
	// Named tells the standbys of a log that is whole here.
	Named   func(name string, size int64)
	Emitter wideevent.Emitter
	// WithTimeout is database.BoundContext but in a test.
	WithTimeout boundedBy
}

// sweep is what one leading period knows of the logs that ended within the window: the first
// look reads all of it, every later one only what ended since the look before, and a margin for an
// end committed late; what was not over then is asked by its id until it is. A log named at its
// recorded length is done, any other is looked at here again and again until the window is over.
type sweep struct {
	with   LogSweep
	within boundedBy
	logs   *EndedLogs
	// looked is when the last look that answered began, zero before the first.
	looked     time.Time
	open, done map[string]*sweptLog
}

type sweptLog struct {
	end   model.LogEnd
	until time.Time
	// size is what it was named at, where told says that it was.
	size int64
	told bool
}

// Sweep answers the work of one leading period after another: each begins with nothing known, and
// ends with its context.
func (e *EndedLogs) Sweep(with LogSweep) func(ctx context.Context) error {
	return func(ctx context.Context) error {
		period := &sweep{with: with, within: boundedByDefault(with.WithTimeout), logs: e, open: map[string]*sweptLog{}, done: map[string]*sweptLog{}}
		every := time.NewTicker(logSweepEvery)
		defer every.Stop()
		for {
			select {
			case <-ctx.Done():
				return nil
			case <-every.C:
				period.once(ctx)
			}
		}
	}
}

// once takes up what ended since the look before and names what became whole.
func (s *sweep) once(ctx context.Context) {
	began := time.Now()
	s.look(ctx, began)
	s.lookAgain(ctx)
	for name, log := range s.open {
		switch {
		case began.After(log.until):
			delete(s.open, name)
		case s.name(ctx, name, log):
			delete(s.open, name)
			s.done[name] = log
		}
	}
}

// look reads the logs that ended, and forgets those done that left the window.
func (s *sweep) look(ctx context.Context, began time.Time) {
	within := logSweepWindow
	if !s.looked.IsZero() {
		within = min(within, began.Sub(s.looked)+logSweepMargin)
	}
	ends, err := s.ended(ctx, within)
	if err != nil {
		s.failed(ctx, err)
		return
	}
	s.looked = began
	for _, end := range ends {
		name := runlog.Name(end.ID, end.Generation)
		switch log := s.open[name]; {
		case log != nil:
			log.end = end
		case s.done[name] == nil:
			s.open[name] = &sweptLog{end: end, until: began.Add(logSweepWindow)}
		}
	}
	for name, log := range s.done {
		if began.After(log.until) {
			delete(s.done, name)
		}
	}
}

// ended is one bounded read of the logs that ended.
func (s *sweep) ended(ctx context.Context, within time.Duration) ([]model.LogEnd, error) {
	ctx, cancel := s.within(ctx, recordAttemptTimeout)
	defer cancel()
	return s.with.Ended(ctx, within)
}

// page is one bounded read of how the logs of these runs stand.
func (s *sweep) page(ctx context.Context, runs []uuid.UUID) ([]model.LogEnd, error) {
	ctx, cancel := s.within(ctx, recordAttemptTimeout)
	defer cancel()
	return s.logs.record(ctx, runs)
}

// lookAgain asks how the logs stand that ended and were not over: a units run is over once the
// server owes it nothing, which may be long after its end.
func (s *sweep) lookAgain(ctx context.Context) {
	var owed []uuid.UUID
	for _, log := range s.open {
		if !log.end.Over {
			owed = append(owed, log.end.ID)
		}
	}
	for page := range slices.Chunk(owed, logEndsPage) {
		ends, err := s.page(ctx, page)
		if err != nil {
			s.failed(ctx, err)
			return
		}
		for _, end := range ends {
			if log := s.open[runlog.Name(end.ID, end.Generation)]; log != nil {
				log.end = end
			}
		}
	}
}

// name names one log if it is whole and not named at this size yet, and says whether it is done.
func (s *sweep) name(ctx context.Context, name string, log *sweptLog) (done bool) {
	length, over := s.logs.length(namedLog{name, log.end.ID, log.end.Generation}, log.end)
	if !over {
		return false
	}
	size, there, err := s.with.Size(name)
	if err != nil {
		s.failed(ctx, err)
	}
	if err != nil || !there || size != length || log.told && log.size == size {
		return false
	}
	s.with.Named(name, size)
	log.size, log.told = size, true
	// short of its recorded length it may still grow
	return log.end.Length != nil && size >= min(*log.end.Length, s.logs.logs.CopyBound())
}

func (s *sweep) failed(ctx context.Context, err error) {
	if ctx.Err() != nil {
		return // the period ended
	}
	we := wideevent.Begin(s.with.Emitter, "replica.name_logs")
	we.Failure(err)
	we.Emit()
}
