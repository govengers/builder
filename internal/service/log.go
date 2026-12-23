package service

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/runlog"
)

// LogService serves the log of a run to its readers (B72): from an offset, then live, until the
// run ended and every byte was read. Any API key reads any run's log, as it reads the run.
type LogService struct {
	runs    *RunService
	logs    *runlog.Logs
	leader  Leadership
	readers prometheus.Gauge
	dropped prometheus.Counter
	logOwed func(run uuid.UUID) bool
}

// LogServiceOptions are the dependencies of a LogService; all are required but Leadership, nil for
// a server that always leads.
type LogServiceOptions struct {
	RunService *RunService
	Logs       *runlog.Logs
	Leadership Leadership
	// LogOwed says whether an agent may still send bytes of an ended run's log (Agents.OwesLog);
	// nil where no log is owed.
	LogOwed    func(run uuid.UUID) bool
	Registerer prometheus.Registerer
	Namespace  string
}

// NewLogService fails without a dependency or when its metrics are registered already.
func NewLogService(options *LogServiceOptions) (*LogService, error) {
	if options == nil || options.RunService == nil || options.Logs == nil || options.Registerer == nil {
		return nil, errors.New("log service: RunService, Logs and Registerer are required")
	}
	service := &LogService{
		runs: options.RunService, logs: options.Logs, leader: options.Leadership, logOwed: options.LogOwed,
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

// LogReader follows one run's log; Close it when done. The log of a run answered from the record
// is no file: it is its one line, made from the record (model.Run.AnswerLine, B74), the same
// bytes every time, so offsets hold as in any log (B72).
type LogReader struct {
	*runlog.Follower
	run     uuid.UUID
	service *LogService
	answer  []byte // the answered run's log, once the reader knows the run was answered
	closing sync.Once
}

// Follow starts reading a run's log; model.ErrNotFound for an unknown run, model.ErrFilesPruned
// for a run whose log housekeeping took (B75). The reader follows before the run is read, so an
// end between the two is not missed, and so is a prune: housekeeping marks the run before it
// removes the log, so a log found missing here belongs to a run this read sees marked.
func (s *LogService) Follow(ctx context.Context, run uuid.UUID) (*LogReader, error) {
	wideevent.FromContext(ctx).UUID("run.id", run)
	follower, err := s.logs.Follow(run)
	if errors.Is(err, runlog.ErrPruned) {
		return nil, fmt.Errorf("the log of run %s: %w", run, model.ErrFilesPruning)
	}
	if err != nil {
		return nil, err
	}
	current, err := s.runs.ByID(ctx, run)
	if err != nil {
		return nil, errors.Join(err, follower.Close())
	}
	if current.FilesPrunedAt != nil {
		return nil, errors.Join(fmt.Errorf("the log of run %s: %w", run, model.ErrFilesPruned), follower.Close())
	}
	// A log an agent still owes is not ended here: the dispatcher ends it (B89). Ending it would
	// complete it, for this reader and for a split run's merge, before its first byte.
	ended := current.State == model.RunStateFinished || current.State == model.RunStateCancelled
	if ended && (s.logOwed == nil || !s.logOwed(run)) {
		s.logs.End(run)
	}
	s.readers.Inc()
	reader := &LogReader{Follower: follower, run: run, service: s}
	if current.AnsweredFrom != nil {
		reader.answer = []byte(current.AnswerLine())
	}
	return reader, nil
}

// Wait blocks until the log holds more than offset bytes, or is complete, and answers its size
// (runlog.Follower.Wait). A run that ends without a log of its own is read once more: answered
// from the record, its log is the answer's line.
func (r *LogReader) Wait(ctx context.Context, offset int64) (int64, bool, error) {
	if r.answer != nil {
		return int64(len(r.answer)), true, nil
	}
	size, complete, err := r.Follower.Wait(ctx, offset)
	if err != nil || !complete || size > 0 {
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

// Ended answers the run of a complete log, for its end frame.
func (r *LogReader) Ended(ctx context.Context) (*model.Run, error) {
	return r.service.read(ctx, r.run)
}

// read reads the run of a complete log for its reader, whose socket stays meanwhile: a paused
// server has the run's end only once it leads again (B72, B81), so the read awaits the leader and
// is tried again with backoff until it succeeds, the run is unknown or the reader goes (ctx).
func (s *LogService) read(ctx context.Context, run uuid.UUID) (*model.Run, error) {
	var current *model.Run
	_, err := retry(ctx, func() error {
		if err := awaitLeader(ctx, s.leader); err != nil {
			return err
		}
		attempt, cancel := context.WithTimeout(ctx, recordAttemptTimeout)
		defer cancel()
		var err error
		current, err = s.runs.ByID(attempt, run)
		return err
	}, finalError)
	return current, err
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
