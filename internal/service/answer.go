package service

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"time"

	wideevent "github.com/govengers/wide-event-logger"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/runlog"
)

// Images resolve a project's image to the digest the runtime holds for it, locally, never pulled
// (internal/client/docker).
type Images interface {
	LocalImageDigest(ctx context.Context, image string) (digest string, present bool, err error)
}

// AnswerService answers a queued run from the record (design B3, B74): when the newest executed
// run of the same key that the recipe judged is green, finished within MaximumAge, and its log is
// there, the run is finished green at once, without a slot and without a sandbox. Everything else
// is no answer, and the run executes as always.
type AnswerService struct {
	runs       *RunService
	records    *repository.RunRepository
	remote     Remote
	images     Images
	logs       *runlog.Logs
	policy     string
	emitter    wideevent.Emitter
	maximumAge time.Duration
	now        func() time.Time
	answered   prometheus.Counter
	saved      prometheus.Counter
}

// AnswerServiceOptions are the dependencies of an AnswerService; all are required but Now (nil:
// time.Now). MaximumAge is how old a source may be, so an answer never outlives its evidence;
// ExecutionPolicy is the fingerprint the runs execute under now, the ExecutionService's.
type AnswerServiceOptions struct {
	RunService      *RunService
	RunRepository   *repository.RunRepository
	Remote          Remote
	Images          Images
	Logs            *runlog.Logs
	ExecutionPolicy string
	Emitter         wideevent.Emitter
	MaximumAge      time.Duration
	Now             func() time.Time
	Registerer      prometheus.Registerer
	Namespace       string
}

// NewAnswerService fails without a dependency or when its metrics are registered already.
func NewAnswerService(options *AnswerServiceOptions) (*AnswerService, error) {
	if options == nil || options.RunService == nil || options.RunRepository == nil || options.Remote == nil || options.Images == nil ||
		options.Logs == nil || options.ExecutionPolicy == "" || options.Emitter == nil || options.MaximumAge <= 0 || options.Registerer == nil {
		return nil, errors.New("answer service: the services, repository, Remote, Images, Logs, ExecutionPolicy, Emitter, Registerer and a positive MaximumAge are required")
	}
	service := &AnswerService{
		runs: options.RunService, records: options.RunRepository, remote: options.Remote, images: options.Images, logs: options.Logs,
		policy:  options.ExecutionPolicy,
		emitter: options.Emitter, maximumAge: options.MaximumAge, now: options.Now,
		answered: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: options.Namespace, Subsystem: "runs", Name: "answered_total",
			Help: "Runs answered from the record (design B74), against runs_finished_total of the runs executed.",
		}),
		saved: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: options.Namespace, Subsystem: "runs", Name: "saved_seconds_total",
			Help: "Execution time the answers from the record saved: the sum of their source runs' execution times.",
		}),
	}
	if service.now == nil {
		service.now = time.Now
	}
	for _, collector := range []prometheus.Collector{service.answered, service.saved} {
		if err := options.Registerer.Register(collector); err != nil {
			return nil, fmt.Errorf("answer service: register metrics: %w", err)
		}
	}
	return service, nil
}

// errNoAnswer is the reason a run is not answered; the run then executes.
var errNoAnswer = errors.New("no answer from the record")

// Answer answers the queued run from the record if it can and says whether it did: a unit of work
// with its own wide event. A failure of the lookup is no answer, never an error of the run.
func (s *AnswerService) Answer(ctx context.Context, run model.Run) bool {
	we := wideevent.Begin(s.emitter, "run.answer")
	defer we.Emit()
	we.UUID("run.id", run.ID).String("project.name", run.Project)
	ctx = wideevent.NewContext(ctx, we)
	answered, err := s.answer(ctx, run)
	switch {
	case answered != nil:
		we.Bool("answer.found", true).UUID("answer.source", *answered.AnsweredFrom).Int("answer.saved_seconds", *answered.SavedSeconds).Success()
		s.answered.Inc()
		s.saved.Add(float64(*answered.SavedSeconds))
		return true
	case errors.Is(err, errNoAnswer), errors.Is(err, model.ErrConflict):
		we.Bool("answer.found", false).String("answer.reason", err.Error()).Success()
	default:
		// The lookup failed: the run executes, as without an answer.
		we.Bool("answer.found", false).Err("answer.error", err).Bool("degraded", true).Success()
	}
	return false
}

func (s *AnswerService) answer(ctx context.Context, run model.Run) (*model.Run, error) {
	if !run.Answerable() {
		return nil, fmt.Errorf("%w: a full recipe or a fresh run", errNoAnswer)
	}
	if _, pending := loadOutcome(s.logs.Directory(run.ID)); pending {
		// An earlier attempt decided this run and the record has yet to get it (B66): that
		// verdict stands, and the execution records it.
		return nil, fmt.Errorf("%w: an earlier attempt decided the run", errNoAnswer)
	}
	key, err := s.keyOf(ctx, run)
	if err != nil {
		return nil, err
	}
	now := s.now()
	source, err := s.records.NewestJudgedRun(ctx, key, s.maximumAge)
	if errors.Is(err, model.ErrNotFound) {
		return nil, fmt.Errorf("%w: no green run of this key within %s", errNoAnswer, s.maximumAge)
	}
	if err != nil {
		return nil, err
	}
	if source.Verdict != model.VerdictGreen {
		// The newest verdict of the key stands: a red after a green is no flake the record hides.
		return nil, fmt.Errorf("%w: the newest run of this key, %s, was %s", errNoAnswer, source.ID, source.Verdict)
	}
	if _, err := os.Stat(s.logs.Path(source.ID)); errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("%w: the log of run %s is gone", errNoAnswer, source.ID)
	} else if err != nil {
		return nil, err
	}
	return s.finish(ctx, run, *source, key, now)
}

// keyOf is the run's key (B74): its tree, read from the repository for a run requested with a
// commit; the commit its workspace would sit at; its image's digest as the runtime holds it now;
// and the execution policy.
func (s *AnswerService) keyOf(ctx context.Context, run model.Run) (model.AnswerKey, error) {
	tree := run.Tree
	if tree == "" {
		read, err := s.remote.TreeOf(ctx, run.ProjectID, run.Commit)
		if errors.Is(err, model.ErrCommitNotFound) {
			return model.AnswerKey{}, fmt.Errorf("%w: the commit is not in the project's repository", errNoAnswer)
		}
		if err != nil {
			return model.AnswerKey{}, err
		}
		tree = read
	}
	commit, err := workspaceCommitOf(ctx, s.remote, run)
	if err != nil {
		return model.AnswerKey{}, err
	}
	digest, present, err := s.images.LocalImageDigest(ctx, run.Image)
	if err != nil {
		return model.AnswerKey{}, err
	}
	if !present {
		return model.AnswerKey{}, fmt.Errorf("%w: the runtime does not hold the image %s", errNoAnswer, run.Image)
	}
	return model.AnswerKey{
		Project: run.ProjectID, Tree: tree, WorkspaceCommit: commit, ImageDigest: digest, ExecutionPolicy: s.policy,
		Command: run.Recipe.Command, Kind: run.Recipe.Kind, Timeout: run.Recipe.Timeout,
	}, nil
}

// finish records the answer: the log is opened first, so its followers wait for its line, then
// the guarded move, then the line that says where the verdict comes from, and the end. The line
// follows the move, so a run that loses the race never shows it; a server that stops between the
// move and the line leaves the log empty, and LogService writes the line from the record when
// the log is followed (runlog.Logs.Restore).
func (s *AnswerService) finish(ctx context.Context, run, source model.Run, key model.AnswerKey, now time.Time) (*model.Run, error) {
	log, err := s.logs.Create(run.ID)
	if err != nil {
		return nil, err
	}
	answered, err := s.runs.Answer(ctx, run.ID, Answer{Key: key, Source: source, MaximumAge: s.maximumAge, Now: now})
	if err != nil {
		// The run moved on (cancelled, or another path executes it): its log stays as it was.
		return nil, errors.Join(err, log.Close())
	}
	_, writeError := io.WriteString(log, answered.AnswerLine())
	if err := errors.Join(writeError, log.Close()); err != nil {
		wideevent.FromContext(ctx).Err("log.error", err).Bool("degraded", true)
	}
	s.logs.End(run.ID)
	return answered, nil
}
