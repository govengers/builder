package service

import (
	"context"
	"errors"
	"fmt"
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
	disabled   bool
	answered   prometheus.Counter
	saved      prometheus.Counter
}

// AnswerServiceOptions are the dependencies of an AnswerService; all are required but Now (nil:
// time.Now). MaximumAge is how old a source may be, so an answer never outlives its evidence;
// ExecutionPolicy is the fingerprint the runs execute under now, the ExecutionService's. Disabled
// answers nothing: under EXECUTION=agent the image digest and the limits a run executes under are
// the agent's, unknown to the server until the agents report them (B74, B83).
type AnswerServiceOptions struct {
	RunService      *RunService
	RunRepository   *repository.RunRepository
	Remote          Remote
	Images          Images
	Logs            *runlog.Logs
	ExecutionPolicy string
	Emitter         wideevent.Emitter
	MaximumAge      time.Duration
	Disabled        bool
	Now             func() time.Time
	Registerer      prometheus.Registerer
	Namespace       string
}

// NewAnswerService fails without a dependency or when its metrics are registered already.
func NewAnswerService(options *AnswerServiceOptions) (*AnswerService, error) {
	if options == nil || options.RunService == nil || options.RunRepository == nil || options.Remote == nil || (!options.Disabled && options.Images == nil) ||
		options.Logs == nil || options.ExecutionPolicy == "" || options.Emitter == nil || options.MaximumAge <= 0 || options.Registerer == nil {
		return nil, errors.New("answer service: the services, repository, Remote, Images (unless Disabled), Logs, ExecutionPolicy, Emitter, Registerer and a positive MaximumAge are required")
	}
	service := &AnswerService{
		runs: options.RunService, records: options.RunRepository, remote: options.Remote, images: options.Images, logs: options.Logs,
		policy:  options.ExecutionPolicy,
		emitter: options.Emitter, maximumAge: options.MaximumAge, now: options.Now, disabled: options.Disabled,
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
// with its own wide event. A failure of the lookup is no answer, never an error of the run. claim
// is asked once, before the move: false (the run was given to the executor meanwhile) leaves the
// run as it is.
func (s *AnswerService) Answer(ctx context.Context, run model.Run, claim func() bool) bool {
	we := wideevent.Begin(s.emitter, "run.answer")
	defer we.Emit()
	we.UUID("run.id", run.ID).String("project.name", run.Project)
	ctx = wideevent.NewContext(ctx, we)
	answered, err := s.answer(ctx, run, claim)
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

func (s *AnswerService) answer(ctx context.Context, run model.Run, claim func() bool) (*model.Run, error) {
	if s.disabled {
		return nil, fmt.Errorf("%w: the agents execute the runs, under a digest and limits not known yet", errNoAnswer)
	}
	if !run.Answerable() {
		return nil, fmt.Errorf("%w: a full recipe or a fresh run", errNoAnswer)
	}
	// Every step's time is recorded before its result is judged: a lookup that ends at a step
	// still says what it spent there.
	timed := stepTimer(ctx)
	_, pending := loadOutcome(s.logs.Directory(run.ID))
	information, err := os.Stat(s.logs.Path(run.ID))
	timed("files")
	if pending {
		// An earlier attempt decided this run and the record has yet to get it (B66): that
		// verdict stands, and the execution records it.
		return nil, fmt.Errorf("%w: an earlier attempt decided the run", errNoAnswer)
	}
	if err == nil && information.Size() > 0 {
		// An earlier attempt began the run's log: an answer would give it a second one, its
		// line for a later reader and the bytes for an earlier one. It executes, and its log
		// goes on (B74).
		return nil, fmt.Errorf("%w: an earlier attempt began the run's log", errNoAnswer)
	} else if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	key, err := s.keyOf(ctx, run, timed)
	if err != nil {
		return nil, err
	}
	now := s.now()
	source, err := s.records.NewestJudgedRun(ctx, key, s.maximumAge)
	timed("record")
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
	_, err = os.Stat(s.logs.Path(source.ID))
	timed("source_log")
	if errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("%w: the log of run %s is gone", errNoAnswer, source.ID)
	} else if err != nil {
		return nil, err
	}
	claimed := claim()
	timed("claim")
	if !claimed {
		return nil, fmt.Errorf("%w: the lookup's deadline gave the run to the executor", errNoAnswer)
	}
	defer timed("finish")
	return s.finish(ctx, run, *source, key, now)
}

// stepTimer answers a function that puts the time since its previous call (or since stepTimer)
// on the lookup's event as answer.time.<step>: the split of the lookup's duration (B99).
func stepTimer(ctx context.Context) func(step string) {
	we := wideevent.FromContext(ctx)
	last := time.Now()
	return func(step string) {
		now := time.Now()
		we.Duration("answer.time."+step, now.Sub(last))
		last = now
	}
}

// keyOf is the run's key (B74): its tree, read from the repository for a run requested with a
// commit; the commit its workspace would sit at; its image's digest as the runtime holds it now;
// and the execution policy.
func (s *AnswerService) keyOf(ctx context.Context, run model.Run, timed func(step string)) (model.AnswerKey, error) {
	tree := run.Tree
	if tree == "" {
		read, err := s.remote.TreeOf(ctx, run.ProjectID, run.Commit)
		timed("tree")
		if errors.Is(err, model.ErrCommitNotFound) {
			return model.AnswerKey{}, fmt.Errorf("%w: the commit is not in the project's repository", errNoAnswer)
		}
		if err != nil {
			return model.AnswerKey{}, err
		}
		tree = read
	}
	// A pushed snapshot's workspace commit is P(T), a function of its tree: its id is computed,
	// no git process on the way to the slot (B99).
	commit, err := run.Commit, error(nil)
	if run.Pushed {
		commit, err = s.remote.SnapshotCommitID(tree)
	}
	timed("commit")
	if err != nil {
		return model.AnswerKey{}, err
	}
	digest, present, err := s.images.LocalImageDigest(ctx, run.Image)
	timed("digest")
	if err != nil {
		return model.AnswerKey{}, err
	}
	if !present {
		return model.AnswerKey{}, fmt.Errorf("%w: the runtime does not hold the image %s", errNoAnswer, run.Image)
	}
	return model.AnswerKey{
		Project: run.ProjectID, Tree: tree, WorkspaceCommit: commit, ImageDigest: digest, ExecutionPolicy: s.policy,
		Command: run.Recipe.Command, Units: run.Recipe.UnitsCanonical(), Kind: run.Recipe.Kind, Timeout: run.Recipe.Timeout,
	}, nil
}

// finish records the answer in one guarded move and ends the run's log followers. The answered
// run has no log file: its log is its one line, served from the record (LogReader, B74), so no
// crash leaves a log to repair and no execution ever shares a log with an answer.
func (s *AnswerService) finish(ctx context.Context, run, source model.Run, key model.AnswerKey, now time.Time) (*model.Run, error) {
	answered, err := s.runs.Answer(ctx, run.ID, Answer{Key: key, Source: source, MaximumAge: s.maximumAge, Now: now})
	if err != nil {
		return nil, err
	}
	s.logs.End(run.ID)
	return answered, nil
}
