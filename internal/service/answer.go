package service

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"slices"
	"time"

	wideevent "github.com/govengers/wide-event-logger"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/govengers/builder/internal/blobs"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/runlog"
)

// Images resolve a project's image to the digest the runtime holds for it, locally, never pulled
// (internal/client/docker).
type Images interface {
	LocalImageDigest(ctx context.Context, image string) (digest string, present bool, err error)
}

// Executors answer what a queued run would execute under now, beside its tree and recipe (B74):
// each executor's digest of the run's image and its execution policy. M1's executor is one
// (ServerExecutors); the agents are each connected agent that reported the image (AgentHub, B83).
// No key is no answer: the run executes.
type Executors interface {
	ExecutorKeys(ctx context.Context, run model.Run) ([]ExecutorKey, error)
}

// ServerExecutors are M1's executor as Executors: the digest its runtime holds for the image now
// (one request, never a pull) and the server's execution policy.
type ServerExecutors struct {
	Images Images
	Policy string
}

// ExecutorKeys answers M1's one key, none for an image the runtime does not hold.
func (e ServerExecutors) ExecutorKeys(ctx context.Context, run model.Run) ([]ExecutorKey, error) {
	digest, present, err := e.Images.LocalImageDigest(ctx, run.Image)
	if err != nil {
		return nil, err
	}
	if !present {
		return nil, fmt.Errorf("%w: the runtime does not hold the image %s", errNoAnswer, run.Image)
	}
	return []ExecutorKey{{ImageDigest: digest, ExecutionPolicy: e.Policy}}, nil
}

// AnswerService answers a queued run from the record (design B3, B74): when the newest executed
// run of the same key that the recipe judged is green, finished within MaximumAge, and its log is
// there, the run is finished green at once, without a slot and without a sandbox. Everything else
// is no answer, and the run executes as always.
type AnswerService struct {
	runs       *RunService
	records    *repository.RunRepository
	remote     Remote
	executors  Executors
	logs       *runlog.Logs
	blobs      *blobs.Store
	emitter    wideevent.Emitter
	maximumAge time.Duration
	now        func() time.Time
	answered   prometheus.Counter
	saved      prometheus.Counter
}

// AnswerServiceOptions are the dependencies of an AnswerService; all are required but Now (nil:
// time.Now). MaximumAge is how old a source may be, so an answer never outlives its evidence;
// Executors say what a run would execute under now: M1's executor (ServerExecutors, under the
// ExecutionService's policy) or the agents (the AgentHub, B83).
type AnswerServiceOptions struct {
	RunService    *RunService
	RunRepository *repository.RunRepository
	Remote        Remote
	Executors     Executors
	Logs          *runlog.Logs
	// Blobs are the files between agents; without them a source that has files never answers
	// (B140).
	Blobs      *blobs.Store
	Emitter    wideevent.Emitter
	MaximumAge time.Duration
	Now        func() time.Time
	Registerer prometheus.Registerer
	Namespace  string
}

// NewAnswerService fails without a dependency or when its metrics are registered already.
func NewAnswerService(options *AnswerServiceOptions) (*AnswerService, error) {
	if options == nil || options.RunService == nil || options.RunRepository == nil || options.Remote == nil || options.Executors == nil ||
		options.Logs == nil || options.Emitter == nil || options.MaximumAge <= 0 || options.Registerer == nil {
		return nil, errors.New("answer service: the services, repository, Remote, Executors, Logs, Emitter, Registerer and a positive MaximumAge are required")
	}
	if server, ok := options.Executors.(ServerExecutors); ok && (server.Images == nil || server.Policy == "") {
		return nil, errors.New("answer service: M1's Executors need the Images and the Policy")
	}
	service := &AnswerService{
		runs: options.RunService, records: options.RunRepository, remote: options.Remote, executors: options.Executors, logs: options.Logs, blobs: options.Blobs,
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
	if !run.Answerable() {
		return nil, fmt.Errorf("%w: a full recipe or a fresh run", errNoAnswer)
	}
	if need, unfed := run.Files.Unfed(); unfed {
		return nil, fmt.Errorf("%w: the run is not given the files of %s", errNoAnswer, need)
	}
	if err := s.closingWhole(ctx, run); err != nil {
		return nil, err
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
	keys, err := s.keysOf(ctx, run, timed)
	if err != nil {
		return nil, err
	}
	now := s.now()
	key, source, err := s.sourceOf(ctx, keys, timed)
	if err != nil {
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

// closingWhole answers errNoAnswer for a closing part's run that was not given what the other
// parts ended with (B140): its record says nothing about the run its command describes.
func (s *AnswerService) closingWhole(ctx context.Context, run model.Run) error {
	if run.ParentRun == nil || run.Part != model.ClosingPartName {
		return nil
	}
	parent, err := s.runs.ByID(ctx, *run.ParentRun)
	if err != nil {
		return err
	}
	err = s.runs.GivenWhole(ctx, *parent)
	if broken, lacks := errors.AsType[model.PartInputsError](err); lacks {
		return fmt.Errorf("%w: %w", errNoAnswer, broken)
	}
	return err
}

// sourceOf answers the newest judged run over all the keys (B74), by judged order, and its key, if
// it is green and its log is there: with the agents a key per connected agent that reported the
// image (B83), so a red newer than every green of the other keys is never hidden by one of them.
func (s *AnswerService) sourceOf(ctx context.Context, keys []model.AnswerKey, timed func(step string)) (model.AnswerKey, *model.Run, error) {
	var (
		newest    *model.Run
		newestKey model.AnswerKey
	)
	for _, key := range keys {
		source, err := s.records.NewestJudgedRun(ctx, key, s.maximumAge)
		timed("record")
		switch {
		case errors.Is(err, model.ErrNotFound):
			continue
		case err != nil:
			return model.AnswerKey{}, nil, err
		}
		if newest == nil || judgedAfter(*source, *newest) {
			newest, newestKey = source, key
		}
	}
	switch {
	case newest == nil:
		return model.AnswerKey{}, nil, fmt.Errorf("%w: no green run of this key within %s", errNoAnswer, s.maximumAge)
	case newest.Verdict != model.VerdictGreen:
		// The newest verdict stands: a red after a green is no flake the record hides.
		return model.AnswerKey{}, nil, fmt.Errorf("%w: the newest run of this key, %s, was %s", errNoAnswer, newest.ID, newest.Verdict)
	}
	_, err := os.Stat(s.logs.Path(newest.ID))
	timed("source_log")
	if errors.Is(err, fs.ErrNotExist) {
		return model.AnswerKey{}, nil, fmt.Errorf("%w: the log of run %s is gone", errNoAnswer, newest.ID)
	} else if err != nil {
		return model.AnswerKey{}, nil, err
	}
	kept, err := s.filesKept(ctx, *newest)
	timed("source_files")
	if err != nil {
		return model.AnswerKey{}, nil, err
	}
	if !kept {
		return model.AnswerKey{}, nil, fmt.Errorf("%w: files of run %s are gone", errNoAnswer, newest.ID)
	}
	return newestKey, newest, nil
}

// filesKept says whether the source still has every file an answer would pass on (B140): for each
// output it declares a file of it, for a closing part every input, and the bytes of each.
func (s *AnswerService) filesKept(ctx context.Context, source model.Run) (bool, error) {
	if source.Files.None() {
		return true, nil
	}
	if s.blobs == nil {
		return false, nil
	}
	files, err := s.records.RunFiles(ctx, source.ID)
	if err != nil {
		return false, err
	}
	if _, unwritten := source.Files.Unwritten(files); unwritten {
		return false, nil
	}
	// a follower's inputs (B168) went when it ended and are no files of its own
	held := source.Files.Inputs
	if source.Part != model.ClosingPartName {
		held = nil
	}
	for _, input := range held {
		name := model.ClosingInputsDirectory + "/" + input.Name
		if !slices.ContainsFunc(files, func(file model.RunBlob) bool { return file.Name == name && file.SHA256 == input.SHA256 }) {
			return false, nil
		}
	}
	if len(files) > model.MaximumRunFiles || model.FilesManifest(files) != source.FilesManifest {
		return false, nil // one is gone or another since the run ended, or they are too many to tell
	}
	for _, file := range files {
		size, found, err := s.blobs.Size(source.ProjectID, file.SHA256)
		if err != nil || !found || size != file.Bytes {
			return false, err
		}
	}
	return true, nil
}

// judgedAfter says whether run was judged after other, by their keys' judged order (B74).
func judgedAfter(run, other model.Run) bool {
	return run.JudgedOrder != nil && (other.JudgedOrder == nil || *run.JudgedOrder > *other.JudgedOrder)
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

// keysOf are the run's keys (B74): its tree, read from the repository for a run requested with a
// commit; the commit its workspace would sit at; and, per executor that would execute it now, the
// digest of its image and the execution policy.
func (s *AnswerService) keysOf(ctx context.Context, run model.Run, timed func(step string)) ([]model.AnswerKey, error) {
	tree := run.Tree
	if tree == "" {
		read, err := s.remote.TreeOf(ctx, run.ProjectID, run.Commit)
		timed("tree")
		if errors.Is(err, model.ErrCommitNotFound) {
			return nil, fmt.Errorf("%w: the commit is not in the project's repository", errNoAnswer)
		}
		if err != nil {
			return nil, err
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
		return nil, err
	}
	executors, err := s.executors.ExecutorKeys(ctx, run)
	timed("digest")
	if err != nil {
		return nil, err
	}
	if len(executors) == 0 {
		return nil, fmt.Errorf("%w: no executor holds the image %s", errNoAnswer, run.Image)
	}
	keys := make([]model.AnswerKey, 0, len(executors))
	for _, executor := range executors {
		keys = append(keys, model.AnswerKey{
			Project: run.ProjectID, Tree: tree, WorkspaceCommit: commit, ImageDigest: executor.ImageDigest, ExecutionPolicy: run.Policy(executor.ExecutionPolicy),
			Command: run.Recipe.Command, Units: run.Recipe.UnitsCanonical(), Kind: run.Recipe.Kind, Timeout: run.Recipe.Timeout,
			Shard: run.Shard,
		})
	}
	return keys, nil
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
