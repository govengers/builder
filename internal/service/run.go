package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/livewire"
	"github.com/govengers/livewire/query"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/actor"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/secret"
)

// RunService requests, reads and moves runs. A move is legal only as model.RunState.CanBecome
// says; the executor reports the moves of a run through Queue, Start and Finish. It counts a
// run's tree once and judges it by B71's bounds (B92).
type RunService struct {
	runs     *repository.RunRepository
	projects *repository.ProjectRepository
	pins     Pins
	trees    Trees
	bounds   model.TreeBounds
	// walks bounds the walks of runs with ref at once (B92): each reads a whole tree.
	walks chan struct{}
}

// The bounds of a run with ref's walk at its request (B92): at most walksAtOnce of them, each
// within walkTimeout; a request waits for a free walk within the same deadline.
const (
	walksAtOnce = 4
	walkTimeout = 60 * time.Second
)

// Pins hold the commit of a run with ref in its project's repository until housekeeping
// releases it with the run's files (B69, B75): the git remote.
type Pins interface {
	// Pin answers model.ErrCommitNotFound when the repository lacks the commit.
	Pin(ctx context.Context, project, run uuid.UUID, commit string) error
}

// Trees counts the trees of the projects' repositories (internal/client/git, B92).
type Trees interface {
	// TreeOf answers the tree of a commit, model.ErrCommitNotFound when the repository lacks the
	// commit or the object is no commit.
	TreeOf(ctx context.Context, project uuid.UUID, commit string) (string, error)
	Walk(ctx context.Context, project uuid.UUID, revision string) (model.TreeTotals, error)
	ParentTree(ctx context.Context, project uuid.UUID, commit string) (string, error)
	Difference(ctx context.Context, project uuid.UUID, base, tree string) (model.TreeTotals, error)
}

// RunServiceOptions are the dependencies of a RunService, all required: the bounds of a
// workspace are B71's (WORKSPACE_MAXIMUM_FILES, WORKSPACE_MAXIMUM_MEBIBYTES).
type RunServiceOptions struct {
	RunRepository     *repository.RunRepository
	ProjectRepository *repository.ProjectRepository
	Pins              Pins
	Trees             Trees
	TreeBounds        model.TreeBounds
}

// NewRunService fails without a dependency or with a bound below 1.
func NewRunService(options *RunServiceOptions) (*RunService, error) {
	if options == nil || options.RunRepository == nil || options.ProjectRepository == nil || options.Pins == nil || options.Trees == nil ||
		options.TreeBounds.MaximumFiles < 1 || options.TreeBounds.MaximumBytes < 1 {
		return nil, errors.New("run service: RunRepository, ProjectRepository, Pins, Trees and positive TreeBounds are required")
	}
	return &RunService{
		runs: options.RunRepository, projects: options.ProjectRepository, pins: options.Pins, trees: options.Trees, bounds: options.TreeBounds,
		walks: make(chan struct{}, walksAtOnce),
	}, nil
}

// Fields are the fields a run read filters, sorts and searches by.
func (s *RunService) Fields() query.Fields { return repository.RunFields() }

// List reads one page of runs.
func (s *RunService) List(ctx context.Context, listQuery *query.ListQuery) (*livewire.Page[model.Run], error) {
	return s.runs.List(ctx, listQuery)
}

// Get answers the run the query names.
func (s *RunService) Get(ctx context.Context, listQuery *query.ListQuery) (*model.Run, error) {
	return s.runs.Get(ctx, listQuery)
}

// Request requests a run of a project's recipe for the caller: waiting for its push with a push
// token shown this once, or queued at once when the caller names a commit on the project's
// origin (B69), which needs no push and gets no token. The run copies the recipe and the image of
// one version of the project (B61).
func (s *RunService) Request(ctx context.Context, run model.NewRun) (*model.RequestedRun, error) {
	requestedAt := time.Now()
	caller, err := actor.Caller(ctx)
	if err != nil {
		return nil, err
	}
	wideevent.FromContext(ctx).String("project.name", run.Project).String("run.recipe", run.Recipe)
	if err := run.Validate(); err != nil {
		return nil, err
	}
	var counted refCount
	if run.Ref != nil {
		// Counted before the transaction (B92): a walk holds no connection and no lock.
		if counted, err = s.countRef(ctx, run.Project, *run.Ref); err != nil {
			return nil, err
		}
	}
	var token secret.Secret
	if run.InitialState() == model.RunStateWaiting {
		if token, err = secret.Generate(secret.PrefixPushToken); err != nil {
			return nil, err
		}
	}
	id, err := uuid.NewV7()
	if err != nil {
		return nil, fmt.Errorf("make a run id: %w", err)
	}
	created, err := s.runs.Create(ctx, run.Project, func(project model.Project) (repository.NewRunParameters, error) {
		recipe, found := project.Recipe(run.Recipe)
		if !found {
			return repository.NewRunParameters{}, &model.ValidationError{Fields: map[string]string{"recipe": fmt.Sprintf("a recipe of project %s", project.Name)}}
		}
		if err := s.pin(ctx, project.ID, id, run.Ref); err != nil {
			return repository.NewRunParameters{}, err
		}
		return repository.NewRunParameters{
			ID: id, Recipe: recipe, Image: project.Image, Fresh: run.Fresh, State: run.InitialState(), Commit: run.Ref, PushTokenHash: token.Hash,
			RequestedBy: caller.KeyID, RequestedAt: requestedAt, Tree: counted.tree, TreeTotals: counted.totals, Refusal: counted.refusal,
		}, nil
	})
	if errors.Is(err, model.ErrNotFound) {
		return nil, errUnknownProject()
	}
	if err != nil {
		return nil, err
	}
	wideevent.FromContext(ctx).UUID("run.id", created.ID).String("run.state", string(created.State))
	return &model.RequestedRun{Run: *created, PushToken: token.Text}, nil
}

// errUnknownProject is the request's validation error for a project that does not exist.
func errUnknownProject() error {
	return &model.ValidationError{Fields: map[string]string{"project": "an existing project"}}
}

// refCount is what a run with ref's request counted: its tree and totals, and the outcome of a tree
// over the bounds; all nil for a commit the repository lacks.
type refCount struct {
	tree    *string
	totals  *model.TreeTotals
	refusal *model.Outcome
}

// countRef counts the tree of a run with ref at its request, by one walk (B92), before its
// transaction: at most walksAtOnce at once, each within walkTimeout. A tree over the bounds is
// refused in the run's insert, never offered. A commit the repository lacks (or an object that is
// no commit) is left uncounted: the execution makes that run errored (B69). An unknown project is
// the request's validation error, as Create answers it.
func (s *RunService) countRef(ctx context.Context, projectName, commit string) (refCount, error) {
	project, err := s.projects.ByName(ctx, projectName)
	if errors.Is(err, model.ErrNotFound) {
		return refCount{}, errUnknownProject()
	}
	if err != nil {
		return refCount{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, walkTimeout)
	defer cancel()
	select {
	case s.walks <- struct{}{}:
		defer func() { <-s.walks }()
	case <-ctx.Done():
		return refCount{}, fmt.Errorf("wait for a walk of %s: %w", commit, ctx.Err())
	}
	tree, err := s.trees.TreeOf(ctx, project.ID, commit)
	if errors.Is(err, model.ErrCommitNotFound) {
		return refCount{}, nil
	}
	if err != nil {
		return refCount{}, err
	}
	totals, err := s.trees.Walk(ctx, project.ID, tree)
	if err != nil {
		return refCount{}, err
	}
	recordTotals(ctx, totals, "walk")
	counted := refCount{tree: &tree, totals: &totals}
	if refusal := s.bounds.Check(totals); refusal != nil {
		counted.refusal = new(failureOutcome(refusal))
	}
	return counted, nil
}

// CountPushed counts a pushed snapshot's tree (B92): from the totals of its parent base's tree
// and the difference of the two trees when a run counted that tree, else by one walk.
func (s *RunService) CountPushed(ctx context.Context, project uuid.UUID, snapshot model.Snapshot) (model.TreeTotals, error) {
	parent, err := s.trees.ParentTree(ctx, project, snapshot.Commit)
	if err != nil {
		return model.TreeTotals{}, err
	}
	if parent != "" {
		totals, found, err := s.countFromParent(ctx, project, parent, snapshot.Tree)
		if err != nil || found {
			return totals, err
		}
	}
	totals, err := s.trees.Walk(ctx, project, snapshot.Tree)
	if err != nil {
		return model.TreeTotals{}, err
	}
	recordTotals(ctx, totals, "walk")
	return totals, nil
}

// countFromParent counts tree from the totals a run stored for the parent's tree and the
// difference of the two; false when no run counted the parent's tree.
func (s *RunService) countFromParent(ctx context.Context, project uuid.UUID, parent, tree string) (model.TreeTotals, bool, error) {
	parentTotals, found, err := s.runs.TreeTotals(ctx, project, parent)
	if err != nil || !found {
		return model.TreeTotals{}, false, err
	}
	difference, err := s.trees.Difference(ctx, project, parent, tree)
	if err != nil {
		return model.TreeTotals{}, false, err
	}
	totals := parentTotals.Plus(difference)
	recordTotals(ctx, totals, "difference")
	return totals, true, nil
}

// CheckTree answers nil for totals within B71's bounds and without submodules, else the error
// that names why (B92).
func (s *RunService) CheckTree(totals model.TreeTotals) error {
	return s.bounds.Check(totals)
}

// Bound answers nil for a run whose tree is within the bounds. A run counted at intake is judged
// by its totals; a run without them (from before W8c, or a ref the repository lacked at its
// request) is walked once, the fallback of B92.
func (s *RunService) Bound(ctx context.Context, run *model.Run) error {
	if run.TreeTotals != nil {
		return s.bounds.Check(*run.TreeTotals)
	}
	totals, err := s.trees.Walk(ctx, run.ProjectID, run.Commit)
	if err != nil {
		return err
	}
	recordTotals(ctx, totals, "walk")
	return s.bounds.Check(totals)
}

func recordTotals(ctx context.Context, totals model.TreeTotals, method string) {
	wideevent.FromContext(ctx).String("tree.count", method).Int64("tree.files", totals.Files).Int64("tree.bytes", totals.Bytes).Int64("tree.submodules", totals.Submodules)
}

// pin holds the commit of a run with ref before its row exists (B75); a commit the repository
// lacks is no failure of the request: the run is errored when it checks it out (B69).
func (s *RunService) pin(ctx context.Context, project, run uuid.UUID, ref *string) error {
	if ref == nil {
		return nil
	}
	err := s.pins.Pin(ctx, project, run, *ref)
	if errors.Is(err, model.ErrCommitNotFound) {
		wideevent.FromContext(ctx).Bool("run.commit_missing", true)
		return nil
	}
	return err
}

// ByID answers one run, or model.ErrNotFound.
func (s *RunService) ByID(ctx context.Context, id uuid.UUID) (*model.Run, error) {
	return s.runs.ByID(ctx, id)
}

// InStates answers the runs in the states, oldest first.
func (s *RunService) InStates(ctx context.Context, states ...model.RunState) ([]model.Run, error) {
	return s.runs.InStates(ctx, states...)
}

// Cancel cancels a waiting, queued or running run; the caller must be its requester or an
// admin (model.CanCancel).
func (s *RunService) Cancel(ctx context.Context, id uuid.UUID) (*model.Run, error) {
	caller, err := actor.Caller(ctx)
	if err != nil {
		return nil, err
	}
	wideevent.FromContext(ctx).UUID("run.id", id)
	return s.runs.Move(ctx, id, "cancelRun", func(current model.Run) (model.Run, error) {
		return current.Cancelled(caller)
	})
}

// Queue queues a waiting run whose snapshot arrived (B10, B11).
func (s *RunService) Queue(ctx context.Context, id uuid.UUID, snapshot model.Snapshot, totals model.TreeTotals) (*model.Run, error) {
	return s.runs.Move(ctx, id, "queueRun", queuedWith(snapshot, totals))
}

// QueueRefused queues a waiting run with its snapshot and the totals of its tree and, in the same
// transaction, finishes it with the refusal's outcome: a tree over B71's bounds or with a
// submodule is errored before it is offered (B92). A run that no longer waits is
// model.ErrConflict.
func (s *RunService) QueueRefused(ctx context.Context, id uuid.UUID, snapshot model.Snapshot, totals model.TreeTotals, refusal error) (*model.Run, error) {
	return s.runs.MoveThrough(ctx, id, "refuseRun", queuedWith(snapshot, totals), func(current model.Run) (model.Run, error) {
		return current.Finished(failureOutcome(refusal))
	})
}

// queuedWith is the move to queued with a snapshot and its tree's totals; a repeat of the same
// snapshot keeps the run as it is (B66).
func queuedWith(snapshot model.Snapshot, totals model.TreeTotals) func(current model.Run) (model.Run, error) {
	return func(current model.Run) (model.Run, error) {
		next, err := current.Queued(snapshot)
		if err != nil || next.State == current.State {
			return next, err
		}
		next.TreeTotals = &totals
		return next, nil
	}
}

// Start marks a queued run running: a sandbox took it as start says (model.Run.Started). A run
// cancelled meanwhile answers model.ErrConflict: the launch removes what it created (B62).
func (s *RunService) Start(ctx context.Context, id uuid.UUID, start model.Start) (*model.Run, error) {
	return s.runs.Move(ctx, id, "startRun", func(current model.Run) (model.Run, error) {
		return current.Started(start)
	})
}

// Abort cancels a run for the server itself, with the reason as its summary: a run still waiting
// for its push ten minutes after its request ("no push received", B66).
func (s *RunService) Abort(ctx context.Context, id uuid.UUID, reason string) (*model.Run, error) {
	return s.runs.Move(ctx, id, "abortRun", func(current model.Run) (model.Run, error) {
		return current.Aborted(reason)
	})
}

// AbortWaiting cancels a run that still waits for its push, with the reason as its summary: the
// waiting deadline's cancel (B66). A run that moved on answers model.ErrConflict, never a cancel
// of a queued or running run (B62).
func (s *RunService) AbortWaiting(ctx context.Context, id uuid.UUID, reason string) (*model.Run, error) {
	return s.runs.Move(ctx, id, "abortRun", func(current model.Run) (model.Run, error) {
		if current.State != model.RunStateWaiting {
			return model.Run{}, fmt.Errorf("run %s is %s, only a waiting run misses its deadline: %w", id, current.State, model.ErrConflict)
		}
		return current.Aborted(reason)
	})
}

// AuthenticatePush answers the run a push may write to: the run of that id while it is waiting,
// if token is its push token (B64, B66). The token stays valid for every try while the run
// waits. An unknown run or a wrong token is model.ErrNotFound, a run that waits no more
// model.ErrConflict.
func (s *RunService) AuthenticatePush(ctx context.Context, id uuid.UUID, token string) (*model.Run, error) {
	hash, err := s.runs.PushTokenHash(ctx, id)
	if err != nil {
		return nil, err
	}
	if !secret.Matches(token, hash) {
		return nil, fmt.Errorf("push to run %s: %w", id, model.ErrNotFound)
	}
	run, err := s.runs.ByID(ctx, id)
	if err != nil {
		return nil, err
	}
	if run.State != model.RunStateWaiting {
		return nil, fmt.Errorf("push to run %s, which is %s: %w", id, run.State, model.ErrConflict)
	}
	return run, nil
}

// Answer is an answer from the record (B74): the run's key, its source, the age a source may
// have, and the answer's time for its summary.
type Answer struct {
	Key        model.AnswerKey
	Source     model.Run
	MaximumAge time.Duration
	Now        time.Time
}

// Answer finishes a queued run green with the verdict of answer's source in one guarded
// statement that re-checks, by the database's clock, that the source still is the newest judged
// run of the key, green, within the age; otherwise model.ErrConflict and nothing changes.
func (s *RunService) Answer(ctx context.Context, id uuid.UUID, answer Answer) (*model.Run, error) {
	return s.runs.Answer(ctx, id, answer.Key, answer.MaximumAge, func(current model.Run) (model.Run, error) {
		return current.Answered(answer.Source, answer.Key, answer.Now)
	})
}

// Finish finishes a run with its outcome (B63): verdict, exit code and one summary line, cut with
// model.SummaryLine; model.TimedOut is the outcome of a timeout. A queued run finishes only as
// errored.
func (s *RunService) Finish(ctx context.Context, id uuid.UUID, outcome model.Outcome) (*model.Run, error) {
	return s.runs.Move(ctx, id, "finishRun", func(current model.Run) (model.Run, error) {
		return current.Finished(outcome)
	})
}
