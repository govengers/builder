package service

import (
	"context"
	"errors"
	"fmt"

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
// says; the executor reports the moves of a run through Queue, Start and Finish.
type RunService struct {
	runs     *repository.RunRepository
	projects *repository.ProjectRepository
}

// RunServiceOptions are the dependencies of a RunService; both are required.
type RunServiceOptions struct {
	RunRepository     *repository.RunRepository
	ProjectRepository *repository.ProjectRepository
}

// NewRunService fails without one of its repositories.
func NewRunService(options *RunServiceOptions) (*RunService, error) {
	if options == nil || options.RunRepository == nil || options.ProjectRepository == nil {
		return nil, errors.New("run service: RunRepository and ProjectRepository are required")
	}
	return &RunService{runs: options.RunRepository, projects: options.ProjectRepository}, nil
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
// origin (B11), which needs no push and gets no token.
func (s *RunService) Request(ctx context.Context, run model.NewRun) (*model.RequestedRun, error) {
	caller, err := actor.Caller(ctx)
	if err != nil {
		return nil, err
	}
	wideevent.FromContext(ctx).String("project.name", run.Project).String("run.recipe", run.Recipe)
	if err := run.Validate(); err != nil {
		return nil, err
	}
	project, err := s.recipeProject(ctx, run)
	if err != nil {
		return nil, err
	}
	parameters := repository.NewRunParameters{
		ProjectID: project.ID, Recipe: run.Recipe, State: run.InitialState(), Commit: run.Ref, RequestedBy: caller.KeyID,
	}
	var token secret.Secret
	if parameters.State == model.RunStateWaiting {
		if token, err = secret.Generate(secret.PrefixPushToken); err != nil {
			return nil, err
		}
		parameters.PushTokenHash = token.Hash
	}
	created, err := s.runs.Create(ctx, parameters)
	if err != nil {
		return nil, err
	}
	wideevent.FromContext(ctx).UUID("run.id", created.ID).String("run.state", string(created.State))
	return &model.RequestedRun{Run: *created, PushToken: token.Text}, nil
}

// recipeProject answers the project the run names, if it has the recipe; an unknown project or
// recipe is a field of the request that breaks a rule.
func (s *RunService) recipeProject(ctx context.Context, run model.NewRun) (*model.Project, error) {
	project, err := s.projects.ByName(ctx, run.Project)
	if errors.Is(err, model.ErrNotFound) {
		return nil, &model.ValidationError{Fields: map[string]string{"project": "an existing project"}}
	}
	if err != nil {
		return nil, err
	}
	if _, found := project.Recipe(run.Recipe); !found {
		return nil, &model.ValidationError{Fields: map[string]string{"recipe": fmt.Sprintf("a recipe of project %s", project.Name)}}
	}
	return project, nil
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
func (s *RunService) Queue(ctx context.Context, id uuid.UUID, snapshot model.Snapshot) (*model.Run, error) {
	return s.runs.Move(ctx, id, "queueRun", func(current model.Run) (model.Run, error) {
		return current.Queued(snapshot)
	})
}

// Start marks a queued run running: a sandbox took it.
func (s *RunService) Start(ctx context.Context, id uuid.UUID) (*model.Run, error) {
	return s.runs.Move(ctx, id, "startRun", func(current model.Run) (model.Run, error) {
		return current.Started()
	})
}

// Finish finishes a running run with its outcome (B14); its summary is one line, cut with
// model.SummaryLine.
func (s *RunService) Finish(ctx context.Context, id uuid.UUID, outcome model.Outcome) (*model.Run, error) {
	return s.runs.Move(ctx, id, "finishRun", func(current model.Run) (model.Run, error) {
		return current.Finished(outcome)
	})
}
