package service

import (
	"cmp"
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
// says; the executor reports the moves of a run through Queue, Start and Finish.
type RunService struct {
	runs    *repository.RunRepository
	pins    Pins
	version string
}

// Pins hold the commit of a run with ref in its project's repository until housekeeping
// releases it with the run's files (B69, B75): the git remote.
type Pins interface {
	// Pin answers model.ErrCommitNotFound when the repository lacks the commit.
	Pin(ctx context.Context, project, run uuid.UUID, commit string) error
}

// RunServiceOptions are the dependencies of a RunService. RunRepository and Pins are required;
// ServerVersion is what the runs this server executes or ends record as its version (B41),
// "dev" by default.
type RunServiceOptions struct {
	RunRepository *repository.RunRepository
	Pins          Pins
	ServerVersion string
}

// NewRunService fails without the RunRepository or the Pins.
func NewRunService(options *RunServiceOptions) (*RunService, error) {
	if options == nil || options.RunRepository == nil || options.Pins == nil {
		return nil, errors.New("run service: RunRepository and Pins are required")
	}
	return &RunService{runs: options.RunRepository, pins: options.Pins, version: cmp.Or(options.ServerVersion, "dev")}, nil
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
	caller, err := actor.Caller(ctx)
	if err != nil {
		return nil, err
	}
	wideevent.FromContext(ctx).String("project.name", run.Project).String("run.recipe", run.Recipe)
	if err := run.Validate(); err != nil {
		return nil, err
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
			RequestedBy: caller.KeyID,
		}, nil
	})
	if errors.Is(err, model.ErrNotFound) {
		return nil, &model.ValidationError{Fields: map[string]string{"project": "an existing project"}}
	}
	if err != nil {
		return nil, err
	}
	wideevent.FromContext(ctx).UUID("run.id", created.ID).String("run.state", string(created.State))
	return &model.RequestedRun{Run: *created, PushToken: token.Text}, nil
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

// Queue queues a waiting run whose snapshot arrived (B10, B11), with the stages of its push
// (B8).
func (s *RunService) Queue(ctx context.Context, id uuid.UUID, snapshot model.Snapshot, stages model.Stages) (*model.Run, error) {
	return s.runs.Move(ctx, id, "queueRun", func(current model.Run) (model.Run, error) {
		queued, err := current.Queued(snapshot)
		if err != nil || queued.State == current.State {
			return queued, err // a repeated queue records nothing again
		}
		queued.Stages = current.Stages.With(stages)
		return queued, nil
	})
}

// Start marks a queued run running: a sandbox took it as start says (model.Run.Started), after
// the stages its launch passed (B8). A run cancelled meanwhile answers model.ErrConflict: the
// launch removes what it created (B62).
func (s *RunService) Start(ctx context.Context, id uuid.UUID, start model.Start, stages model.Stages) (*model.Run, error) {
	return s.runs.Move(ctx, id, "startRun", func(current model.Run) (model.Run, error) {
		started, err := current.Started(start)
		started.Stages, started.ServerVersion = current.Stages.With(stages), s.version
		return started, err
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
		answered, err := current.Answered(answer.Source, answer.Key, answer.Now)
		answered.ServerVersion = s.version // the server that answered it; no stage past its queue (B8)
		return answered, err
	})
}

// Finish finishes a run with its outcome (B63): verdict, exit code and one summary line, cut with
// model.SummaryLine; model.TimedOut is the outcome of a timeout. A queued run finishes only as
// errored. stages are the boundaries the run passed since its start (B8).
func (s *RunService) Finish(ctx context.Context, id uuid.UUID, outcome model.Outcome, stages model.Stages) (*model.Run, error) {
	return s.runs.Move(ctx, id, "finishRun", func(current model.Run) (model.Run, error) {
		finished, err := current.Finished(outcome)
		finished.Stages, finished.ServerVersion = current.Stages.With(stages), cmp.Or(current.ServerVersion, s.version)
		return finished, err
	})
}

// RecordCancelledStages writes the stages a cancelled run's execution passed before it stopped
// (B8); a run that is not cancelled is left alone (B62).
func (s *RunService) RecordCancelledStages(ctx context.Context, id uuid.UUID, stages model.Stages) error {
	_, err := s.runs.RecordCancelledStages(ctx, id, stages)
	return err
}
