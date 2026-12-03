package service

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/google/uuid"
	"github.com/govengers/auth"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
)

// Remote is the projects' git repositories (internal/client/git): the git remote of B10 and
// the source of a run's workspace (B69).
type Remote interface {
	Advertise(ctx context.Context, project uuid.UUID, output io.Writer) error
	Receive(ctx context.Context, project, run uuid.UUID, input io.Reader, output io.Writer) error
	Snapshot(ctx context.Context, project, run uuid.UUID) (model.Snapshot, error)
	Accept(ctx context.Context, project, run uuid.UUID, snapshot model.Snapshot) error
	Checkout(ctx context.Context, project uuid.UUID, commit, workspace string) (string, error)
}

// Push is a push the git remote authenticated: the project's repository and the run whose ref
// it may create.
type Push struct {
	Project uuid.UUID
	Run     uuid.UUID
}

// IntakeService takes the pushed snapshot of a run (B10, B64 to B66): it authenticates the push
// by the run's token, lets git's receive-pack take it under the server's hook, reads the commit
// and tree itself and queues the run.
type IntakeService struct {
	runs     *RunService
	projects *repository.ProjectRepository
	remote   Remote
	pushes   *prometheus.CounterVec
}

// IntakeServiceOptions are the dependencies of an IntakeService; all are required.
type IntakeServiceOptions struct {
	RunService        *RunService
	ProjectRepository *repository.ProjectRepository
	Remote            Remote
	Registerer        prometheus.Registerer
	Namespace         string
}

// NewIntakeService fails without a dependency or when its metric is registered already.
func NewIntakeService(options *IntakeServiceOptions) (*IntakeService, error) {
	if options == nil || options.RunService == nil || options.ProjectRepository == nil || options.Remote == nil || options.Registerer == nil {
		return nil, errors.New("intake service: RunService, ProjectRepository, Remote and Registerer are required")
	}
	pushes := prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: options.Namespace, Subsystem: "git", Name: "pushes_total",
		Help: "Pushes the git remote received, by outcome: accepted, refused (by the hook), late (the run was cancelled meanwhile) or failed.",
	}, []string{"outcome"})
	if err := options.Registerer.Register(pushes); err != nil {
		return nil, fmt.Errorf("intake service: register metrics: %w", err)
	}
	return &IntakeService{
		runs: options.RunService, projects: options.ProjectRepository, remote: options.Remote, pushes: pushes,
	}, nil
}

// Authenticate checks a push to the project's remote by the run id and push token of its basic
// authentication (B64): valid while the run waits for its push (B66), for any number of
// discoveries and retried pushes. An unknown project is model.ErrNotFound; a wrong run, token
// or a run that no longer waits is auth.ErrUnauthenticated, alike, so a caller learns nothing
// of other runs.
func (s *IntakeService) Authenticate(ctx context.Context, projectName, runID, token string) (Push, error) {
	we := wideevent.FromContext(ctx)
	we.String("project.name", projectName)
	project, err := s.projects.ByName(ctx, projectName)
	if err != nil {
		return Push{}, err
	}
	we.UUID("project.id", project.ID)
	run, err := uuid.Parse(runID)
	if err != nil {
		we.String("authn.reason", "the user is not a run id")
		return Push{}, auth.ErrUnauthenticated
	}
	we.UUID("run.id", run)
	waiting, err := s.runs.AuthenticatePush(ctx, run, token)
	switch {
	case errors.Is(err, model.ErrNotFound):
		we.String("authn.reason", "unknown run or wrong push token")
		return Push{}, auth.ErrUnauthenticated
	case errors.Is(err, model.ErrConflict):
		we.String("authn.reason", "the run waits for no push")
		return Push{}, auth.ErrUnauthenticated
	case err != nil:
		return Push{}, err
	case waiting.ProjectID != project.ID:
		we.String("authn.reason", "the run is of another project")
		return Push{}, auth.ErrUnauthenticated
	}
	return Push{Project: project.ID, Run: run}, nil
}

// Advertise writes the refs a push of the run sees (B68).
func (s *IntakeService) Advertise(ctx context.Context, push Push, output io.Writer) error {
	return s.remote.Advertise(ctx, push.Project, output)
}

// Receive lets receive-pack take the push and, when it created the run's ref, queues the run
// with the commit and tree the repository holds (B66). A push the hook refused leaves the run
// waiting; its refusal is in the report receive-pack wrote.
func (s *IntakeService) Receive(ctx context.Context, push Push, input io.Reader, output io.Writer) error {
	if err := s.remote.Receive(ctx, push.Project, push.Run, input, output); err != nil {
		s.pushes.WithLabelValues("failed").Inc()
		return err
	}
	queued, err := s.take(ctx, push)
	switch {
	case errors.Is(err, model.ErrNotFound):
		s.pushes.WithLabelValues("refused").Inc()
		wideevent.FromContext(ctx).String("git.push", "refused")
		return nil
	case errors.Is(err, model.ErrConflict):
		// The run was cancelled while its push ran: the snapshot stays unused.
		s.pushes.WithLabelValues("late").Inc()
		wideevent.FromContext(ctx).String("git.push", "late")
		return nil
	case err != nil:
		s.pushes.WithLabelValues("failed").Inc()
		return err
	}
	s.pushes.WithLabelValues("accepted").Inc()
	wideevent.FromContext(ctx).String("git.push", "accepted").String("run.commit", queued.Commit).String("run.tree", queued.Tree).String("run.state", string(queued.State))
	return nil
}

// Reconcile queues a waiting run whose push arrived before the server could queue it (B66),
// and says whether it did.
func (s *IntakeService) Reconcile(ctx context.Context, run model.Run) (bool, error) {
	_, err := s.take(ctx, Push{Project: run.ProjectID, Run: run.ID})
	if errors.Is(err, model.ErrNotFound) {
		return false, nil
	}
	return err == nil, err
}

// take reads the run's snapshot from the repository, never from the caller (B12), moves it out
// of the advertisement, makes P(T) of its tree a base and queues the run; model.ErrNotFound when no push
// created the run's ref.
func (s *IntakeService) take(ctx context.Context, push Push) (*model.Run, error) {
	snapshot, err := s.remote.Snapshot(ctx, push.Project, push.Run)
	if err != nil {
		return nil, err
	}
	if err := s.remote.Accept(ctx, push.Project, push.Run, snapshot); err != nil {
		return nil, err
	}
	return s.runs.Queue(ctx, push.Run, snapshot)
}
