package service

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"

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
	Discard(ctx context.Context, project, run uuid.UUID) error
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
	// admissions serialises the pushes of one run, receive through take, so of two concurrent
	// pushes only the first can create the run's ref and be taken (B10, B65); one server holds
	// every push in M1 (B50). An entry lives while someone holds or waits for it.
	mutex      sync.Mutex
	admissions map[uuid.UUID]*admission
}

// admission is the lock of one run's pushes, a channel so a wait can end with its context, and
// how many hold or wait for it.
type admission struct {
	held  chan struct{}
	users int
}

// ErrPushInFlight answers Reconcile while a push of the run is being taken: that push decides.
var ErrPushInFlight = errors.New("a push of the run is in flight")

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
		admissions: map[uuid.UUID]*admission{},
		runs:       options.RunService, projects: options.ProjectRepository, remote: options.Remote, pushes: pushes,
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
	if errors.Is(err, model.ErrNotFound) {
		// As a wrong token: a caller without a run's token learns no project's name.
		we.String("authn.reason", "unknown project")
		return Push{}, auth.ErrUnauthenticated
	}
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
	we := wideevent.FromContext(ctx)
	unlock, err := s.admit(ctx, push.Run, true)
	if err != nil {
		return err
	}
	defer unlock()
	counted := &countingReader{reader: input}
	receiveError := s.remote.Receive(ctx, push.Project, push.Run, counted, output)
	if receiveError == nil && counted.count <= len(flushPacket) {
		// git's probe of a large push: a flush and nothing else, no command to take.
		we.String("git.push", "probe")
		return nil
	}
	if receiveError != nil {
		// The ref may have landed before receive-pack was cut off (a client that went while it
		// reported): it is taken all the same, so a retry finds the run queued.
		we.Err("git.receive_error", receiveError)
	}
	queued, err := s.take(context.WithoutCancel(ctx), push)
	switch {
	case errors.Is(err, model.ErrNotFound) && receiveError != nil:
		s.pushes.WithLabelValues("failed").Inc()
		return receiveError
	case errors.Is(err, model.ErrNotFound):
		s.pushes.WithLabelValues("refused").Inc()
		we.String("git.push", "refused")
		return nil
	case errors.Is(err, model.ErrConflict):
		// The run was cancelled while its push ran: the snapshot is dropped, no base is made.
		s.pushes.WithLabelValues("late").Inc()
		we.String("git.push", "late")
		return nil
	case err != nil:
		s.pushes.WithLabelValues("failed").Inc()
		return err
	}
	s.pushes.WithLabelValues("accepted").Inc()
	we.String("git.push", "accepted").String("run.commit", queued.Commit).String("run.tree", queued.Tree).String("run.state", string(queued.State))
	return nil
}

// admit holds the run's admission until the returned function releases it.
func (s *IntakeService) admit(ctx context.Context, run uuid.UUID, wait bool) (func(), error) {
	s.mutex.Lock()
	current, found := s.admissions[run]
	if !found {
		current = &admission{held: make(chan struct{}, 1)}
		s.admissions[run] = current
	}
	current.users++
	s.mutex.Unlock()
	release := func() {
		s.mutex.Lock()
		defer s.mutex.Unlock()
		if current.users--; current.users == 0 {
			delete(s.admissions, run)
		}
	}
	if !wait {
		select {
		case current.held <- struct{}{}:
		default:
			release()
			return nil, ErrPushInFlight
		}
	} else {
		select {
		case current.held <- struct{}{}:
		case <-ctx.Done():
			release()
			return nil, fmt.Errorf("wait for the run's other push: %w", ctx.Err())
		}
	}
	return func() {
		<-current.held
		release()
	}, nil
}

// flushPacket is git's flush-pkt: a request that holds only it carries no command.
const flushPacket = "0000"

// countingReader counts the bytes read through it.
type countingReader struct {
	reader io.Reader
	count  int
}

func (c *countingReader) Read(data []byte) (int, error) {
	read, err := c.reader.Read(data)
	c.count += read
	return read, err
}

// Reconcile queues a waiting run whose push arrived before the server could queue it (B66),
// and says whether it did. It never waits for a push of the run that is being taken: then it
// answers ErrPushInFlight and that push decides.
func (s *IntakeService) Reconcile(ctx context.Context, run model.Run) (bool, error) {
	unlock, err := s.admit(ctx, run.ID, false)
	if err != nil {
		return false, err
	}
	defer unlock()
	_, err = s.take(ctx, Push{Project: run.ProjectID, Run: run.ID})
	if errors.Is(err, model.ErrNotFound) {
		return false, nil
	}
	return err == nil, err
}

// take reads the run's snapshot from the repository, never from the caller (B12), queues the
// run, then moves the snapshot out of the advertisement and makes P(T) of its tree a base;
// model.ErrNotFound when no push created the run's ref. A run that no longer waits (cancelled
// while its push ran) gets neither: its ref is dropped and model.ErrConflict answered (B65).
func (s *IntakeService) take(ctx context.Context, push Push) (*model.Run, error) {
	snapshot, err := s.remote.Snapshot(ctx, push.Project, push.Run)
	if err != nil {
		return nil, err
	}
	queued, err := s.runs.Queue(ctx, push.Run, snapshot)
	if errors.Is(err, model.ErrConflict) {
		return nil, errors.Join(err, s.remote.Discard(ctx, push.Project, push.Run))
	}
	if err != nil {
		return nil, err
	}
	return queued, s.remote.Accept(ctx, push.Project, push.Run, snapshot)
}
