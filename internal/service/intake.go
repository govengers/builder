package service

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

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
	Accept(ctx context.Context, project, run uuid.UUID, snapshot model.Snapshot, base bool) error
	Discard(ctx context.Context, project, run uuid.UUID) error
	Checkout(ctx context.Context, project uuid.UUID, commit, workspace string) (string, error)
	TreeOf(ctx context.Context, project uuid.UUID, commit string) (string, error)
	SnapshotCommit(ctx context.Context, project uuid.UUID, tree string) (string, error)
	PackCount(project uuid.UUID) (int, error)
}

// Consolidations take the request to merge a project's packs (B75): the housekeeping queue.
type Consolidations interface {
	RequestConsolidation(ctx context.Context, project uuid.UUID) error
}

// consolidationPacks is the pack count above which an accept asks for its repository's packs to
// be merged: every push lands as a pack (B75), and lookups and connectivity checks slow down
// with their number.
const consolidationPacks = 32

// Push is a push the git remote authenticated: the project's repository and the run whose ref
// it may create.
type Push struct {
	Project uuid.UUID
	Run     uuid.UUID
	// Deadline is the run's waiting deadline (B66): a push must begin by then.
	Deadline time.Time
	// Began is when the push was authenticated; it may take PushDuration from then.
	Began time.Time
	// release ends the push's registration against the run's deadline (Authenticate, Done).
	release func()
}

// PushDuration bounds one push from its authentication to its admission, upload included: a
// pack of 500 MiB needs time, and a push that began before its run's deadline may finish after
// it (B66).
const PushDuration = 30 * time.Minute

// IntakeService takes the pushed snapshot of a run (B10, B64 to B66): it authenticates the push
// by the run's token, lets git's receive-pack take it under the server's hook, reads the commit
// and tree itself and queues the run.
type IntakeService struct {
	recoveryTimeout time.Duration
	runs            *RunService
	projects        *repository.ProjectRepository
	remote          Remote
	consolidations  Consolidations
	pushes          *prometheus.CounterVec
	// admissions serialises the pushes of one run, receive through take, so of two concurrent
	// pushes only the first can create the run's ref and be taken (B10, B65); one server holds
	// every push in M1 (B50). An entry lives while someone holds or waits for it.
	mutex      sync.Mutex
	admissions map[uuid.UUID]*admission
	deadline   time.Duration
	now        func() time.Time
	// stopping ends the bounded recoveries of pushes at the server's shutdown (Stop).
	stopping chan struct{}
	stopOnce sync.Once
}

// admission is the lock of one run's pushes, a channel so a wait can end with its context, and
// how many hold or wait for it.
type admission struct {
	held  chan struct{}
	users int
	after []func() // called once nobody holds or waits for the admission any more
}

// ErrPushInFlight answers Reconcile while a push of the run is being taken: that push decides.
var ErrPushInFlight = errors.New("a push of the run is in flight")

// IntakeServiceOptions are the dependencies of an IntakeService; all are required.
type IntakeServiceOptions struct {
	RunService        *RunService
	ProjectRepository *repository.ProjectRepository
	Remote            Remote
	Consolidations    Consolidations
	Registerer        prometheus.Registerer
	Namespace         string
	WaitingDeadline   time.Duration    // positive: how long a run waits for its push (B66)
	Now               func() time.Time // nil: time.Now
	// RecoveryTimeout bounds the taking of a push after its client went, its accept's retries
	// included; 30 s when zero.
	RecoveryTimeout time.Duration
}

// NewIntakeService fails without a dependency or when its metric is registered already.
func NewIntakeService(options *IntakeServiceOptions) (*IntakeService, error) {
	if options == nil || options.RunService == nil || options.ProjectRepository == nil || options.Remote == nil || options.Consolidations == nil ||
		options.Registerer == nil || options.WaitingDeadline <= 0 {
		return nil, errors.New("intake service: RunService, ProjectRepository, Remote, Consolidations, Registerer and a positive WaitingDeadline are required")
	}
	pushes := prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: options.Namespace, Subsystem: "git", Name: "pushes_total",
		Help: "Pushes the git remote received, by outcome: accepted, refused (by the hook), late (the run was cancelled meanwhile) or failed.",
	}, []string{"outcome"})
	if err := options.Registerer.Register(pushes); err != nil {
		return nil, fmt.Errorf("intake service: register metrics: %w", err)
	}
	return &IntakeService{
		admissions: map[uuid.UUID]*admission{}, deadline: options.WaitingDeadline, now: options.Now, stopping: make(chan struct{}),
		recoveryTimeout: cmp.Or(options.RecoveryTimeout, defaultRecoveryTimeout),
		runs:            options.RunService, projects: options.ProjectRepository, remote: options.Remote, consolidations: options.Consolidations, pushes: pushes,
	}, nil
}

// Authenticate checks a push to the project's remote by the run id and push token of its basic
// authentication (B64): valid while the run waits for its push (B66), for any number of
// discoveries and retried pushes. An unknown project is model.ErrNotFound; a wrong run, token
// or a run that no longer waits is auth.ErrUnauthenticated, alike, so a caller learns nothing
// of other runs.
func (s *IntakeService) Authenticate(ctx context.Context, projectName, runID, token string, forPush bool) (Push, error) {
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
	// A push registers against its run's deadline before anything else is read: from here on, a
	// deadline that meets it waits for its end (F2 of the review, B66). Released on every refusal
	// here and by Done.
	release := func() {}
	if forPush {
		release = s.register(run)
	}
	refuse := func(reason string) (Push, error) {
		release()
		we.String("authn.reason", reason)
		return Push{}, auth.ErrUnauthenticated
	}
	waiting, err := s.runs.AuthenticatePush(ctx, run, token)
	switch {
	case errors.Is(err, model.ErrNotFound):
		return refuse("unknown run or wrong push token")
	case errors.Is(err, model.ErrConflict):
		return refuse("the run waits for no push")
	case err != nil:
		release()
		return Push{}, err
	case waiting.ProjectID != project.ID:
		return refuse("the run is of another project")
	case s.clock().After(waiting.CreatedAt.Add(s.deadline)):
		// A push that begins after its run's deadline is refused (B66); the deadline cancels the
		// run.
		return refuse("the run's waiting deadline passed")
	}
	return Push{Project: project.ID, Run: run, Deadline: waiting.CreatedAt.Add(s.deadline), Began: s.clock(), release: release}, nil
}

// Done ends a push's registration against its run's deadline; every path of a push that
// Authenticate admitted ends with it.
func (s *IntakeService) Done(push Push) {
	if push.release != nil {
		push.release()
	}
}

// register counts a push against its run's deadline until the returned function runs: a
// reconciliation then answers ErrPushInFlight and the deadline waits for AfterPush.
func (s *IntakeService) register(run uuid.UUID) func() {
	s.mutex.Lock()
	current, found := s.admissions[run]
	if !found {
		current = &admission{held: make(chan struct{}, 1)}
		s.admissions[run] = current
	}
	current.users++
	s.mutex.Unlock()
	var once sync.Once
	return func() { once.Do(func() { s.leave(run, current) }) }
}

// leave ends one user of the run's admission and calls its waiters for the end once none is left.
func (s *IntakeService) leave(run uuid.UUID, current *admission) {
	s.mutex.Lock()
	var after []func()
	if current.users--; current.users == 0 {
		delete(s.admissions, run)
		after = current.after
	}
	s.mutex.Unlock()
	for _, then := range after {
		then()
	}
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
	// The push's whole budget bounds the wait for the run's admission too.
	ctx, cancelBudget := context.WithDeadline(ctx, push.Began.Add(PushDuration))
	defer cancelBudget()
	unlock, err := s.admit(ctx, push.Run, true)
	if err != nil {
		return err
	}
	defer unlock()
	// Admitted again under the lock: an earlier push of the same token may have queued the run
	// meanwhile (B62, B66).
	if current, err := s.runs.ByID(ctx, push.Run); err != nil || current.State != model.RunStateWaiting {
		s.pushes.WithLabelValues("late").Inc()
		we.String("git.push", "late")
		return errors.Join(err, fmt.Errorf("push to run %s, which no longer waits: %w", push.Run, model.ErrConflict))
	}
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
	recovering, stopRecovering := s.recovery(ctx)
	defer stopRecovering()
	queued, err := s.take(recovering, push)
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

// AfterPush calls then once no push of the run is held or waiting: at once when none is. It is
// the event a deadline that met a push in flight waits for, instead of looking again later (B1).
func (s *IntakeService) AfterPush(run uuid.UUID, then func()) {
	s.mutex.Lock()
	current, found := s.admissions[run]
	if found {
		current.after = append(current.after, then)
	}
	s.mutex.Unlock()
	if !found {
		then()
	}
}

// defaultRecoveryTimeout bounds taking a push after its client went (B66).
const defaultRecoveryTimeout = 30 * time.Second

// RecoveryTimeout is how long one taking of a push may take, its accept's retries included.
func (s *IntakeService) RecoveryTimeout() time.Duration { return s.recoveryTimeout }

// ErrNotAccepted is a push that landed but whose accept failed for as long as its taking could
// try (B66, B68).
var ErrNotAccepted = errors.New("the push could not be accepted")

// recovery is the context of taking a push once the request may be gone: the request's values,
// at most recoveryTimeout, and ended by the server's shutdown (Stop).
func (s *IntakeService) recovery(ctx context.Context) (context.Context, func()) {
	recovering, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.recoveryTimeout)
	done := make(chan struct{})
	go func() {
		defer func() { _ = recover() }() // CON-001: a panic here only ends the watch
		select {
		case <-s.stopping:
			cancel()
		case <-done:
		}
	}()
	return recovering, func() {
		close(done)
		cancel()
	}
}

// Stop ends the recoveries of pushes in flight: the server stops. A push it cut off is taken by
// the next start's reconciliation (B66).
func (s *IntakeService) Stop() {
	s.stopOnce.Do(func() { close(s.stopping) })
}

func (s *IntakeService) clock() time.Time {
	if s.now != nil {
		return s.now()
	}
	return time.Now()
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
	others := current.users > 1
	s.mutex.Unlock()
	release := func() { s.leave(run, current) }
	if !wait && others {
		// A push registered or admitted for the run: it decides.
		release()
		return nil, ErrPushInFlight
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

// take reads the run's snapshot from the repository, never from the caller (B12), counts its
// tree (B92), moves the snapshot out of the advertisement into refs/accepted with P(T) of its tree
// as a base when the tree is within the bounds, then queues the run with the totals;
// model.ErrNotFound when no push created the run's ref. A tree over B71's bounds or with a
// submodule is queued and finished errored in one transaction, never offered, and never becomes
// a base. A push of a client (Began set) that began after its run's deadline or ran over PushDuration is refused and its run cancelled (B66): its
// ref is dropped and model.ErrConflict answered. A run that no longer waits (cancelled
// while its push ran) gets neither: its ref is dropped and model.ErrConflict answered (B65).
func (s *IntakeService) take(ctx context.Context, push Push) (*model.Run, error) {
	snapshot, err := s.remote.Snapshot(ctx, push.Project, push.Run)
	if err != nil {
		return nil, err
	}
	if s.overdue(push) {
		return nil, s.refuse(ctx, push)
	}
	totals, err := s.totals(ctx, push, snapshot)
	if err != nil {
		return nil, err
	}
	refusal := s.runs.CheckTree(totals)
	// The accept comes after the count and before the queuing (B66, B68, B92): P(T) and the base
	// ref of a tree within the bounds exist before the run is queued, and no base exists without
	// its count. The snapshot leaves refs/runs before the run leaves waiting: a server that stops
	// between them leaves a waiting run, which the next reconciliation takes from refs/accepted.
	// The accept is tried again with backoff for as long as this taking may take (it is safe to
	// repeat); one that keeps failing leaves the run waiting with its pushed ref, for the
	// deadline's recovery.
	attempts, err := retry(ctx, func() error { return s.remote.Accept(ctx, push.Project, push.Run, snapshot, refusal == nil) }, func(error) bool { return false })
	if attempts > 1 {
		wideevent.FromContext(ctx).Int("git.accept_attempts", attempts)
	}
	if err != nil {
		return nil, errors.Join(ErrNotAccepted, err)
	}
	// The count and the accept may have run past the push's duration: its budget is checked again
	// right before the run is queued (B66).
	if s.overdue(push) {
		return nil, s.refuse(ctx, push)
	}
	if refusal != nil {
		refused, err := s.runs.QueueRefused(ctx, push.Run, snapshot, totals, refusal)
		if errors.Is(err, model.ErrConflict) {
			return nil, errors.Join(err, s.remote.Discard(ctx, push.Project, push.Run))
		}
		if err != nil {
			return nil, err
		}
		wideevent.FromContext(ctx).String("tree.refused", refusal.Error())
		return refused, nil
	}
	queued, err := s.runs.Queue(ctx, push.Run, snapshot, totals)
	if errors.Is(err, model.ErrConflict) {
		return nil, errors.Join(err, s.remote.Discard(ctx, push.Project, push.Run))
	}
	if err != nil {
		return nil, err
	}
	s.consolidateIfNeeded(ctx, push.Project)
	return queued, nil
}

// totals are the totals of the snapshot's tree: those the run carries when an earlier take of
// the same push queued it already (a retried accept, B66), else counted now (B92).
func (s *IntakeService) totals(ctx context.Context, push Push, snapshot model.Snapshot) (model.TreeTotals, error) {
	current, err := s.runs.ByID(ctx, push.Run)
	if err != nil {
		return model.TreeTotals{}, err
	}
	if current.TreeTotals != nil && current.Tree == snapshot.Tree {
		return *current.TreeTotals, nil
	}
	return s.runs.CountPushed(ctx, push.Project, snapshot)
}

// overdue says whether a push of a client (Began set) began after its run's deadline or ran
// over its duration (B66).
func (s *IntakeService) overdue(push Push) bool {
	return !push.Began.IsZero() && (push.Began.After(push.Deadline) || s.clock().After(push.Began.Add(PushDuration)))
}

// refuse cancels the run of an overdue push as its deadline says and drops the push (B66).
func (s *IntakeService) refuse(ctx context.Context, push Push) error {
	_, abortError := s.runs.AbortWaiting(ctx, push.Run, model.SummaryNoPush)
	if abortError != nil && !errors.Is(abortError, model.ErrConflict) {
		return errors.Join(abortError, s.remote.Discard(ctx, push.Project, push.Run))
	}
	return errors.Join(fmt.Errorf("the push of run %s completed after its deadline: %w", push.Run, model.ErrConflict),
		s.remote.Discard(ctx, push.Project, push.Run))
}

// Drop drops what a push of a run that no longer waits left (B66): its refs.
func (s *IntakeService) Drop(ctx context.Context, run model.Run) error {
	return s.remote.Discard(ctx, run.ProjectID, run.ID)
}

// consolidateIfNeeded asks for the repository's packs to be merged once they are more than
// consolidationPacks: an event, the accept, not a timer (B1). The push is taken whatever this
// answers; a failure is recorded, and the next accept asks again.
func (s *IntakeService) consolidateIfNeeded(ctx context.Context, project uuid.UUID) {
	we := wideevent.FromContext(ctx)
	packs, err := s.remote.PackCount(project)
	if err != nil {
		we.Err("git.consolidation_error", err)
		return
	}
	if packs <= consolidationPacks {
		return
	}
	we.Int("git.packs", packs)
	if err := s.consolidations.RequestConsolidation(ctx, project); err != nil {
		we.Err("git.consolidation_error", err)
	}
}

// Reaccept finishes the accept of a queued run whose push a stopped server took but did not
// accept (B66); a run with nothing to accept is left as it is.
func (s *IntakeService) Reaccept(ctx context.Context, run model.Run) error {
	if !run.Pushed || run.Commit == "" || run.Tree == "" {
		return nil
	}
	return s.remote.Accept(ctx, run.ProjectID, run.ID, model.Snapshot{Commit: run.Commit, Tree: run.Tree}, true)
}
