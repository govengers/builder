package service

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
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
	// DropPushed drops the refs of a push that is not to be taken, Unbased are the runs of the
	// project whose push is here without a base (B167).
	DropPushed(ctx context.Context, project, run uuid.UUID, stray model.PushedRefs) error
	PushedRefs(ctx context.Context, project, run uuid.UUID) (model.PushedRefs, error)
	Unbased(ctx context.Context, project uuid.UUID) (map[uuid.UUID]bool, error)
	// PublishBase names the base of an accepted push, once its run is queued (B167).
	PublishBase(ctx context.Context, project, run uuid.UUID, tree string) error
	RetireBases(ctx context.Context, project uuid.UUID, open func(ctx context.Context, runs []uuid.UUID) (map[uuid.UUID]bool, error)) error
	Unpin(ctx context.Context, project, run uuid.UUID) error
	// Hold takes a shared hold of the project's objects for a span of git work (B117).
	Hold(ctx context.Context, project uuid.UUID, kind model.HoldKind) (context.Context, func(), error)
	// HoldWithin is Hold with its wait bounded, model.ErrObjectsCollected past it (a push, B117);
	// WindowEnd when the window this server runs on the project ends at the latest.
	HoldWithin(ctx context.Context, project uuid.UUID, kind model.HoldKind, within time.Duration) (context.Context, func(), error)
	WindowEnd(project uuid.UUID) (time.Time, bool)
	Discard(ctx context.Context, project, run uuid.UUID) error
	Checkout(ctx context.Context, project uuid.UUID, commit, workspace string) (string, error)
	TreeOf(ctx context.Context, project uuid.UUID, commit string) (string, error)
	// Cut writes, for each of keeps, the tree of what it accepts of tree, and its commit P (B141).
	Cut(ctx context.Context, project uuid.UUID, tree string, keeps []func(name string) bool) ([]model.CutTree, error)
	// Pin holds a commit under a run's id until the run's files go (B75).
	Pin(ctx context.Context, project, run uuid.UUID, commit string) error
	SnapshotCommit(ctx context.Context, project uuid.UUID, tree string) (string, error)
	// SnapshotCommitID is the id SnapshotCommit answers, computed without writing anything.
	SnapshotCommitID(tree string) (string, error)
	// PackOf writes a body of the run's push made from the repository, Replay takes a body into
	// it (B167).
	PackOf(ctx context.Context, project, run uuid.UUID, commit string, output io.Writer) (string, error)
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
	// InterruptInput, when set, ends a read of the push's body that waits for a client that went
	// silent (the HTTP server's read deadline set to now): receive-pack's end does not end it, and
	// os/exec waits for the read that copies the body into git, so without it the receive would
	// outlive its context until the client sent more or the connection's own deadline.
	InterruptInput func()
	// release ends the push's registration against the run's deadline (Authenticate, Done).
	release func()
	// gone ends with the push's request: its body is made for no client that left (B167).
	gone <-chan struct{}
	// stages are what its receive measured (B8), queued with its run whenever its intake is taken.
	stages model.Stages
}

// PushedPacks is the record of the bodies of pushes (B167).
type PushedPacks interface {
	PackChunks
	// KeepPushedPack writes the header of a push kept for a count.
	KeepPushedPack(ctx context.Context, project, run uuid.UUID, pack model.PushedPack) error
	PushedPack(ctx context.Context, run uuid.UUID) (model.PushedPack, error)
	// KeptPushes are the pushes the record holds, oldest first, each page read within page.
	KeptPushes(ctx context.Context, page repository.PageBound) ([]repository.KeptPush, error)
}

// PushDuration bounds one push from its authentication to its admission, upload included: a
// pack of 500 MiB needs time, and a push that began before its run's deadline may finish after
// it (B66).
const PushDuration = 30 * time.Minute

// defaultPushHoldTimeout bounds a push's wait for its hold of the repository's objects: a push
// that cannot take it within it is refused as under maintenance before receive-pack reads a byte
// (B117).
const defaultPushHoldTimeout = 20 * time.Second

// IntakeService takes the pushed snapshot of a run (B10, B64 to B66): it authenticates the push
// by the run's token, lets git's receive-pack take it under the server's hook, reads the commit
// and tree itself and queues the run.
type IntakeService struct {
	recoveryTimeout time.Duration
	within          func(ctx context.Context, bound time.Duration) (context.Context, context.CancelFunc)
	reserve         time.Duration // of the recovery window, for keepForCount
	pushHoldTimeout time.Duration
	runs            *RunService
	projects        *repository.ProjectRepository
	remote          Remote
	consolidations  Consolidations
	pushes          *prometheus.CounterVec
	packs           prometheus.Histogram
	failures        FailureCounter
	origins         CommitOrigins // nil: no run waits for a commit
	record          PushedPacks   // nil: no standby replays a push
	gate            ProjectGate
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
	leader   Leadership
	// countLater takes the intake of a landed push whose count found no free count (B92), or whose
	// planning failed (B143): the dispatcher's, nil while none runs. waitingCounts are those pushes,
	// by run, so the later intake holds them to the same push duration (B66).
	countLater    func(run uuid.UUID)
	waitingCounts map[uuid.UUID]Push
	// planning are the waiting runs whose planning at their queue failed in this leading period
	// (B143).
	planning map[uuid.UUID]planningTries
}

// OnCountWaiting names who takes the intake of a landed push whose count found no free count
// within its taking (B92); nil when nobody does any more.
func (s *IntakeService) OnCountWaiting(then func(run uuid.UUID)) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.countLater = then
}

// planningWait is how long the run's next planning at its queue is still to wait (B143).
func (s *IntakeService) planningWait(run uuid.UUID) time.Duration {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return max(0, s.planning[run].notBefore.Sub(s.clock()))
}

// NewPeriod starts another leading period: what failed to plan before it counts anew (B143).
func (s *IntakeService) NewPeriod() {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	clear(s.planning)
}

// admission is the lock of one run's pushes, a channel so a wait can end with its context, and
// how many hold or wait for it.
type admission struct {
	held  chan struct{}
	users int
	after []func() // called once nobody holds or waits for the admission any more
}

// ErrAwaitsOrigin answers the intake of a run with ref whose commit a fetch of the origin may
// still bring (B113): the fetch's end takes the intake again, the run's deadline ends the wait.
var ErrAwaitsOrigin = errors.New("the run waits for a fetch of its project's origin")

// CommitOrigins are the fetches of the projects' origins as the intake of a run with ref waits for
// them (OriginService, B113).
type CommitOrigins interface {
	Mirrors() error
	Register(project, run uuid.UUID) OriginTicket
	Await(run uuid.UUID, generation int64, ticket OriginTicket) OriginAnswer
	News(run uuid.UUID) (failure string, news bool)
	Told(run uuid.UUID, failure string)
	Waiting() []uuid.UUID
	Waits(run uuid.UUID) (model.CommitWait, bool)
	Forget(run uuid.UUID)
}

// ErrPushKept answers Reconcile, on a server with standbys, for a run whose push the record holds
// while its ref is not here: it is neither queued nor without a push, so its deadline does not end
// it for want of one (B167). The catch-up brings the ref, or ends the run.
var ErrPushKept = errors.New("the run's push is kept and not here yet")

// TryAdmit takes the run's admission if nobody has it and no push of the run is registered, and
// answers the function that lets it go; it never waits (B167).
func (s *IntakeService) TryAdmit(run uuid.UUID) (release func(), admitted bool) {
	release, err := s.admit(context.Background(), run, false)
	return release, err == nil
}

// ErrPushInFlight answers Reconcile while a push of the run is being taken: that push decides.
var ErrPushInFlight = errors.New("a push of the run is in flight")

// FailureCounter counts a run that ended errored before its command ran, by the class of its
// failure (ExecutionService: sandbox_failures_total, B63): the intake's refusals of a tree count
// there as an execution's do.
type FailureCounter interface {
	CountFailure(cause error)
}

// IntakeServiceOptions are the dependencies of an IntakeService; all are required.
type IntakeServiceOptions struct {
	RunService        *RunService
	Failures          FailureCounter
	ProjectRepository *repository.ProjectRepository
	Remote            Remote
	Consolidations    Consolidations
	Registerer        prometheus.Registerer
	Namespace         string
	WaitingDeadline   time.Duration    // positive: how long a run waits for its push (B66)
	PushHoldTimeout   time.Duration    // optional: a push's wait for its hold (B117), 20 s
	Now               func() time.Time // nil: time.Now
	// RecoveryTimeout bounds the taking of a push after its client went, its accept's retries
	// included; 30 s when zero.
	RecoveryTimeout time.Duration
	// WithTimeout gives that taking and the making of a push's body their bounds, context.WithTimeout
	// when nil.
	WithTimeout func(ctx context.Context, bound time.Duration) (context.Context, context.CancelFunc)
	// KeepReserve is the part of a push's recovery window kept for keeping a push that found no
	// free count (B92); defaultKeepReserve of RecoveryTimeout when zero. Tests with a short window
	// set their own, so the keep's git calls never race a busy runner.
	KeepReserve time.Duration
	// Leadership, when set, fences the taking's writes and makes a client's push wait for the
	// leader before it writes (B81).
	Leadership Leadership
	// Origins, when set, brings commits a run with ref names before its project's mirror has them
	// (B113); without it such a run is errored at once.
	Origins CommitOrigins
	// PushedPacks, when set, keeps a body of every push that queues a run for the standbys, and
	// its base ref is written only after the queue's commit (B167).
	PushedPacks PushedPacks
	// Gate, when set, keeps the pushes of a project out until the server has caught up with it
	// (B166).
	Gate ProjectGate
}

// NewIntakeService fails without a dependency or when its metric is registered already.
func NewIntakeService(options *IntakeServiceOptions) (*IntakeService, error) {
	if options == nil || options.RunService == nil || options.Failures == nil || options.ProjectRepository == nil || options.Remote == nil || options.Consolidations == nil ||
		options.Registerer == nil || options.WaitingDeadline <= 0 {
		return nil, errors.New("intake service: RunService, Failures, ProjectRepository, Remote, Consolidations, Registerer and a positive WaitingDeadline are required")
	}
	pushes := prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: options.Namespace, Subsystem: "git", Name: "pushes_total",
		Help: "Pushes the git remote received, by outcome: accepted, refused (by the hook), late (the run was cancelled meanwhile), waiting (landed, its tree waits for a free count), maintenance (refused by an object collection's window, B117) or failed.",
	}, []string{"outcome"})
	packs := prometheus.NewHistogram(prometheus.HistogramOpts{
		Namespace: options.Namespace, Subsystem: "git", Name: "push_bytes",
		Help:    "The bytes of an accepted push's request, its pack and commands (design B68: in proportion to the change).",
		Buckets: prometheus.ExponentialBuckets(1024, 4, 11), // 1 KiB to 1 GiB, beyond the 500 MiB bound of a pack
	})
	for _, collector := range []prometheus.Collector{pushes, packs} {
		if err := options.Registerer.Register(collector); err != nil {
			return nil, fmt.Errorf("intake service: register metrics: %w", err)
		}
	}
	recoveryTimeout := cmp.Or(options.RecoveryTimeout, defaultRecoveryTimeout)
	if options.KeepReserve < 0 || options.KeepReserve >= recoveryTimeout {
		return nil, fmt.Errorf("intake service: KeepReserve %s must lie within RecoveryTimeout %s", options.KeepReserve, recoveryTimeout)
	}
	reserve := cmp.Or(options.KeepReserve, defaultKeepReserve(recoveryTimeout))
	if options.PushedPacks != nil {
		reserve += packBudget // the body's making is kept free of the count (B167)
	}
	within := options.WithTimeout
	if within == nil {
		within = context.WithTimeout
	}
	return &IntakeService{
		within:     within,
		admissions: map[uuid.UUID]*admission{}, waitingCounts: map[uuid.UUID]Push{}, planning: map[uuid.UUID]planningTries{}, deadline: options.WaitingDeadline, now: options.Now, stopping: make(chan struct{}),
		recoveryTimeout: recoveryTimeout, reserve: reserve, pushHoldTimeout: cmp.Or(options.PushHoldTimeout, defaultPushHoldTimeout),
		runs: options.RunService, projects: options.ProjectRepository, remote: options.Remote, consolidations: options.Consolidations, pushes: pushes, packs: packs, failures: options.Failures, leader: options.Leadership, origins: options.Origins, record: options.PushedPacks, gate: cmp.Or(options.Gate, ProjectGate(openGate{})),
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
	case s.clock().After(waitingDeadline(*waiting, s.deadline)):
		// A push that begins after its run's deadline is refused (B66); the deadline cancels the
		// run.
		return refuse("the run's waiting deadline passed")
	}
	return Push{Project: project.ID, Run: run, Deadline: waitingDeadline(*waiting, s.deadline), Began: s.clock(), release: release}, nil
}

// waitingDeadline is when a waiting run's wait for its push or its intake ends (B66): wait after
// its request, or, when a collection's window refused it, that window's end plus the drain's
// bound, whichever is later (B117).
func waitingDeadline(run model.Run, wait time.Duration) time.Time {
	deadline := run.CreatedAt.Add(wait)
	if run.MaintenanceUntil != nil && run.MaintenanceUntil.Add(collectionDrain).After(deadline) {
		return run.MaintenanceUntil.Add(collectionDrain)
	}
	return deadline
}

// MoveDeadline moves the waiting deadline of run past the end of the window this server runs in
// its project's repository, recording that end on the run and in run (B66, B117); it answers
// whether the deadline moved. A window that ends before the recorded end moves nothing.
func (s *IntakeService) MoveDeadline(ctx context.Context, run *model.Run) (bool, error) {
	until, running := s.remote.WindowEnd(run.ProjectID)
	if !running || (run.MaintenanceUntil != nil && !run.MaintenanceUntil.Before(until)) {
		return false, nil
	}
	if err := s.runs.RecordMaintenance(ctx, run.ID, until); err != nil {
		return false, err
	}
	run.MaintenanceUntil = &until
	wideevent.FromContext(ctx).Time("run.maintenance_until", until)
	return true, nil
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

// Advertise writes the refs a push of the run sees (B68). With standbys they are read under the
// run's admission and written once it is let go, so a slow client holds nothing.
func (s *IntakeService) Advertise(ctx context.Context, push Push, output io.Writer) error {
	if err := s.gate.Ready(push.Project); err != nil {
		return &model.MaintenanceError{Until: s.clock().Add(time.Second)} // the git route's 503
	}
	if s.record == nil {
		return s.remote.Advertise(ctx, push.Project, output)
	}
	advertised, err := s.advertisedUnderAdmission(ctx, push)
	if err != nil {
		return err
	}
	_, err = output.Write(advertised)
	return err
}

// advertisedUnderAdmission is the advertisement of a run that waits: it waits out a push or an
// intake of the run under way, and a run that no longer waits then, or was cancelled meanwhile, is
// shown nothing, its push refused as at its authentication.
func (s *IntakeService) advertisedUnderAdmission(ctx context.Context, push Push) ([]byte, error) {
	unlock, err := s.admit(ctx, push.Run, true)
	if err != nil {
		return nil, err
	}
	defer unlock()
	var advertised bytes.Buffer
	if err := s.remote.Advertise(ctx, push.Project, &advertised); err != nil {
		return nil, err
	}
	run, err := s.runs.ByID(ctx, push.Run)
	if err != nil {
		return nil, err
	}
	if run.State != model.RunStateWaiting {
		wideevent.FromContext(ctx).String("authn.reason", "the run waits for no push")
		return nil, auth.ErrUnauthenticated
	}
	return advertised.Bytes(), nil
}

// storedTip is the commit of the push the record holds of the run, empty for none.
func (s *IntakeService) storedTip(ctx context.Context, run uuid.UUID) (string, error) {
	kept, err := s.record.PushedPack(ctx, run)
	if errors.Is(err, model.ErrNotFound) {
		return "", nil
	}
	return kept.Tip, err
}

// heldToRecord holds a waiting run's refs to its stored push, the only truth about a push with
// standbys (B167): a ref that names another commit, every ref without a header, is dropped, so it
// is never advertised, counted, queued or made into a header. So "told no" and "not queued" hang
// on one fact, and no cleanup after a failure has to succeed. recorded says whether the record
// holds a push. The caller holds the run's admission.
func (s *IntakeService) heldToRecord(ctx context.Context, project, run uuid.UUID) (recorded bool, err error) {
	tip, err := s.storedTip(ctx, run)
	if err != nil {
		return false, err
	}
	refs, err := s.remote.PushedRefs(ctx, project, run)
	if err != nil {
		return false, err
	}
	var stray model.PushedRefs
	if refs.Pushed != tip {
		stray.Pushed = refs.Pushed
	}
	if refs.Accepted != tip {
		stray.Accepted = refs.Accepted
	}
	if stray == (model.PushedRefs{}) {
		return tip != "", nil
	}
	return tip != "", s.remote.DropPushed(ctx, project, run, stray)
}

// admitWaiting admits the push to its run, which must still wait: an earlier push of the same
// token may have queued it meanwhile (B62, B66).
func (s *IntakeService) admitWaiting(ctx context.Context, push Push) (func(), error) {
	unlock, err := s.admit(ctx, push.Run, true)
	if err != nil {
		return nil, err
	}
	// Admitted again under the lock.
	if current, err := s.runs.ByID(ctx, push.Run); err != nil || current.State != model.RunStateWaiting {
		unlock()
		s.pushes.WithLabelValues("late").Inc()
		wideevent.FromContext(ctx).String("git.push", "late")
		return nil, errors.Join(err, fmt.Errorf("push to run %s, which no longer waits: %w", push.Run, model.ErrConflict))
	}
	return unlock, nil
}

// clearStrays is heldToRecord before a push is received, with standbys only.
func (s *IntakeService) clearStrays(ctx context.Context, push Push) error {
	if s.record == nil {
		return nil
	}
	_, err := s.heldToRecord(ctx, push.Project, push.Run)
	if err != nil {
		s.pushes.WithLabelValues("failed").Inc()
	}
	return err
}

// Receive lets receive-pack take the push and, when it created the run's ref, queues the run
// with the commit and tree the repository holds (B66). A push the hook refused leaves the run
// waiting; its refusal is in the report receive-pack wrote.
func (s *IntakeService) Receive(ctx context.Context, push Push, input io.Reader, output io.Writer) error {
	we := wideevent.FromContext(ctx)
	if err := s.gate.Ready(push.Project); err != nil {
		return s.refuseForMaintenance(ctx, push, err)
	}
	// The push's whole budget bounds the wait for the run's admission too.
	ctx, cancelBudget := context.WithDeadline(ctx, push.Began.Add(PushDuration))
	defer cancelBudget()
	unlock, err := s.admitWaiting(ctx, push)
	if err != nil {
		return err
	}
	defer unlock()
	if err := s.clearStrays(ctx, push); err != nil {
		return err
	}
	// The hold covers receive-pack only: what the push landed is taken with holds of its own
	// (B117), so the held context ends with it.
	held, release, err := s.remote.HoldWithin(ctx, push.Project, model.HoldPush, s.pushHoldTimeout)
	if err != nil {
		return s.refuseForMaintenance(ctx, push, err)
	}
	if header, encoded := input.(HeaderReader); encoded {
		if err := header.ReadHeader(); err != nil {
			release()
			s.pushes.WithLabelValues("failed").Inc()
			return fmt.Errorf("%w: %w", model.ErrInvalid, err)
		}
	}
	counted := &packMeter{reader: input}
	endBody, receiveError := s.receive(held, push, counted, output)
	gone, waited := s.endBodyRead(ctx, release, endBody, receiveError == nil)
	if receiveError == nil && counted.count <= int64(len(flushPacket)) {
		// git's probe of a large push: a flush and nothing else, no command to take.
		we.String("git.push", "probe")
		return nil
	}
	if receiveError != nil {
		// The ref may have landed before receive-pack was cut off (a client that went while it
		// reported): it is taken all the same, so a retry finds the run queued.
		we.Err("git.receive_error", receiveError)
	}
	push.gone = gone
	recovering, stopRecovering := s.recovery(ctx, waited)
	defer stopRecovering()
	received := s.clock()
	push.stages = model.Stages{PushBegan: &push.Began, PushReceived: &received, PackBytes: new(counted.count), PackObjects: counted.objects()}
	queued, err := s.take(recovering, push, s.keepReserve(), true)
	if err == nil || errors.Is(err, model.ErrConflict) {
		s.LeftWaiting(push.Run) // the run left waiting: no landed push of it waits for a count
	}
	// The answer keeps a push that found no free count within what is left of the same window:
	// receive-pack has ended, so the client hears nothing until the request ends, and the whole
	// silent tail stays within one recovery window (docs/cli.md: the CLI's stall bound is above it).
	answered := s.answer(recovering, push, queued, err, receiveError)
	if receiveError != nil {
		// Taken or not: what the client got of the report is not all of it.
		return errors.Join(answered, fmt.Errorf("%w: %w", ErrReportCut, receiveError))
	}
	return answered
}

// ErrNotTaken is a push whose ref landed and whose run was not taken: its answer must not end as
// a success, whatever receive-pack told git and however it ended (B66).
var ErrNotTaken = errors.New("the push's ref landed and its run was not taken")

func notTakenOf(err error) error { return fmt.Errorf("%w: %w", ErrNotTaken, err) }

// packBudget bounds the making of a push's body and the writing of its chunks, tries again
// included (B167); it comes on top of the recovery window.
const packBudget = 15 * time.Second

// ErrNotKept is a push whose body could not be stored for the standbys: it is not queued.
var ErrNotKept = errors.New("the push could not be stored for the standbys")

// ErrReportCut is a push whose receive-pack did not end well: its report may be cut short.
var ErrReportCut = errors.New("receive-pack ended without finishing its report")

// ErrKeptOtherwise is a push of another commit than the one the record keeps for its run: the
// push fails, since a standby that leads would run the kept one.
var ErrKeptOtherwise = errors.New("the run's push is kept with another commit")

// keptPush says whether the record holds the run's push already (B167). One of another commit is
// ErrKeptOtherwise: a retry brought something else, and the run's refs with it are dropped.
func (s *IntakeService) keptPush(ctx context.Context, push Push, snapshot model.Snapshot) (bool, error) {
	if s.record == nil {
		return false, nil
	}
	kept, err := s.record.PushedPack(ctx, push.Run)
	switch {
	case errors.Is(err, model.ErrNotFound):
		return false, nil
	case err != nil:
		return false, err
	case kept.Tip != snapshot.Commit:
		conflict := fmt.Errorf("%w: run %s has %s, not %s", ErrKeptOtherwise, push.Run, kept.Tip, snapshot.Commit)
		return false, errors.Join(conflict, s.remote.Discard(ctx, push.Project, push.Run))
	}
	return true, nil
}

// headerFor is the header to write with the queue of the run's push (B167): nil when the record
// has it already, else one of a body made from the repository, so it brings all that the queued
// commit needs beyond its parent.
func (s *IntakeService) headerFor(ctx context.Context, push Push, snapshot model.Snapshot) (*model.PushedPack, error) {
	if s.record == nil {
		return nil, nil //nolint:nilnil // no header to write is an answer
	}
	if kept, err := s.keptPush(ctx, push, snapshot); err != nil || kept {
		return nil, err
	}
	bounded, cancel := s.packing(ctx, push.gone)
	defer cancel()
	var pack model.PushedPack
	// A failure for a passing reason is tried again within the budget.
	if _, err := retry(bounded, func() error {
		var err error
		pack, err = s.makeBody(bounded, push, snapshot)
		return err
	}, func(error) bool { return false }); err != nil {
		return nil, fmt.Errorf("%w: run %s: %w", ErrNotKept, push.Run, err)
	}
	// The request or the server may have ended while the chunks were committed: looked at once
	// more before the header, whose commit is the decision and cannot be given up.
	if err := bounded.Err(); err != nil {
		return nil, fmt.Errorf("%w: run %s: %w", ErrNotKept, push.Run, err)
	}
	return &pack, nil
}

// makeBody is one try of the body of the run's push: made from the repository and written, all
// its chunks in one transaction.
func (s *IntakeService) makeBody(ctx context.Context, push Push, snapshot model.Snapshot) (model.PushedPack, error) {
	receive := uuid.Must(uuid.NewV7())
	var pack model.PushedPack
	err := s.record.WritePushedPack(ctx, receive, func(chunk func([]byte) error) error {
		body := newPackWriter(chunk)
		parent, made := s.remote.PackOf(ctx, push.Project, push.Run, snapshot.Commit, body)
		var written error
		pack, written = body.finish()
		pack.Parent = parent
		return errors.Join(made, written)
	})
	pack.ReceiveID, pack.Tip, pack.Tree = receive, snapshot.Commit, snapshot.Tree
	return pack, err
}

// packing is ctx bounded by packBudget and ended by the server's stop and by gone, the end of the
// push's request.
func (s *IntakeService) packing(ctx context.Context, gone <-chan struct{}) (context.Context, context.CancelFunc) {
	bounded, cancel := s.within(ctx, packBudget)
	s.endsWith(bounded, cancel, gone)
	return bounded, cancel
}

// endsWith cancels bounded at the server's stop and at gone, the end of the push's request: at
// once when the request has ended already.
func (s *IntakeService) endsWith(bounded context.Context, cancel context.CancelFunc, gone <-chan struct{}) {
	select {
	case <-gone:
		cancel()
	default:
	}
	go func() {
		defer func() { _ = recover() }() // CON-001: a panic here only ends the watch
		select {
		case <-s.stopping:
			cancel()
		case <-gone:
			cancel()
		case <-bounded.Done():
		}
	}()
}

// receive runs receive-pack on the push's body through a pipe the intake owns: os/exec then never
// waits for a read of the body, which a silent client holds. It answers once receive-pack ended,
// with the end of the body's read, which the caller must run (endBodyRead): the read may still be
// under way then, and nothing may read the body once the handler returned.
func (s *IntakeService) receive(ctx context.Context, push Push, input io.Reader, output io.Writer) (endBody bodyEnd, err error) {
	interrupt := push.InterruptInput
	if interrupt == nil {
		interrupt = func() {}
	}
	reader, writer, err := os.Pipe()
	if err != nil {
		return func(context.Context, context.Context) (bool, time.Duration) { return false, 0 }, fmt.Errorf("a pipe for receive-pack: %w", err)
	}
	copied := make(chan struct{})
	go func() {
		defer close(copied)
		_, _ = io.Copy(writer, input) // its end is receive-pack's: an error ends the copy, the pack's checks say the rest
		_ = writer.Close()
	}()
	// A copy still running when receive-pack is gone is ended: a write by the reader's close
	// (EPIPE), a read of the body by the interrupt, once waiting ends.
	endBody = func(waiting, request context.Context) (cutPresent bool, waited time.Duration) {
		_ = reader.Close()
		select {
		case <-copied:
			return false, 0
		default:
		}
		began := time.Now()
		select {
		case <-copied:
			return false, time.Since(began)
		case <-waiting.Done():
		}
		present := request.Err() == nil // asked before the interrupt, which ends it
		interrupt()
		<-copied
		return present, time.Since(began)
	}
	// A panic ends the copy at once. A context's end ends receive-pack (git is interrupted), so
	// the caller's end covers it.
	returned := false
	defer func() {
		if !returned {
			ended, cancel := context.WithCancel(ctx)
			cancel()
			endBody(ended, ended)
		}
	}()
	err = s.remote.Receive(ctx, push.Project, push.Run, reader, output)
	returned = true
	return endBody, err
}

// bodyEnd ends the read of a push's body that may still run when receive-pack is gone: it waits
// for it until waiting ends, then interrupts it, and says whether it cut off a client whose
// request had not ended, and how long it waited, zero where the read had ended already.
type bodyEnd func(waiting, request context.Context) (cutPresent bool, waited time.Duration)

// bodyEndWait is how long a push that receive-pack took well waits for the end of its body:
// receive-pack is done with the pack's last byte, and the closing chunk of a large push may still
// be on its way, on a busy host or a slow link.
const bodyEndWait = 3 * time.Second

// endBodyRead releases the hold, which covers receive-pack only, ends the read of the push's
// body, and answers what says from here on that the client left: the request's end. It answers
// nil where this server cut off, on a push receive-pack took well, the body of a client that had
// not left: the request's context ends with that read, and says nothing of the client then. After
// a receive-pack that did not end well the read is interrupted at once. waited is how long the
// client has heard nothing for it.
func (s *IntakeService) endBodyRead(request context.Context, release func(), endBody bodyEnd, tookWell bool) (gone <-chan struct{}, waited time.Duration) {
	release()
	wait := time.Duration(0)
	if tookWell {
		wait = bodyEndWait
	}
	waiting, cancel := context.WithTimeout(request, wait)
	defer cancel()
	s.endsWith(waiting, cancel, nil)
	cutPresent, waited := endBody(waiting, request)
	if cutPresent && tookWell {
		return nil, waited
	}
	return request.Done(), waited
}

// HeaderReader is a push's body with a header of its own, a gzip stream's: Receive reads it once
// the push holds the repository, before receive-pack starts, so a push a window refuses reads no
// byte and a body that is no such stream is refused as invalid (B117).
type HeaderReader interface {
	io.Reader
	ReadHeader() error
}

// refuseForMaintenance answers a push whose hold failed: one a collection's window kept out is a
// model.MaintenanceError naming the window's end, which it records on the run, so its waiting
// deadline moves past it (B66, B117). A window this server no longer runs ended meanwhile: the
// push may try again at once.
func (s *IntakeService) refuseForMaintenance(ctx context.Context, push Push, err error) error {
	if !errors.Is(err, model.ErrObjectsCollected) {
		s.pushes.WithLabelValues("failed").Inc()
		return err
	}
	until, running := s.remote.WindowEnd(push.Project)
	if !running {
		until = s.clock().Truncate(time.Second).Add(time.Second)
	}
	s.pushes.WithLabelValues("maintenance").Inc()
	we := wideevent.FromContext(ctx)
	we.String("git.push", "maintenance").Time("git.maintenance_until", until)
	// Through the leadership's fence like the intake's other writes: a paused server answers the
	// 503 and writes nothing (B81).
	writes, release := fence(ctx, s.leader)
	defer release()
	if err := s.runs.RecordMaintenance(writes, push.Run, until); err != nil {
		// The answer stands: a push tried again before the run's own deadline still lands.
		we.Err("run.maintenance_error", err).Bool("degraded", true)
	}
	return &model.MaintenanceError{Until: until}
}

// answer is the push's answer to the take of what it landed: taken, refused by the hook, late,
// waiting for a free count (B92), or failed.
func (s *IntakeService) answer(ctx context.Context, push Push, queued *model.Run, err, receiveError error) error {
	we := wideevent.FromContext(ctx)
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
	case errors.Is(err, ErrNoCount) || planningFailed(err):
		// The push landed, but no count was free within its taking, or the planning of its queue
		// failed: the snapshot is kept, and the run's intake is taken again later, as a run with
		// ref's is (B92, B143). The keep's duration against its reserve shows whether the reserve
		// holds on the host (B92).
		outcome := "waiting for a count"
		if planningFailed(err) {
			outcome = "waiting for its planning"
			we.Err("run.planning_error", err)
		}
		keeping := time.Now()
		err := s.keepForCount(ctx, push)
		we.Duration("git.keep_duration", time.Since(keeping)).Duration("git.keep_reserve", s.keepReserve())
		if errors.Is(err, model.ErrConflict) {
			s.pushes.WithLabelValues("late").Inc()
			we.String("git.push", "late")
			return nil
		}
		if err != nil {
			s.pushes.WithLabelValues("failed").Inc()
			return notTakenOf(err)
		}
		s.pushes.WithLabelValues("waiting").Inc()
		we.String("git.push", outcome)
		return nil
	case err != nil:
		s.pushes.WithLabelValues("failed").Inc()
		return notTakenOf(err)
	}
	s.recordAccepted(we, push.stages)
	we.String("git.push", "accepted").String("run.commit", queued.Commit).String("run.tree", queued.Tree).String("run.state", string(queued.State))
	return nil
}

// recordAccepted counts an accepted push and records its size (B8).
func (s *IntakeService) recordAccepted(we *wideevent.Event, stages model.Stages) {
	s.pushes.WithLabelValues("accepted").Inc()
	s.recordSize(we, stages)
}

// recordSize records the size of a push whose run its intake took (B8): at once, or, for a push
// that waited for a count, when its later intake decided the run.
func (s *IntakeService) recordSize(we *wideevent.Event, stages model.Stages) {
	if stages.PackBytes != nil {
		s.packs.Observe(float64(*stages.PackBytes))
		we.Int64("git.push_bytes", *stages.PackBytes)
	}
	if stages.PackObjects != nil {
		we.Int64("git.push_objects", *stages.PackObjects)
	}
}

// keepForCount moves a landed push's snapshot to refs/accepted, out of the advertisement, without
// a base (its tree is not counted yet), and hands the run's intake to countLater. Its time is what
// is left of the taking's window (ctx): the taking's wait for a free count and its count end
// keepReserve before that window does.
func (s *IntakeService) keepForCount(keeping context.Context, push Push) error {
	snapshot, err := s.remote.Snapshot(keeping, push.Project, push.Run)
	if err != nil {
		return err
	}
	if _, err := retry(keeping, func() error { return s.remote.Accept(keeping, push.Project, push.Run, snapshot, false) }, func(error) bool { return false }); err != nil {
		return errors.Join(ErrNotAccepted, err)
	}
	// The same final check of the push's duration as on the direct path (B66): an overdue push is
	// refused, its run cancelled and its refs dropped.
	if s.overdue(push) {
		return s.refuse(keeping, push)
	}
	if err := s.keepHeader(keeping, push, snapshot); err != nil {
		return err
	}
	s.mutex.Lock()
	s.waitingCounts[push.Run] = push
	later := s.countLater
	s.mutex.Unlock()
	if later != nil {
		later(push.Run)
	}
	return nil
}

// writeBaseOnceQueued writes the base ref that waited for the queue's commit (B167). One that
// keeps failing is Reaccept's at the next start.
func (s *IntakeService) writeBaseOnceQueued(ctx context.Context, push Push, snapshot model.Snapshot) {
	if s.record == nil {
		return // accepted with its base already
	}
	publish := func() error { return s.remote.PublishBase(ctx, push.Project, push.Run, snapshot.Tree) }
	if _, err := retry(ctx, publish, func(error) bool { return false }); err != nil {
		wideevent.FromContext(ctx).Err("git.base_error", err).Bool("degraded", true)
		return
	}
	s.retireBases(ctx, push.Project)
}

// keepHeader writes the header of a push kept for a count (B167): its client is told it landed.
func (s *IntakeService) keepHeader(ctx context.Context, push Push, snapshot model.Snapshot) error {
	writes, release := fence(ctx, s.leader)
	defer release()
	header, err := s.headerFor(writes, push, snapshot)
	if err != nil || header == nil {
		return err
	}
	return s.record.KeepPushedPack(writes, push.Project, push.Run, *header)
}

// AwaitingCommit are the runs that wait for a fetch of their origin.
func (s *IntakeService) AwaitingCommit() []uuid.UUID {
	if s.origins == nil {
		return nil
	}
	return s.origins.Waiting()
}

// LeftWaiting forgets what a waiting run waited for, a commit or the landed push for a free count:
// the run left
// `waiting`, whichever way (queued by its intake or a retried push, finished, cancelled).
func (s *IntakeService) LeftWaiting(run uuid.UUID) {
	if s.origins != nil {
		s.origins.Forget(run)
	}
	s.mutex.Lock()
	defer s.mutex.Unlock()
	delete(s.waitingCounts, run)
	delete(s.planning, run)
}

// waitingCount is the push a run's intake takes: the landed push that waits for a free count, with
// its start and deadline, so the take holds it to its push duration (B66); else the run's ref as
// a stopped server left it.
func (s *IntakeService) waitingCount(run model.Run) Push {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if push, waits := s.waitingCounts[run.ID]; waits {
		return push
	}
	return Push{Project: run.ProjectID, Run: run.ID}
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

// countWindow is the part of a taking's window (ctx's deadline) its wait for a free count and its
// count may use: all but reserve, which stays for keeping a push that found no free count
// (keepForCount), so count and keep together end within the one window. The count itself keeps
// its own timeout within it; the window's end cutting it is a count out of time (RunService). A
// ctx without a deadline, or no reserve, is not shortened.
func countWindow(ctx context.Context, reserve time.Duration) (context.Context, context.CancelFunc) {
	deadline, bounded := ctx.Deadline()
	if !bounded || reserve <= 0 {
		return context.WithCancel(ctx)
	}
	return context.WithDeadline(ctx, deadline.Add(-reserve))
}

// keepReserve is the part of a push's recovery window kept for keepForCount (KeepReserve), 6 s
// of the default 30 s; the rest is the count's (its slot wait and its 20 s timeout).
func (s *IntakeService) keepReserve() time.Duration { return s.reserve }

// defaultKeepReserve is the keep's part of a recovery window: a tenth, but at least keepFloor,
// and never more than half the window, which stays the count's. The keep is a read of the pushed
// ref and one ref transaction: milliseconds on an idle host, up to 0.1 s on builder's sandbox
// under a full test suite, more than 4.5 s once on a CI runner under heavy parallel -race load
// (B92).
func defaultKeepReserve(recoveryTimeout time.Duration) time.Duration {
	return max(recoveryTimeout/keepShare, min(keepFloor, recoveryTimeout/2))
}

// keepShare: a tenth of the recovery window is kept for keepForCount unless KeepReserve says otherwise.
const keepShare = 10

// keepFloor is the least a keep gets of a long enough window: above the slowest keep measured,
// while the default window's count keeps 24 s, its own 20 s timeout and 4 s for the read before
// it and its wait for a slot (7 s before). A count that fits is never cut for the keep (review of
// PR #30) outranks a wider margin for a rare slow keep; a slot wait over 4 s ends the count at the
// window, and the push is kept and counted later with its whole timeout. The push's wide event
// carries both durations to measure it on real hosts (B92).
const keepFloor = 6 * time.Second

// defaultRecoveryTimeout bounds taking a push after its client went (B66).
const defaultRecoveryTimeout = 30 * time.Second

// RecoveryTimeout is how long one taking of a push may take, its accept's retries included.
func (s *IntakeService) RecoveryTimeout() time.Duration { return s.recoveryTimeout }

// ErrNotAccepted is a push that landed but whose accept failed for as long as its taking could
// try (B66, B68).
var ErrNotAccepted = errors.New("the push could not be accepted")

// recovery is the context of taking a push once the request may be gone: the request's values,
// at most recoveryTimeout less waited, and ended by the server's shutdown (Stop). waited is the
// client's silence before it, so the whole silent tail stays within one window (docs/cli.md).
func (s *IntakeService) recovery(ctx context.Context, waited time.Duration) (context.Context, func()) {
	budget := s.recoveryTimeout - waited
	if s.record != nil {
		budget += packBudget // the body's making comes on top of the count and the queue (B167)
	}
	recovering, cancel := s.within(context.WithoutCancel(ctx), budget)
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

// IntakeOutcome is what a run's intake decided: the run as the record holds it after the intake,
// queued or ended, or none when it decided nothing.
type IntakeOutcome struct {
	Run *model.Run
}

// Decided says whether the intake decided the run.
func (o IntakeOutcome) Decided() bool { return o.Run != nil }

// Queued says whether the intake queued the run; a split run runs at once (B136).
func (o IntakeOutcome) Queued() bool {
	return o.Run != nil && o.Run.State != model.RunStateWaiting && !o.Run.State.Ended()
}

// Ended says whether the intake ended the run (B92): nothing is left to try again (B66).
func (o IntakeOutcome) Ended() bool { return o.Run != nil && o.Run.State.Ended() }

// Reconcile takes a waiting run's intake (B66, B92) and answers what it decided: the run queued,
// or ended (a count that ran out of time, a tree over the bounds, a commit the repository lacks),
// or nothing (a pushed run without its push stays waiting). It never waits for
// another intake of the run: then it answers ErrPushInFlight and that intake decides. It never
// waits for the leader either: its callers (the establishment's reconciliation, a deadline, the
// dispatcher's intake of a run) run on a context the leadership admitted and fenced, and the
// establishment runs before the server leads (B81); a pause ends it.
func (s *IntakeService) Reconcile(ctx context.Context, run model.Run) (IntakeOutcome, error) {
	return s.ReconcileWhile(ctx, run, func() bool { return true })
}

// claimKey is the context key of ReconcileWhile's owns.
type claimKey struct{}

// claimed answers errDeadlineLost once the caller of the intake ctx belongs to lost its claim on
// the run; an intake without a claim to lose is never refused.
func claimed(ctx context.Context) error {
	if owns, found := ctx.Value(claimKey{}).(func() bool); found && !owns() {
		return errDeadlineLost
	}
	return nil
}

// ReconcileWhile is Reconcile for a caller that has a claim on the run and may lose it: owns is
// asked once the run is admitted, and again before each write that outlasts ctx (abandon); the
// loss of the leadership, which takes the claim, ends every other one with ctx. An intake without the claim touches nothing and
// answers errDeadlineLost.
func (s *IntakeService) ReconcileWhile(ctx context.Context, run model.Run, owns func() bool) (IntakeOutcome, error) {
	unlock, err := s.admit(ctx, run.ID, false)
	if err != nil {
		return IntakeOutcome{}, err
	}
	defer unlock()
	ctx = context.WithValue(ctx, claimKey{}, owns)
	if err := claimed(ctx); err != nil {
		return IntakeOutcome{}, err
	}
	if !run.Pushed {
		decided, err := s.takeRef(ctx, run)
		if err != nil {
			return IntakeOutcome{}, err
		}
		return IntakeOutcome{Run: decided}, nil
	}
	// run was read before the admission, so a push may have been taken since: a run that was queued
	// is not taken again. The queue would refuse one that runs or ended as a conflict, which drops
	// its refs. A cancelled run is taken: that drops what its push left.
	current, err := s.runs.ByID(ctx, run.ID)
	if err != nil {
		return IntakeOutcome{}, err
	}
	if current.State != model.RunStateWaiting && current.State != model.RunStateCancelled {
		s.LeftWaiting(run.ID)
		return IntakeOutcome{Run: current}, nil
	}
	if s.record != nil {
		// Only a push the record holds is taken (B167), and never made into one here: a ref that a
		// late hook writes after this look waits for the next one.
		recorded, err := s.heldToRecord(ctx, run.ProjectID, run.ID)
		if err != nil {
			return IntakeOutcome{}, err
		}
		if !recorded {
			s.LeftWaiting(run.ID)
			return IntakeOutcome{}, nil
		}
	}
	push := s.waitingCount(run)
	decided, err := s.take(ctx, push, 0, false) // it never keeps: its caller's whole window counts
	if err == nil {
		// A push that waited for a count is decided now: its size is recorded once, here; a run
		// whose push a stopped server left has none.
		s.recordSize(wideevent.FromContext(ctx), push.stages)
	}
	if err == nil || errors.Is(err, model.ErrConflict) {
		// decided, or no longer waiting: no landed push of the run waits for a count. A transient
		// failure keeps the push's start for the next try (B66).
		s.LeftWaiting(run.ID)
	}
	if errors.Is(err, model.ErrNotFound) {
		if s.record != nil { // past heldToRecord, so the record holds the push
			return IntakeOutcome{}, fmt.Errorf("%w: run %s", ErrPushKept, run.ID)
		}
		return IntakeOutcome{}, nil
	}
	if err != nil {
		return IntakeOutcome{}, err
	}
	return IntakeOutcome{Run: decided}, nil
}

// take reads the run's snapshot from the repository, never from the caller (B12), counts its
// tree (B92), accepts it (refs/accepted, and P(T) of its tree as a base for a tree within the
// bounds, B68) and queues the run with the totals and the stages of its push (B8); model.ErrNotFound when no push created the
// run's ref. A tree over B71's bounds or with a submodule is queued and finished errored in one
// transaction, never offered, and never becomes a base. A count that runs into its timeout ends
// the run errored and drops its refs (abandon). A push of a client (Began set) that began after
// its run's deadline or ran over PushDuration is refused and its run cancelled (B66): its ref is
// dropped and model.ErrConflict answered. A run that no longer waits (cancelled while its push
// ran) gets neither: its ref is dropped and model.ErrConflict answered (B65). The wait for a free
// count and the count end keepReserve before ctx does (Receive keeps that much for keepForCount;
// Reconcile never keeps and passes 0): a wait that ends there is ErrNoCount, the push kept for a
// later count, and so is a count that ends there before its own timeout when a reserve is kept; a
// count that ends at its own timeout, or at a deadline without a reserve, ran out of time. A
// client's push (awaitLeading) waits for the leader before it writes: a paused server writes
// nothing (B81), so the push's run is decided once it leads again, within the push's recovery
// window; past it the ref stays and the resume's reconciliation takes it. The reconciliation's
// taking waits for nothing: its fence ends it.
func (s *IntakeService) take(ctx context.Context, push Push, keepReserve time.Duration, awaitLeading bool) (*model.Run, error) {
	snapshot, err := s.remote.Snapshot(ctx, push.Project, push.Run)
	if err != nil {
		return nil, err
	}
	leading := func() error {
		if !awaitLeading {
			return nil
		}
		return awaitLeader(ctx, s.leader)
	}
	if err := leading(); err != nil {
		return nil, err
	}
	// A retry that brings another commit than the kept one is refused before it is counted, so it
	// neither ends the run nor replaces what the record holds (B167).
	if _, err := s.keptPush(ctx, push, snapshot); err != nil {
		return nil, err
	}
	if s.overdue(push) {
		return nil, s.refuse(ctx, push)
	}
	counting, stopCounting := countWindow(ctx, keepReserve)
	counted, err := s.runs.CountPushed(counting, push.Project, snapshot)
	windowEnded := counting.Err() != nil && ctx.Err() == nil // read before the stop cancels it
	stopCounting()
	if keepReserve > 0 && (errors.Is(err, ErrCountCut) || windowEnded && errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, model.ErrNotCounted)) {
		// The taking's window, not the count's own timeout, ended a count that got its slot late,
		// or the count's part of it ran out before the count answered (a slow snapshot read): that
		// is the server's load, not the tree's size. The push is kept and counted later with its
		// whole timeout, as when no count was free (B92); the cut stays on the push's event.
		wideevent.FromContext(ctx).Err("git.count_error", err)
		return nil, fmt.Errorf("%w: %w", ErrNoCount, err)
	}
	if errors.Is(err, model.ErrNotCounted) {
		return s.abandon(ctx, push, snapshot.Commit, err)
	}
	if err != nil {
		return nil, err
	}
	// The accept comes after the count and before the queuing (B66, B68, B92): P(T) and the base
	// ref of a tree within the bounds exist before the run is queued, and no base exists without
	// its count. It is tried again with backoff for as long as this taking may take (it is safe
	// to repeat); one that keeps failing leaves the run waiting with its pushed ref, for the
	// deadline's recovery.
	// With standbys the base waits for the queue's commit (B167): another push may lean on a base,
	// whose pack must then be in the record. P(T) itself is written by the accept either way.
	base := counted.Refusal == nil
	if err := s.accept(ctx, push, snapshot, base && s.record == nil); err != nil {
		return nil, err
	}
	if err := leading(); err != nil { // the count and the accept may have run into a pause
		return nil, err
	}
	// The count and the accept may have run past the push's duration: its budget is checked again
	// right before the run is queued (B66).
	if s.overdue(push) {
		return nil, s.refuse(ctx, push)
	}
	decided, err := s.queuePushed(ctx, push, snapshot, counted)
	if err != nil {
		return nil, err
	}
	if base {
		s.writeBaseOnceQueued(ctx, push, snapshot)
	}
	s.consolidateIfNeeded(ctx, push.Project)
	return decided, nil
}

// queuePushed cuts the inputs of the parts of the counted push's run and queues it, or refuses it
// when the cut ran past the push's duration. A run that no longer waits drops its ref.
func (s *IntakeService) queuePushed(ctx context.Context, push Push, snapshot model.Snapshot, counted TreeCount) (*model.Run, error) {
	writes, release := fence(ctx, s.leader) // a pause ends the write; the queue is idempotent (B66)
	defer release()
	parts, err := s.cutParts(writes, push.Run, snapshot, counted)
	if err != nil {
		return nil, err // the run waits on: its next try takes the pushed ref (B141)
	}
	// The cuts take from the push's duration too (B141): its budget is checked once more directly
	// before the run is queued.
	if s.overdue(push) {
		return nil, s.refuse(ctx, push)
	}
	var header *model.PushedPack
	if counted.Refusal == nil { // a refused tree makes no base and is not kept
		if header, err = s.headerFor(writes, push, snapshot); err != nil {
			return nil, err
		}
	}
	decided, err := s.decide(writes, push.Run, snapshot, counted, Arrival{Stages: push.stages, Parts: parts, Pack: header})
	if errors.Is(err, model.ErrConflict) {
		return nil, errors.Join(err, s.remote.Discard(ctx, push.Project, push.Run))
	}
	return decided, err
}

// takeRef is the intake of a run with ref (B69, B92), the same step a push takes, started by the
// change of its request's commit (the dispatcher's feed), never inside the request: it pins the
// commit (B75, B117: the request writes no ref), resolves the commit's tree, counts it by one walk
// within the bounds of counts, and queues the run with its tree and totals, or finishes it
// errored: a commit the repository lacks or an object that is no commit, a tree over the bounds or
// with a submodule, a count that ran into its timeout. A run that no longer waits is
// model.ErrConflict. A commit a fetch of the origin may still bring is waited for, ErrAwaitsOrigin
// (B113).
func (s *IntakeService) takeRef(ctx context.Context, run model.Run) (*model.Run, error) {
	current, err := s.stillWaiting(ctx, run.ID)
	if err != nil {
		return nil, err
	}
	// A window that runs moves the run's deadline past its end first, so the intake's holds may
	// wait it out (B117): its caller takes the intake again with the deadline moved.
	if moved, err := s.MoveDeadline(ctx, current); err != nil {
		return nil, err
	} else if moved {
		return nil, &model.MaintenanceError{Until: *current.MaintenanceUntil}
	}
	for changed := false; ; {
		decided, again, err := s.lookForCommit(ctx, run)
		if errors.Is(err, errMirrorChanged) && !changed {
			changed = true // looked for again at once; another change waits for the caller's backoff
			continue
		}
		if !again {
			return decided, err
		}
	}
}

// errMirrorChanged answers a look during which the project gained or lost its mirror (B113).
var errMirrorChanged = errors.New("the project's origin changed while the commit was looked for")

// lookForCommit is one look for the commit of a run with ref. In a project whose origin may still
// bring it, the run's wait is registered before the look, and a miss is put to Await, after the
// run is read again: nothing is requested for a run that waits no more (B113). again asks for
// another look.
func (s *IntakeService) lookForCommit(ctx context.Context, run model.Run) (decided *model.Run, again bool, err error) {
	_, fetchable, err := s.fetchable(ctx, run.ProjectID)
	if err != nil {
		return nil, false, err
	}
	var ticket OriginTicket
	if fetchable {
		ticket = s.origins.Register(run.ProjectID, run.ID)
	}
	decided, err = s.takeCommit(ctx, run)
	if !errors.Is(err, model.ErrCommitNotFound) {
		// decided, or left waiting by another's doing: the run has no wait anymore
		if (err == nil || errors.Is(err, model.ErrConflict)) && s.origins != nil {
			if err == nil && ticket.Waited() {
				s.recordOriginWait(ctx, run)
			}
			s.origins.Forget(run.ID)
		}
		return decided, false, err
	}
	if _, left := s.stillWaiting(ctx, run.ID); left != nil {
		return nil, false, left
	}
	// whether the origin may bring it, and its generation, as they are after the look: a project
	// that gained or lost a mirror meanwhile is looked into again (a last publication may have
	// brought the commit), and a fetch of a former origin answers nothing
	generation, mirrored, readError := s.fetchable(ctx, run.ProjectID)
	if readError != nil {
		return nil, false, readError
	}
	if mirrored != fetchable {
		return nil, false, errMirrorChanged
	}
	if !mirrored {
		decided, err = s.refuseRef(ctx, run, err)
		return decided, false, err
	}
	switch s.origins.Await(run.ID, generation, ticket) {
	case OriginAbsent:
		s.recordOriginWait(ctx, run)
		decided, err = s.refuseRef(ctx, run, err)
		return decided, false, err
	case OriginWaits:
		s.announceWait(ctx, run.ID)
		return nil, false, ErrAwaitsOrigin
	case OriginLookAgain:
	}
	return nil, true, nil
}

// stillWaiting reads the run of an intake of a run with ref: one that waits no more keeps no wait
// and no pin it never used, and is model.ErrConflict.
func (s *IntakeService) stillWaiting(ctx context.Context, id uuid.UUID) (*model.Run, error) {
	current, err := s.runs.ByID(ctx, id)
	if err != nil {
		return nil, err
	}
	if current.State != model.RunStateWaiting {
		if s.origins != nil {
			s.origins.Forget(id)
		}
		return nil, errors.Join(fmt.Errorf("the intake of run %s, which is %s: %w", id, current.State, model.ErrConflict),
			s.unpinCancelled(ctx, *current))
	}
	return current, nil
}

// announceWait tells the followers of a waiting run that why its commit is not there changed: the
// reason is the server's memory, so the run's row is written for its live reads to be taken again
// (B113). A failed write is made again by the next intake of the run.
func (s *IntakeService) announceWait(ctx context.Context, run uuid.UUID) {
	failure, news := s.origins.News(run)
	if !news {
		return
	}
	if err := s.runs.Announce(ctx, run); err != nil {
		wideevent.FromContext(ctx).Err("run.announce_error", err).Bool("degraded", true)
		return // told at the next intake that finds the run waiting
	}
	s.origins.Told(run, failure)
}

// recordOriginWait puts on the intake's event how long a run that waited for its commit took to
// be decided (B116).
func (s *IntakeService) recordOriginWait(ctx context.Context, run model.Run) {
	wideevent.FromContext(ctx).Float64("run.origin_wait_seconds", s.clock().Sub(run.CreatedAt).Seconds())
}

// fetchable says whether a fetch may bring a commit the project's repository lacks: the server
// mirrors, and the project has an origin with a default branch. generation is that origin's.
func (s *IntakeService) fetchable(ctx context.Context, id uuid.UUID) (generation int64, fetchable bool, err error) {
	mirrors := s.origins != nil && s.origins.Mirrors() == nil
	if !mirrors {
		return 0, false, nil
	}
	project, err := s.projects.ByID(ctx, id)
	if err != nil {
		return 0, false, err
	}
	return project.OriginGeneration, project.Mirrored() && project.DefaultBranch != nil, nil
}

// awaited is why the commit a run waits for is not there, as its wait has it.
func (s *IntakeService) awaited(run uuid.UUID) *model.CommitAwaitedError {
	cause := &model.CommitAwaitedError{}
	if s.origins != nil {
		cause.Wait, _ = s.origins.Waits(run)
	}
	return cause
}

// takeCommit is one look for the commit of a run with ref: pinned, its tree taken and the run
// decided, or model.ErrCommitNotFound and the run as it was.
func (s *IntakeService) takeCommit(ctx context.Context, run model.Run) (*model.Run, error) {
	// The pin first (B75, B117): a commit gone since the request is not in the repository.
	if err := s.runs.Pin(ctx, run.ProjectID, run.ID, run.Commit); err != nil {
		return nil, err
	}
	decided, err := s.takePinned(ctx, run)
	if err == nil {
		return decided, nil
	}
	// A run cancelled after its pin keeps no pin: whichever step then failed, the pin goes with the
	// run, not with its retention (B117).
	if current, readError := s.runs.ByID(ctx, run.ID); readError == nil {
		err = errors.Join(err, s.unpinCancelled(ctx, *current))
	}
	return decided, err
}

// takePinned is the intake of a run with ref after its pin: its tree, its count, its queue.
func (s *IntakeService) takePinned(ctx context.Context, run model.Run) (*model.Run, error) {
	tree, err := s.remote.TreeOf(ctx, run.ProjectID, run.Commit)
	if err != nil {
		return nil, err
	}
	counted, err := s.runs.CountTree(ctx, run.ProjectID, tree)
	if errors.Is(err, model.ErrNotCounted) {
		return s.abandon(ctx, Push{Project: run.ProjectID, Run: run.ID}, run.Commit, err)
	}
	if err != nil {
		return nil, err
	}
	snapshot := model.Snapshot{Commit: run.Commit, Tree: tree}
	parts, err := s.cutParts(ctx, run.ID, snapshot, counted)
	if err != nil {
		return nil, err
	}
	return s.decide(ctx, run.ID, snapshot, counted, Arrival{Parts: parts})
}

// refuseRef ends a run with ref whose commit the repository lacks errored (B69).
func (s *IntakeService) refuseRef(ctx context.Context, run model.Run, cause error) (*model.Run, error) {
	wideevent.FromContext(ctx).String("tree.refused", cause.Error())
	refused, refusal := s.runs.Refuse(ctx, run.ID, run.Commit, cause, model.Stages{})
	if refusal == nil {
		s.failures.CountFailure(cause)
	}
	return refused, refusal
}

// unpinCancelled drops the pin of a run with ref cancelled while it waited for its intake: it
// never ran, so nothing reads its commit (B117). The pin of a run that was queued stays with its
// retention (B75).
func (s *IntakeService) unpinCancelled(ctx context.Context, run model.Run) error {
	if run.Pushed || run.State != model.RunStateCancelled || run.QueuedAt != nil {
		return nil
	}
	return s.remote.Unpin(ctx, run.ProjectID, run.ID)
}

// decide queues a run with its snapshot, its tree's totals, and the parts cut for it and the stages
// of its push (B8) that arrival brings, or, for a refused tree, queues and finishes it errored in
// one transaction.
func (s *IntakeService) decide(ctx context.Context, run uuid.UUID, snapshot model.Snapshot, counted TreeCount, arrival Arrival) (*model.Run, error) {
	if counted.Refusal == nil {
		arrival.Totals = *counted.Totals
		queued, err := s.runs.QueueArrived(ctx, run, snapshot, arrival)
		if err == nil && queued.State == model.RunStateCancelled {
			// a newer run of its line was queued first (B142): the push is late
			return nil, fmt.Errorf("run %s is %s: %w", run, queued.Summary, model.ErrConflict)
		}
		if !planningFailed(err) || !s.planningOverdue(run) {
			return queued, err
		}
		wideevent.FromContext(ctx).Err("run.planning_error", err)
		ended, endError := s.runs.QueueUnplanned(ctx, run, snapshot, arrival)
		if endError != nil {
			return nil, fmt.Errorf("%w; its end: %w", err, endError)
		}
		return ended, nil
	}
	wideevent.FromContext(ctx).String("tree.refused", counted.Refusal.Error())
	refused, err := s.runs.QueueRefused(ctx, run, snapshot, counted, arrival.Stages)
	if err == nil {
		s.failures.CountFailure(counted.Refusal)
	}
	return refused, err
}

// planningOverdue notes a failed planning of the run's queue and says whether it has failed for
// planningPatience (B143): the run then ends errored instead of being tried again.
func (s *IntakeService) planningOverdue(run uuid.UUID) bool {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	now := s.clock()
	tries := s.planning[run]
	tries.planningFailedAt(now)
	s.planning[run] = tries
	return tries.overdue(now)
}

// abandon ends the run of push (a run with ref's own: no stages) whose count ran into its timeout
// errored (B92), with the stages its push measured (B8), and drops what its push left. Its
// writes are not left to its caller's deadline, which the count may have spent: every attempt
// has a fresh bounded context, tried again with backoff for at most abandonBudget, until the
// record holds the end, or its caller is cancelled (a pause of the establishment, a push's
// client that went) or lost its claim (ReconcileWhile), the server stops (Stop) or pauses (B81). Then the run is still waiting,
// and its deadline or the next reconciliation takes it again; a retry beyond those would hold up
// the establishment and the server's stop. Once the record holds the end the run is decided: a
// drop of its refs that fails is logged, degraded, never an error of the intake (its callers
// would take the run for undecided and try it again); the retention removes them (B75).
func (s *IntakeService) abandon(ctx context.Context, push Push, commit string, cause error) (*model.Run, error) {
	stoppable, stop := s.abandoning(ctx)
	defer stop()
	lasting, release := fence(stoppable, s.leader)
	defer release()
	var refused *model.Run
	attempts, err := retry(lasting, func() error {
		if err := claimed(lasting); err != nil {
			return err
		}
		attempt, cancel := context.WithTimeout(lasting, recordAttemptTimeout)
		defer cancel()
		var err error
		refused, err = s.runs.Refuse(attempt, push.Run, commit, cause, push.stages)
		return err
	}, finalError)
	if err == nil {
		s.failures.CountFailure(cause)
	}
	we := wideevent.FromContext(ctx)
	we.String("tree.refused", cause.Error())
	if attempts > 1 {
		we.Int("run.refuse_attempts", attempts)
	}
	if err != nil && !errors.Is(err, model.ErrConflict) {
		return nil, err
	}
	dropping, cancel := context.WithTimeout(lasting, recordAttemptTimeout)
	defer cancel()
	if discardError := s.remote.Discard(dropping, push.Project, push.Run); discardError != nil {
		// The run's id in the error: the start's reconciliation shares one event among its runs.
		we.Err("run.discard_error", fmt.Errorf("run %s: %w", push.Run, discardError)).Bool("degraded", true)
	}
	return refused, err
}

// abandonBudget bounds the tries of one abandon (three attempts and their backoff).
const abandonBudget = 3 * recordAttemptTimeout

// abandoning is abandon's context: ctx's values, ended by ctx's cancel but not by its deadline, by
// the server's stop (Stop), and after abandonBudget.
func (s *IntakeService) abandoning(ctx context.Context) (context.Context, func()) {
	lasting, cancel := context.WithTimeout(context.WithoutCancel(ctx), abandonBudget)
	done := make(chan struct{})
	go func() {
		defer func() { _ = recover() }() // CON-001: a panic here only ends the watch
		callerDone := ctx.Done()
		for {
			select {
			case <-s.stopping:
				cancel()
				return
			case <-callerDone:
				if !errors.Is(ctx.Err(), context.DeadlineExceeded) {
					cancel()
					return
				}
				callerDone = nil // the caller's deadline passed: the budget bounds the tries now
			case <-done:
				return
			}
		}
	}()
	return lasting, func() {
		close(done)
		cancel()
	}
}

// overdue says whether a push of a client (Began set) began after its run's deadline or ran
// over its duration (B66).
func (s *IntakeService) overdue(push Push) bool {
	return !push.Began.IsZero() && (push.Began.After(push.Deadline) || s.clock().After(push.Began.Add(PushDuration)))
}

// refuse cancels the run of an overdue push as its deadline says and drops the push (B66).
func (s *IntakeService) refuse(ctx context.Context, push Push) error {
	writes, release := fence(ctx, s.leader) // a pause ends the write (B81)
	defer release()
	_, abortError := s.runs.AbortWaiting(writes, push.Run, model.SummaryNoPush)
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
// accept (B66); a run with nothing to accept (a run with ref has no push) is left as it is. A
// queued run's tree was counted within the bounds, so its P(T) becomes a base (B92).
func (s *IntakeService) Reaccept(ctx context.Context, run model.Run) error {
	if !run.Pushed || run.Commit == "" || run.Tree == "" {
		return nil
	}
	if err := s.remote.Accept(ctx, run.ProjectID, run.ID, model.Snapshot{Commit: run.Commit, Tree: run.Tree}, true); err != nil {
		return err
	}
	s.retireBases(ctx, run.ProjectID)
	return nil
}

// ReacceptKept writes the base refs a stopped server did not get to (B167): with standbys a base
// follows the queue's commit. open are the queued and running runs; the runs the record holds a
// push of are looked at too, ended or not, since others may push on their trees. Each project's
// refs are listed once, and only a run whose base is missing, none retired, is accepted again,
// normally none: this runs before the server leads.
func (s *IntakeService) ReacceptKept(ctx context.Context, open []model.Run) []error {
	if s.record == nil {
		return nil // accepted with their bases before they were queued
	}
	runs := map[uuid.UUID]map[uuid.UUID]*model.Run{} // by project; nil for a run not read yet
	candidatesOf := func(project uuid.UUID) map[uuid.UUID]*model.Run {
		if runs[project] == nil {
			runs[project] = map[uuid.UUID]*model.Run{}
		}
		return runs[project]
	}
	var failures []error
	kept, err := s.record.KeptPushes(ctx, nil) // the start or resume it is part of has a bound
	if err != nil {
		failures = append(failures, err)
	}
	for _, push := range kept {
		candidatesOf(push.Project)[push.Run] = nil
	}
	for _, run := range open {
		if run.Pushed {
			candidatesOf(run.ProjectID)[run.ID] = &run
		}
	}
	for project, candidates := range runs {
		failures = append(failures, s.reacceptIn(ctx, project, candidates)...)
	}
	return failures
}

// reacceptIn accepts again the runs of candidates whose base the project's repository lacks.
func (s *IntakeService) reacceptIn(ctx context.Context, project uuid.UUID, candidates map[uuid.UUID]*model.Run) []error {
	unbased, err := s.remote.Unbased(ctx, project)
	if err != nil {
		return []error{fmt.Errorf("the bases of project %s: %w", project, err)}
	}
	var failures []error
	for id, run := range candidates {
		if !unbased[id] {
			continue
		}
		if run == nil {
			if run, err = s.runs.ByID(ctx, id); err != nil {
				failures = append(failures, err)
				continue
			}
		}
		if err := s.Reaccept(ctx, *run); err != nil {
			failures = append(failures, fmt.Errorf("accept the push of run %s again: %w", id, err))
		}
	}
	return failures
}

// KeepsPushes says whether the bodies of pushes are kept for standbys (B167).
func (s *IntakeService) KeepsPushes() bool { return s.record != nil }

// accept accepts a counted push, with its base for a tree within the bounds, tried again with
// backoff for as long as its taking may take, then keeps the bases bounded (B68, B92).
func (s *IntakeService) accept(ctx context.Context, push Push, snapshot model.Snapshot, base bool) error {
	attempts, err := retry(ctx, func() error { return s.remote.Accept(ctx, push.Project, push.Run, snapshot, base) }, func(error) bool { return false })
	if attempts > 1 {
		wideevent.FromContext(ctx).Int("git.accept_attempts", attempts)
	}
	if err != nil {
		return errors.Join(ErrNotAccepted, err)
	}
	if base {
		s.retireBases(ctx, push.Project)
	}
	return nil
}

// retireBases keeps the project's bases bounded once a new one was written (B68), keeping the base
// of every open run, its P(T) (B117). A failure leaves more bases than the bound until the next
// accept; it is recorded, never the push's failure.
func (s *IntakeService) retireBases(ctx context.Context, project uuid.UUID) {
	err := s.remote.RetireBases(ctx, project, func(ctx context.Context, runs []uuid.UUID) (map[uuid.UUID]bool, error) {
		return s.runs.OpenRunsAmong(ctx, project, runs)
	})
	if err != nil {
		wideevent.FromContext(ctx).Err("git.retire_error", err).Bool("degraded", true)
	}
}
