package testapplication

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/livewire/postgresadapter"
	"github.com/govengers/telemetry"
	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/authentication"
	"github.com/govengers/builder/internal/blobs"
	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/controller"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/process"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/runlog"
	"github.com/govengers/builder/internal/server"
	"github.com/govengers/builder/internal/service"
)

// MaximumPackBytes bounds a push to a test application.
const MaximumPackBytes = 16 << 20

// Script is what a fake sandbox does with a job: it writes the command's output and answers how
// the command ended. It runs until ctx ends at the latest.
type Script func(ctx context.Context, job model.Job, log io.Writer) model.Termination

// Sandboxes is a container runtime for the tests of the layers above it: a job's command is
// not run, the test's Script answers for it.
type Sandboxes struct {
	mutex       sync.Mutex
	script      Script
	createError error
	measured    model.Sandbox // what a failing Create answers it measured
	onCreate    func(job model.Job)
	jobs        []model.Job
	removed     []uuid.UUID
	live        map[uuid.UUID]bool // created and not removed since
	removeError map[uuid.UUID]error
	digests     map[string]string // an image's digest other than DigestOf, "" for an image not held
	imageError  error             // what an Image that pulls answers (FailImage)
	onDigest    func(ctx context.Context, image string)
}

// OnDigest calls hook with every LocalImageDigest before it answers; a hook that blocks until ctx
// ends is a runtime that hangs.
func (s *Sandboxes) OnDigest(hook func(ctx context.Context, image string)) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.onDigest = hook
}

// Ends is a Script whose command ends as termination says, without output.
func Ends(termination model.Termination) Script {
	return func(context.Context, model.Job, io.Writer) model.Termination { return termination }
}

// Exits is a Script whose command prints output and exits with code.
func Exits(output string, code int) Script {
	return func(_ context.Context, _ model.Job, log io.Writer) model.Termination {
		_, _ = io.WriteString(log, output) // the runlog writer fails only when closed
		return model.Termination{Kind: model.TerminationExited, ExitCode: code}
	}
}

// Blocks is a Script whose command prints output and runs until it is stopped: ctx ends.
func Blocks(output string, started chan<- uuid.UUID) Script {
	return func(ctx context.Context, job model.Job, log io.Writer) model.Termination {
		_, _ = io.WriteString(log, output) // the runlog writer fails only when closed
		started <- job.Run
		<-ctx.Done()
		return model.Termination{Kind: model.TerminationCancelled}
	}
}

// SetScript sets what the next commands do.
func (s *Sandboxes) SetScript(script Script) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.script = script
}

// FailCreate makes every Create fail with err.
func (s *Sandboxes) FailCreate(err error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.createError = err
}

// FailCreateAfter makes every Create fail with err, answering the steps measured before.
func (s *Sandboxes) FailCreateAfter(err error, measured model.Sandbox) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.createError, s.measured = err, measured
}

// OnCreate calls hook with every job before its sandbox is created.
func (s *Sandboxes) OnCreate(hook func(job model.Job)) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.onCreate = hook
}

// Jobs answers the jobs created so far.
func (s *Sandboxes) Jobs() []model.Job {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return append([]model.Job(nil), s.jobs...)
}

// Removed answers the runs whose sandboxes were removed.
func (s *Sandboxes) Removed() []uuid.UUID {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return append([]uuid.UUID(nil), s.removed...)
}

// FailImage makes every Image that has to pull fail with err after it said so in the log, as a
// pull that finds no image does.
func (s *Sandboxes) FailImage(err error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.imageError = err
}

// Image implements service.Sandboxes: the image's digest; an image the runtime does not hold
// (SetDigest with "") is pulled, which the log says, and answers DigestOf or FailImage's error.
func (s *Sandboxes) Image(_ context.Context, image string, log io.Writer) (string, error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if digest := s.digestOf(image); digest != "" {
		return digest, nil
	}
	_, _ = io.WriteString(log, "[builder] pulling the image "+image+"\n") // the runlog writer fails only when closed
	if s.imageError != nil {
		return "", s.imageError
	}
	return DigestOf(image), nil
}

// Create implements service.Sandboxes.
func (s *Sandboxes) Create(_ context.Context, job model.Job, _ io.Writer) (model.Sandbox, error) {
	s.mutex.Lock()
	hook := s.onCreate
	s.mutex.Unlock()
	if hook != nil {
		hook(job)
	}
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if s.createError != nil {
		return s.measured, s.createError
	}
	s.jobs = append(s.jobs, job)
	if s.live == nil {
		s.live = map[uuid.UUID]bool{}
	}
	s.live[job.Run] = true
	digest := job.ImageDigest // the image the caller resolved, as the real runtime runs it
	if digest == "" {
		digest = s.digestOf(job.Image)
	}
	if digest == "" {
		digest = DigestOf(job.Image) // pulled for the run
	}
	return model.Sandbox{Job: job, Container: "container-" + job.Run.String(), ImageDigest: digest}, nil
}

// Run implements service.Sandboxes.
func (s *Sandboxes) Run(ctx context.Context, sandbox model.Sandbox, log io.Writer) (model.Termination, error) {
	s.mutex.Lock()
	script := s.script
	s.mutex.Unlock()
	if script == nil {
		script = Exits("ok\n", 0)
	}
	return script(ctx, sandbox.Job, log), nil
}

// LeaveBehind makes the run's sandbox a leftover an earlier server left, whose removal fails
// with err until err is nil.
func (s *Sandboxes) LeaveBehind(run uuid.UUID, err error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if s.live == nil {
		s.live = map[uuid.UUID]bool{}
	}
	if s.removeError == nil {
		s.removeError = map[uuid.UUID]error{}
	}
	s.live[run] = true
	s.removeError[run] = err
}

// Remove implements service.Sandboxes.
func (s *Sandboxes) Remove(_ context.Context, run uuid.UUID) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if err := s.removeError[run]; err != nil {
		return err
	}
	s.removed = append(s.removed, run)
	delete(s.live, run)
	return nil
}

// pushedPacks is where the intake of a test application keeps the bodies of pushes, nil for none.
// packSweeper sweeps the kept bodies of pushes only where they are kept.
func packSweeper(options ExecutionOptions, runs *repository.RunRepository) service.PackSweeper {
	if options.PushedPacks == nil {
		return nil
	}
	return runs
}

func pushedPacks(options ExecutionOptions, runs *repository.RunRepository) service.PushedPacks {
	if options.PushedPacks == nil {
		return nil
	}
	return options.PushedPacks(runs)
}

// intakeRemote is the remote the intake of a test application works with.
func intakeRemote(options ExecutionOptions, remote *git.Repositories) service.Remote {
	if options.IntakeRemote != nil {
		return options.IntakeRemote(remote)
	}
	return remote
}

// waitingDeadline is the run's waiting deadline of a test application.
func waitingDeadline(options ExecutionOptions) time.Duration {
	if options.WaitingDeadline > 0 {
		return options.WaitingDeadline
	}
	return 10 * time.Minute
}

// DigestOf is the digest the fake runtime reports for an image.
func DigestOf(image string) string {
	sum := sha256.Sum256([]byte(image))
	return "sha256:" + hex.EncodeToString(sum[:])
}

// SetDigest makes the runtime hold image with digest from now on, as after a pull of a new
// version; "" makes it hold no such image.
func (s *Sandboxes) SetDigest(image, digest string) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if s.digests == nil {
		s.digests = map[string]string{}
	}
	s.digests[image] = digest
}

// digestOf is the digest the runtime holds for image, DigestOf unless SetDigest changed it.
func (s *Sandboxes) digestOf(image string) string {
	if digest, set := s.digests[image]; set {
		return digest
	}
	return DigestOf(image)
}

// LocalImageDigest implements service.Images: every image is held, with digestOf.
func (s *Sandboxes) LocalImageDigest(ctx context.Context, image string) (string, bool, error) {
	s.mutex.Lock()
	hook := s.onDigest
	s.mutex.Unlock()
	if hook != nil {
		hook(ctx, image)
	}
	if err := ctx.Err(); err != nil {
		return "", false, err
	}
	s.mutex.Lock()
	defer s.mutex.Unlock()
	digest := s.digestOf(image)
	return digest, digest != "", nil
}

// Leftovers implements service.Sandboxes: the runs whose sandbox was created and not removed
// since.
func (s *Sandboxes) Leftovers(context.Context) ([]model.Leftover, error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	leftovers := make([]model.Leftover, 0, len(s.live))
	for run := range s.live {
		leftovers = append(leftovers, model.Leftover{Run: run, Containers: []string{"container-" + run.String()}})
	}
	return leftovers, nil
}

// RemoveLeftover implements service.Sandboxes.
func (s *Sandboxes) RemoveLeftover(ctx context.Context, leftover model.Leftover) error {
	return s.Remove(ctx, leftover.Run)
}

// Execution is the git remote, the executor and the log stream of a test application.
type Execution struct {
	Mender        *service.LogMender
	DataDirectory string
	Remote        *git.Repositories
	Sandboxes     *Sandboxes
	Logs          *runlog.Logs
	Intake        *service.IntakeService
	Origins       *service.OriginService // nil without ExecutionOptions.Origin
	Executions    *service.ExecutionService
	Answers       *service.AnswerService
	Policy        string // the execution policy's fingerprint
	LogService    *service.LogService
	Dispatcher    *service.Dispatcher
	Git           *controller.GitController
	AgentObjects  *controller.AgentObjectsController
	AgentBlobs    *controller.AgentBlobsController
	BlobSweeper   *service.AgentBlobs
	LogStream     *controller.LogController
	// Housekeeping runs a pass when a test calls its Pass; nothing schedules it.
	Housekeeping        *service.HousekeepingService
	HousekeepingRecords *repository.HousekeepingRepository
	// Metrics is the registry the execution's services register on.
	Metrics *prometheus.Registry
}

// ExecutionOptions configure a test application's execution: the clock of the dispatcher's
// deadlines and the log stream's write timeout, zero for the real ones. Idle keeps the dispatcher
// from running, so a requested run stays as the test left it.
type ExecutionOptions struct {
	// Confirm is the dispatcher's DispatcherOptions.Confirm.
	Confirm func(ctx context.Context) error
	// Gate keeps a project's pushes and agents out until a catch-up is done with it (B166).
	Gate service.ProjectGate
	// Complete says whether a new leader has what the record names (B166), nil: it has.
	Complete func() bool
	// Assignable holds back runs from the agents (B166); Dispatched receives the dispatch.
	Assignable func(run, split uuid.UUID) bool
	Dispatched func(dispatch *service.AgentDispatch)
	// BlobBounds bound the files between agents, the server's without a disk floor when zero.
	BlobBounds model.BlobBounds
	// BlobsMaximumBytes bounds the files between agents together (B144), no bound when zero.
	BlobsMaximumBytes int64
	// SessionRefresh is how often a browser session re-checks its key and a held log stream its
	// identity, a minute when zero; SessionAge a session's lifetime, 12 hours when zero.
	SessionRefresh time.Duration
	SessionAge     time.Duration
	// SingleSignOn lets the application sign people in at a provider; its ExternalURL is the
	// test server's own.
	SingleSignOn     *authentication.SingleSignOnOptions
	Idle             bool
	WaitingDeadline  time.Duration
	AfterFunc        func(delay time.Duration, work func()) func() bool
	Now              func() time.Time // the clock of the intake and the answers from the record, nil for the real one
	DispatcherNow    func() time.Time // the dispatcher's clock, nil for the real one
	AnswerMaximumAge time.Duration    // zero for 7 days
	// TimeZone is the day of the fact records, their rollups and the live figures, UTC when nil;
	// a test that counts a day's runs on the real clock takes NoonZone, far from any midnight.
	TimeZone         *time.Location
	LookupDeadline   time.Duration // zero for the dispatcher's own
	ExecutionPolicy  string        // a fingerprint other than the test application's own
	LogWriteTimeout  time.Duration
	LogHead, LogTail int
	Slots            int
	// Registerer, when set, takes the execution's metrics in place of Metrics, which stays empty.
	Registerer prometheus.Registerer
	// SlotsChanged, when set, is told every change of the slots or of the runs waiting for one,
	// after the figures; it must not block.
	SlotsChanged func()
	// Retention is housekeeping's (B75), 30 days when zero;
	// HousekeepingNow its clock, nil for the real one.
	Retention       time.Duration
	HousekeepingNow func() time.Time
	// HousekeepingCopies, when set, is told of the logs housekeeping removes (B166).
	HousekeepingCopies interface{ FileRemoved(name string) }
	// CacheProjectMaximumBytes bounds a project's image caches; zero is the service's default.
	CacheProjectMaximumBytes int64
	// GitProgram is the git the repositories run, "git" when empty (a test's wrapper).
	GitProgram string
	// AgentExecution makes housekeeping see the server's data directory as agents execute
	// (EXECUTION=agent): the living projects' caches are the agents'.
	AgentExecution bool
	// RecoveryTimeout bounds the taking of a push after its client went, 30 s when zero;
	// KeepReserve is the part of it kept for keeping a push without a free count, the intake
	// service's default when zero: 6 s, but half of a window below 12 s.
	RecoveryTimeout time.Duration
	KeepReserve     time.Duration
	// IntakeWithTimeout is the intake service's WithTimeout.
	IntakeWithTimeout func(ctx context.Context, bound time.Duration) (context.Context, context.CancelFunc)
	// MaximumBaseRefs bounds the base refs, 50 when zero (B68).
	MaximumBaseRefs int
	// UploadHoldWait bounds an upload-pack's wait for the repository, 20 s when zero.
	UploadHoldWait time.Duration
	// IntakeRemote replaces the git remote the intake works with, for a test that watches or
	// steers it; nil for the real one.
	IntakeRemote func(remote *git.Repositories) service.Remote
	// Origin, when set, makes the server mirror its projects' origins, as cmd/server does (B112),
	// and its intake wait for a commit a fetch may bring (B113).
	Origin *OriginOptions
	// BeforeOpen is housekeeping's seam between the inspection and the opening of a directory.
	BeforeOpen func(name string)
	// RecordAttemptTimeout bounds the executor's writes of a start or a verdict; zero is its default.
	RecordAttemptTimeout time.Duration
	// AgentVerdictBackoff is the wait before an agent's verdict is written again, nil for the
	// server's backoff.
	AgentVerdictBackoff func(attempt int) time.Duration
	// DataDirectory is the data directory of a test that starts a second server on the first
	// one's (a restart); empty for one of the test's own.
	DataDirectory string
	// AgentRhythm is the agents' socket's timing; its zero fields take B82's.
	AgentRhythm controller.AgentRhythm
	// OnAgents dispatches the runs to agents (EXECUTION=agent, B83) instead of M1's executor;
	// AgentUnits is the planning of units runs on the agents (W11), nil for none.
	AgentUnits service.UnitsSource
	// UnitLogsLeft keeps the dispatcher from writing any units run's log: a test settles them
	// itself, as a server whose recovery has not come to them yet.
	UnitLogsLeft bool
	// AgentAfterFunc arms the agents' graces and backstops (B85), nil is time.AfterFunc.
	OnAgents       bool
	AgentAfterFunc func(delay time.Duration, work func()) func() bool
	// LogSource is the other servers' copies of a log, of a server with standbys (B163).
	LogSource service.LogSource
	// AgentStandbys wires the hub as of a server with standbys: its grace is AgentStandbyGrace.
	AgentStandbys bool
	// AgentImageWait bounds a run's wait for an agent that reported its image; zero is no wait,
	// since most fake agents report no pool.
	AgentImageWait time.Duration
	// AgentPullWait bounds a run's wait while an agent pulls its image; zero is no wait of its own.
	AgentPullWait time.Duration
	// ServerExecutes refuses every agent's hello with 4410, as a server with EXECUTION=server does.
	ServerExecutes bool
	// TreeBounds are B71's bounds of a workspace; zero takes 10000 files of MaximumPackBytes.
	TreeBounds model.TreeBounds
	// Trees replaces the git remote the run service counts trees in, for a test that holds or
	// slows a count; nil for the real one. CountTimeout bounds one count, 20 s when zero (B92).
	Trees        func(remote *git.Repositories) service.Trees
	CountTimeout time.Duration
	// RefuseFiles is a RunService of EXECUTION=server, which moves no files between parts (B140).
	RefuseFiles bool
	// PushHoldTimeout bounds a push's wait for its hold of the repository's objects, 20 s when
	// zero (B117).
	PushHoldTimeout time.Duration
	// MaximumPackBytes bounds a push, the package's MaximumPackBytes when zero.
	MaximumPackBytes int64
	// PushedPacks, when set, keeps the bodies of pushes in what it answers of the record, as a
	// server with standbys does (B167).
	PushedPacks func(record *repository.RunRepository) service.PushedPacks
}

// trees are the trees the run service counts in: the options' replacement, or the remote.
func trees(options ExecutionOptions, remote *git.Repositories) service.Trees {
	if options.Trees != nil {
		return options.Trees(remote)
	}
	return remote
}

// treeBounds are the options' bounds of a workspace, or the default's.
func treeBounds(options ExecutionOptions) model.TreeBounds {
	if options.TreeBounds == (model.TreeBounds{}) {
		return model.TreeBounds{MaximumFiles: 10000, MaximumBytes: MaximumPackBytes}
	}
	return options.TreeBounds
}

// registerer is what the execution's metrics register on: options' Registerer, else Metrics.
func (e *Execution) registerer(options ExecutionOptions) prometheus.Registerer {
	if options.Registerer != nil {
		return options.Registerer
	}
	return e.Metrics
}

// newRemote is the execution of a test application with its data directory and its git remote,
// which the run service pins with and counts in before the rest exists.
func newRemote(t *testing.T, options ExecutionOptions) *Execution {
	t.Helper()
	data := options.DataDirectory
	if data == "" {
		data = t.TempDir()
	}
	execution := &Execution{DataDirectory: data, Sandboxes: &Sandboxes{}, Metrics: telemetry.NewRegistry()}
	holds, err := git.NewHoldMetrics(execution.registerer(options), server.Namespace)
	require.NoError(t, err)
	execution.Remote, err = git.New(&git.Options{
		Runner: process.Exec{}, Program: cmp.Or(options.GitProgram, "git"), DataDirectory: data, MaximumPackBytes: cmp.Or(options.MaximumPackBytes, MaximumPackBytes), MaximumBaseRefs: options.MaximumBaseRefs,
		HoldMetrics: holds, UploadHoldWait: options.UploadHoldWait, KeepPacks: options.PushedPacks != nil,
	})
	require.NoError(t, err)
	require.NoError(t, execution.Remote.Prepare())
	return execution
}

// serverSandboxes is the server's container runtime as the services get it: none under the
// agents, as cmd/server wires them (EXECUTION=agent, W8g), so the tested shape is production's.
func (e *Execution) serverSandboxes(options ExecutionOptions) service.Sandboxes {
	if options.OnAgents {
		return nil
	}
	return e.Sandboxes
}

// serverImages is the answers' image lookup: none under the agents, as serverSandboxes.
func (e *Execution) serverImages(options ExecutionOptions) service.Images {
	if options.OnAgents {
		return nil
	}
	return e.Sandboxes
}

// newExecutors builds the services that execute a run and answer one from the record, under one
// execution policy.
func (e *Execution) newExecutors(t *testing.T, application *Application, repositories *Repositories, options ExecutionOptions) {
	t.Helper()
	metrics := e.registerer(options)
	bounds := treeBounds(options)
	e.Policy = model.ExecutionPolicy{Sandbox: []string{"--fake"}, WorkspaceBytes: bounds.MaximumBytes, WorkspaceFiles: bounds.MaximumFiles}.Fingerprint()
	if options.ExecutionPolicy != "" {
		e.Policy = options.ExecutionPolicy
	}
	var err error
	e.Executions, err = service.NewExecutionService(&service.ExecutionServiceOptions{
		RunService: application.Runs, Remote: e.Remote, Sandboxes: e.serverSandboxes(options), Logs: e.Logs, DataDirectory: e.DataDirectory,
		ExecutionPolicy: e.Policy, Leadership: application.leadership(), RecordAttemptTimeout: options.RecordAttemptTimeout,
		Emitter: application.Events, Registerer: metrics, Namespace: server.Namespace,
	})
	require.NoError(t, err)
	maximumAge := options.AnswerMaximumAge
	if maximumAge == 0 {
		maximumAge = 7 * 24 * time.Hour
	}
	var executors service.Executors = service.ServerExecutors{Images: e.serverImages(options), Policy: e.Policy}
	if options.OnAgents { // the connected agents that reported the image, as cmd/server wires them (B83)
		executors = application.Agents
	}
	e.Answers, err = service.NewAnswerService(&service.AnswerServiceOptions{
		RunService: application.Runs, RunRepository: repositories.Runs, Remote: e.Remote, Executors: executors, Logs: e.Logs,
		Blobs:   e.blobStore(t),
		Emitter: application.Events, MaximumAge: maximumAge, Now: options.Now, Registerer: metrics, Namespace: server.Namespace,
	})
	require.NoError(t, err)
}

// owesLog asks the dispatcher, made after the log service, which logs are still owed.
func (e *Execution) owesLog(run uuid.UUID) bool {
	return e.Dispatcher != nil && e.Dispatcher.OwesLog(run)
}

// settleSplit has the dispatcher, made after the log service, look at an ended split run.
func (e *Execution) settleSplit(run uuid.UUID) {
	if e.Dispatcher != nil {
		e.Dispatcher.SettleSplit(run)
	}
}

// newExecution wires the execution on its data directory and git remote, which execution holds
// already: the run service pins and counts trees in that remote (B92).
func newExecution(t *testing.T, application *Application, repositories *Repositories, options ExecutionOptions, execution *Execution) *Execution {
	t.Helper()
	metrics := execution.registerer(options)
	var err error
	execution.Logs, err = runlog.New(&runlog.Options{DataDirectory: execution.DataDirectory, Head: options.LogHead, Tail: options.LogTail})
	require.NoError(t, err)
	execution.newExecutors(t, application, repositories, options)
	execution.Intake, err = service.NewIntakeService(&service.IntakeServiceOptions{
		PushedPacks: pushedPacks(options, repositories.Runs), Gate: options.Gate,
		RunService: application.Runs, Failures: execution.Executions, ProjectRepository: repositories.Projects, Remote: intakeRemote(options, execution.Remote),
		Consolidations: repositories.Housekeeping, Registerer: metrics, Namespace: server.Namespace, WaitingDeadline: waitingDeadline(options), Now: options.Now,
		RecoveryTimeout: options.RecoveryTimeout, KeepReserve: options.KeepReserve, WithTimeout: options.IntakeWithTimeout, Leadership: application.leadership(),
		PushHoldTimeout: options.PushHoldTimeout, Origins: execution.newOrigins(t, application, repositories, options),
	})
	require.NoError(t, err)
	execution.serveLogs(t, application, options, metrics)
	pool := application.Pool
	feed, err := postgresadapter.NewListener(&postgresadapter.ListenerOptions{
		Connect: func(ctx context.Context) (*pgx.Conn, error) {
			return pgx.ConnectConfig(ctx, pool.Config().ConnConfig.Copy())
		},
	})
	require.NoError(t, err)
	deadline, slots := cmp.Or(options.WaitingDeadline, 10*time.Minute), cmp.Or(options.Slots, 4)
	execution.Dispatcher, err = service.NewDispatcher(&service.DispatcherOptions{
		Mender:     execution.Mender,
		UnitLogs:   execution.newUnitLogs(t, application, repositories, options),
		RunService: application.Runs, IntakeService: execution.Intake, ExecutionService: execution.Executions, AnswerService: execution.Answers, Sandboxes: execution.serverSandboxes(options),
		Logs: execution.Logs, ChangeFeed: application.feed(feed), Emitter: application.Events, Slots: slots, WaitingDeadline: deadline,
		Registerer: metrics, Namespace: server.Namespace, Now: options.DispatcherNow, AfterFunc: options.AfterFunc, Agents: application.agentDispatch(t, options, execution, metrics),
		Observers: []service.RunObserver{application.Figures, application.Facts}, SlotsChanged: func() {
			application.Figures.SlotsChanged()
			if options.SlotsChanged != nil {
				options.SlotsChanged()
			}
		},
		LookupDeadline: options.LookupDeadline, Leadership: application.leadership(), Confirm: options.Confirm,
	})
	require.NoError(t, err)
	if execution.Origins != nil {
		execution.runOrigins(t, application)
	}
	room := service.NewRoomLedger(execution.DataDirectory)
	execution.BlobSweeper = execution.newRemoteControllers(t, application.Keys, repositories.RunBlobs, room, options)
	execution.LogStream, err = controller.NewLogController(&controller.LogControllerOptions{LogService: execution.LogService, WriteTimeout: options.LogWriteTimeout, Holder: application.Identities})
	require.NoError(t, err)
	retention := options.Retention
	if retention == 0 {
		retention = 30 * 24 * time.Hour
	}
	execution.Housekeeping, err = service.NewHousekeepingService(&service.HousekeepingServiceOptions{
		Record: repositories.Housekeeping, Remote: execution.Remote, Sandboxes: execution.serverSandboxes(options), ExecutionService: execution.Executions, Logs: execution.Logs,
		Reconciled: execution.Dispatcher.AwaitReconciled, DataDirectory: execution.DataDirectory, Retention: retention,
		Room: room, Blobs: execution.BlobSweeper, PushedPacks: packSweeper(options, repositories.Runs), Registerer: metrics, Namespace: server.Namespace, Now: options.HousekeepingNow, BeforeOpen: options.BeforeOpen, CacheProjectMaximumBytes: options.CacheProjectMaximumBytes, ServerExecutes: !options.AgentExecution && !options.OnAgents,
		BlobsMaximumBytes: options.BlobsMaximumBytes, Copies: options.HousekeepingCopies,
	})
	require.NoError(t, err)
	execution.HousekeepingRecords = repositories.Housekeeping
	return execution
}

// AwaitIntake answers a run with ref once its intake decided it (B92): queued, or finished
// errored. It takes the intake itself when the dispatcher is idle or has not begun it, else
// awaits the dispatcher's in the record: an intake's event may be one that only found another
// under way.
func (a *Application) AwaitIntake(t *testing.T, run uuid.UUID) *model.Run {
	t.Helper()
	current, err := a.Runs.ByID(t.Context(), run)
	require.NoError(t, err)
	if current.State != model.RunStateWaiting {
		return current
	}
	_, err = a.Execution.Intake.Reconcile(t.Context(), *current)
	// another intake of the run is under way, or decided it first
	if !errors.Is(err, service.ErrPushInFlight) && !errors.Is(err, model.ErrConflict) {
		require.NoError(t, err)
	}
	require.Eventually(t, func() bool {
		current, err = a.Runs.ByID(t.Context(), run)
		return err == nil && current.State != model.RunStateWaiting
	}, AwaitDeadline, 10*time.Millisecond, "its intake decides it")
	return current
}

// newRemoteControllers wires the routes of git's protocol, the push of a run and what an agent
// on another host fetches its objects from (B134), and those of the files between agents (B144).
func (e *Execution) newRemoteControllers(t *testing.T, keys *service.KeyService, records service.RunBlobs, room *service.RoomLedger, options ExecutionOptions) *service.AgentBlobs {
	t.Helper()
	var err error
	e.Git, err = controller.NewGitController(&controller.GitControllerOptions{IntakeService: e.Intake, MaximumPackBytes: cmp.Or(options.MaximumPackBytes, MaximumPackBytes)})
	require.NoError(t, err)
	objects, err := service.NewAgentObjects(&service.AgentObjectsOptions{KeyService: keys, Holdings: e.Dispatcher, Repositories: e.Remote, Gate: options.Gate})
	require.NoError(t, err)
	e.AgentObjects, err = controller.NewAgentObjectsController(objects)
	require.NoError(t, err)
	store, err := blobs.NewStore(filepath.Join(e.DataDirectory, blobs.DirectoryName))
	require.NoError(t, err)
	// Without options.BlobBounds of the test's: the server's, but no floor under the machine's free disk.
	if options.BlobBounds == (model.BlobBounds{}) {
		options.BlobBounds = model.DefaultBlobBounds()
		options.BlobBounds.DiskFloor = 0
	}
	agentBlobs, err := service.NewAgentBlobs(&service.AgentBlobsOptions{
		KeyService: keys, Assignments: e.Dispatcher, Record: records, Store: store, Room: room, Bounds: options.BlobBounds, Gate: options.Gate,
		Complete: options.Complete,
	})
	require.NoError(t, err)
	e.AgentBlobs, err = controller.NewAgentBlobsController(agentBlobs)
	require.NoError(t, err)
	return agentBlobs
}

// blobStore is the files between agents of the application's data directory.
func (e *Execution) blobStore(t *testing.T) *blobs.Store {
	t.Helper()
	store, err := blobs.NewStore(filepath.Join(e.DataDirectory, blobs.DirectoryName))
	require.NoError(t, err)
	return store
}

// newUnitLogs writes the logs of units runs (B128), whatever executes, as cmd/server wires it.
func (e *Execution) newUnitLogs(t *testing.T, application *Application, repositories *Repositories, options ExecutionOptions) *service.UnitLogService {
	t.Helper()
	if options.UnitLogsLeft {
		return nil
	}
	units, err := repository.NewRunUnitRepository(&repository.RunUnitRepositoryOptions{Pool: application.Pool})
	require.NoError(t, err)
	written, err := service.NewUnitLogService(&service.UnitLogServiceOptions{
		RunRepository: repositories.Runs, RunUnitRepository: units, Logs: e.Logs, Emitter: application.Events, Leadership: application.leadership(), Mender: e.Mender,
	})
	require.NoError(t, err)
	return written
}

// serveLogs wires the logs' readers, with the mender of a server with standbys (B163).
func (e *Execution) serveLogs(t *testing.T, application *Application, options ExecutionOptions, metrics prometheus.Registerer) {
	t.Helper()
	var err error
	if options.AgentStandbys {
		e.Mender, err = service.NewLogMender(e.Logs, options.LogSource)
		require.NoError(t, err)
	}
	e.LogService, err = service.NewLogService(&service.LogServiceOptions{
		RunService: application.Runs, Units: application.UnitViews, Logs: e.Logs, Leadership: application.leadership(), Registerer: metrics,
		Namespace: server.Namespace, LogOwed: e.owesLog, SettleSplit: e.settleSplit, Mender: e.Mender,
	})
	require.NoError(t, err)
}
