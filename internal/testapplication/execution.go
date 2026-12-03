package testapplication

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/livewire/postgresadapter"
	"github.com/govengers/telemetry"
	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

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
	onCreate    func(job model.Job)
	jobs        []model.Job
	removed     []uuid.UUID
	live        map[uuid.UUID]bool // created and not removed since
	removeError map[uuid.UUID]error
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
		return model.Sandbox{}, s.createError
	}
	s.jobs = append(s.jobs, job)
	if s.live == nil {
		s.live = map[uuid.UUID]bool{}
	}
	s.live[job.Run] = true
	return model.Sandbox{Job: job, Container: "container-" + job.Run.String(), ImageDigest: DigestOf(job.Image)}, nil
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
	DataDirectory string
	Remote        *git.Repositories
	Sandboxes     *Sandboxes
	Logs          *runlog.Logs
	Intake        *service.IntakeService
	Executions    *service.ExecutionService
	LogService    *service.LogService
	Dispatcher    *service.Dispatcher
	Git           *controller.GitController
	LogStream     *controller.LogController
	// Housekeeping runs a pass when a test calls its Pass; nothing schedules it.
	Housekeeping        *service.HousekeepingService
	HousekeepingRecords *repository.HousekeepingRepository
	// Metrics is the registry of the execution's metrics.
	Metrics *prometheus.Registry
}

// ExecutionOptions configure a test application's execution: the clock of the dispatcher's
// deadlines and the log stream's write timeout, zero for the real ones. Idle keeps the dispatcher
// from running, so a requested run stays as the test left it.
type ExecutionOptions struct {
	Idle             bool
	WaitingDeadline  time.Duration
	AfterFunc        func(delay time.Duration, work func()) func() bool
	Now              func() time.Time // the intake's clock, nil for the real one
	LogWriteTimeout  time.Duration
	LogHead, LogTail int
	Slots            int
	// Retention is housekeeping's (B75), 30 days when zero;
	// HousekeepingNow its clock, nil for the real one.
	Retention       time.Duration
	HousekeepingNow func() time.Time
	// RecoveryTimeout bounds the taking of a push after its client went, 30 s when zero.
	RecoveryTimeout time.Duration
	// MaximumBaseRefs bounds the base refs, 50 when zero (B68).
	MaximumBaseRefs int
	// IntakeRemote replaces the git remote the intake works with, for a test that watches or
	// steers it; nil for the real one.
	IntakeRemote func(remote *git.Repositories) service.Remote
	// BeforeOpen is housekeeping's seam between the inspection and the opening of a directory.
	BeforeOpen func(name string)
}

// newRemote is the execution of a test application with its data directory and its git remote,
// which the run service pins with before the rest exists.
func newRemote(t *testing.T, options ExecutionOptions) *Execution {
	t.Helper()
	data := t.TempDir()
	remote, err := git.New(&git.Options{
		Runner: process.Exec{}, Program: "git", DataDirectory: data, MaximumPackBytes: MaximumPackBytes, MaximumWorkspaceBytes: MaximumPackBytes,
		MaximumWorkspaceFiles: 10000, MaximumBaseRefs: options.MaximumBaseRefs,
	})
	require.NoError(t, err)
	require.NoError(t, remote.Prepare())
	return &Execution{DataDirectory: data, Remote: remote, Sandboxes: &Sandboxes{}}
}

func newExecution(t *testing.T, application *Application, repositories *Repositories, options ExecutionOptions, execution *Execution) *Execution {
	t.Helper()
	metrics := telemetry.NewRegistry()
	var err error
	execution.Logs, err = runlog.New(&runlog.Options{DataDirectory: execution.DataDirectory, Head: options.LogHead, Tail: options.LogTail})
	require.NoError(t, err)
	execution.Intake, err = service.NewIntakeService(&service.IntakeServiceOptions{
		RunService: application.Runs, ProjectRepository: repositories.Projects, Remote: intakeRemote(options, execution.Remote), Consolidations: repositories.Housekeeping,
		Registerer: metrics, Namespace: server.Namespace, WaitingDeadline: waitingDeadline(options), Now: options.Now, RecoveryTimeout: options.RecoveryTimeout,
	})
	require.NoError(t, err)
	execution.Executions, err = service.NewExecutionService(&service.ExecutionServiceOptions{
		RunService: application.Runs, Remote: execution.Remote, Sandboxes: execution.Sandboxes, Logs: execution.Logs,
		DataDirectory: execution.DataDirectory, Emitter: application.Events, Registerer: metrics, Namespace: server.Namespace,
	})
	require.NoError(t, err)
	execution.LogService, err = service.NewLogService(&service.LogServiceOptions{RunService: application.Runs, Logs: execution.Logs, Registerer: metrics, Namespace: server.Namespace})
	require.NoError(t, err)
	pool := application.Pool
	feed, err := postgresadapter.NewListener(&postgresadapter.ListenerOptions{
		Connect: func(ctx context.Context) (*pgx.Conn, error) {
			return pgx.ConnectConfig(ctx, pool.Config().ConnConfig.Copy())
		},
	})
	require.NoError(t, err)
	deadline, slots := options.WaitingDeadline, options.Slots
	if deadline == 0 {
		deadline = 10 * time.Minute
	}
	if slots == 0 {
		slots = 4
	}
	execution.Dispatcher, err = service.NewDispatcher(&service.DispatcherOptions{
		RunService: application.Runs, IntakeService: execution.Intake, ExecutionService: execution.Executions, Sandboxes: execution.Sandboxes,
		Logs: execution.Logs, ChangeFeed: feed, Emitter: application.Events, Slots: slots, WaitingDeadline: deadline,
		Registerer: metrics, Namespace: server.Namespace, AfterFunc: options.AfterFunc,
	})
	require.NoError(t, err)
	execution.Git, err = controller.NewGitController(&controller.GitControllerOptions{IntakeService: execution.Intake, MaximumPackBytes: MaximumPackBytes})
	require.NoError(t, err)
	execution.LogStream, err = controller.NewLogController(&controller.LogControllerOptions{LogService: execution.LogService, WriteTimeout: options.LogWriteTimeout})
	require.NoError(t, err)
	retention := options.Retention
	if retention == 0 {
		retention = 30 * 24 * time.Hour
	}
	execution.Housekeeping, err = service.NewHousekeepingService(&service.HousekeepingServiceOptions{
		Record: repositories.Housekeeping, Remote: execution.Remote, Sandboxes: execution.Sandboxes, ExecutionService: execution.Executions, Logs: execution.Logs,
		Reconciled: execution.Dispatcher.AwaitReconciled, DataDirectory: execution.DataDirectory, Retention: retention,
		Registerer: metrics, Namespace: server.Namespace, Now: options.HousekeepingNow, BeforeOpen: options.BeforeOpen,
	})
	require.NoError(t, err)
	execution.Metrics, execution.HousekeepingRecords = metrics, repositories.Housekeeping
	return execution
}
