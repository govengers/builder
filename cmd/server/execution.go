package main

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/livewire/postgresadapter"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/govengers/builder/internal/client/docker"
	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/controller"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/process"
	"github.com/govengers/builder/internal/runlog"
	"github.com/govengers/builder/internal/server"
	"github.com/govengers/builder/internal/service"
)

const (
	mebibyte = 1 << 20
	// gitProgram is found on PATH: the server's image carries git (docker/server.Dockerfile).
	gitProgram = "git"
)

// validate refuses values the execution cannot work with, at startup (CFG-003).
func (c executionConfiguration) validate() error {
	if c.executionMode != executionServer && c.executionMode != executionAgent {
		return fmt.Errorf("EXECUTION must be %s or %s", executionServer, executionAgent)
	}
	if !filepath.IsAbs(c.dataDirectory) || c.dockerProgram == "" {
		return errors.New("DATA_DIRECTORY must be an absolute path and DOCKER_BINARY not empty")
	}
	if c.runsAtOnce < 1 || c.sandboxCPUs < 1 || c.sandboxMemoryMebibytes < 1 || c.sandboxProcesses < 1 || c.packMaximumMebibytes < 1 || c.workspaceMaximumMebibytes < 1 || c.workspaceMaximumFiles < 1 || c.waitingDeadlineSeconds < 1 {
		return errors.New("RUNS_AT_ONCE, SANDBOX_CPUS, SANDBOX_MEMORY_MEBIBYTES, SANDBOX_PROCESSES, PACK_MAXIMUM_MEBIBYTES, WORKSPACE_MAXIMUM_MEBIBYTES, WORKSPACE_MAXIMUM_FILES and WAITING_DEADLINE_SECONDS must be at least 1")
	}
	if c.answerMaximumAgeHours < 1 || c.answerMaximumAgeHours > maximumAnswerAgeHours {
		return fmt.Errorf("ANSWER_MAXIMUM_AGE_HOURS must be 1 to %d", maximumAnswerAgeHours)
	}
	return nil
}

// treeBounds are B71's bounds of a workspace, which the run service applies at intake (B92).
func (c executionConfiguration) treeBounds() model.TreeBounds {
	return model.TreeBounds{MaximumFiles: int64(c.workspaceMaximumFiles), MaximumBytes: int64(c.workspaceMaximumMebibytes) * mebibyte}
}

// maximumAnswerAgeHours bounds ANSWER_MAXIMUM_AGE_HOURS: a year.
const maximumAnswerAgeHours = 24 * 366

// newClients builds the git repositories, with their hook directory written before anything
// serves and their holds measured, the container runtime's client and the run logs.
func newClients(values executionConfiguration, installation uuid.UUID, metrics prometheus.Registerer) (*clients, error) {
	var created clients
	holds, err := git.NewHoldMetrics(metrics, server.Namespace)
	if err != nil {
		return nil, err
	}
	executable, err := os.Executable()
	if err != nil {
		return nil, fmt.Errorf("the server's own binary, for limit-exec: %w", err)
	}
	created.remote, err = git.New(&git.Options{
		Runner: process.Exec{}, Program: gitProgram, DataDirectory: values.dataDirectory, MaximumPackBytes: int64(values.packMaximumMebibytes) * mebibyte,
		HoldMetrics: holds, LimitExecutable: executable,
	})
	if err != nil {
		return nil, err
	}
	if err := created.remote.Prepare(); err != nil {
		return nil, err
	}
	created.sandboxes, err = docker.New(&docker.Options{
		Runner: process.Exec{}, Program: values.dockerProgram, Instance: installation.String(), CPUs: values.sandboxCPUs,
		MemoryBytes: int64(values.sandboxMemoryMebibytes) * mebibyte, Processes: values.sandboxProcesses,
	})
	if err != nil {
		return nil, err
	}
	created.room = service.NewRoomLedger(values.dataDirectory)
	created.logs, err = runlog.New(&runlog.Options{DataDirectory: values.dataDirectory})
	return &created, err
}

// engineReadTimeout bounds the start's one read of the engine's version.
const engineReadTimeout = 10 * time.Second

// reportEngine says once, at the start, whether the runtime's engine reports every kill for
// memory (B63, docker.MinimumReliableEngine): in a wide event, degraded when it does not, and in
// the gauge builder_runtime_memory_kills_reported. Readiness does not fail for it: an older engine
// still runs every run, and may report a kill for memory as red with exit 137.
func reportEngine(sandboxes *docker.Sandboxes, emitter wideevent.Emitter, registerer prometheus.Registerer) error {
	ctx, cancel := context.WithTimeout(context.Background(), engineReadTimeout)
	defer cancel()
	version, err := sandboxes.EngineVersion(ctx)
	reported := err == nil && docker.ReportsEveryMemoryKill(version)
	we := wideevent.Begin(emitter, "startup.runtime")
	we.String("engine.version", version).String("engine.minimum_reliable", docker.MinimumReliableEngine).Bool("engine.reports_every_memory_kill", reported)
	if err != nil {
		we.Err("engine.error", err)
	}
	if !reported {
		we.Bool("degraded", true)
	}
	we.Success()
	we.Emit()
	gauge := prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: server.Namespace, Subsystem: "runtime", Name: "memory_kills_reported",
		Help: "1 when the container runtime's engine is one that reports every kill for memory (B63), 0 when it may report one as red with exit 137.",
	})
	if reported {
		gauge.Set(1)
	}
	if err := registerer.Register(gauge); err != nil {
		return fmt.Errorf("register the runtime's gauge: %w", err)
	}
	return nil
}

// reportMirror checks once, at the start, whether the server's git can mirror an origin (B111)
// and says so in a wide event, degraded when it cannot. Readiness does not fail for it: a server
// that cannot mirror still serves every pushed run; it mirrors nothing and gives no trust.
func reportMirror(remote *git.Repositories, emitter wideevent.Emitter) error {
	ctx, cancel := context.WithTimeout(context.Background(), engineReadTimeout)
	defer cancel()
	err := remote.CheckMirrorPrerequisite(ctx)
	we := wideevent.Begin(emitter, "startup.mirror")
	we.Bool("mirror.available", err == nil)
	if err != nil {
		we.Err("mirror.error", err).Bool("degraded", true)
	}
	we.Success()
	we.Emit()
	return err
}

// installationFile holds the installation's id in the data directory.
const installationFile = "installation-id"

// installationOf names this installation among the runtime's users (docker.InstanceLabel) and in
// the database (B81: the leadership row, every session's application_name): a UUID
// kept in the data directory, published once, at the first start, so every spelling of the
// directory's path and every later start name the same installation. It is written to a
// temporary file, synced, and linked into place, which never replaces an id already there; a
// crash leaves either no id or a whole one. An empty or broken id file (from a copy, a hand edit)
// is replaced with a new id and a loud event: no container can carry an id that never was. The
// caller holds the data directory's lock (lockDataDirectory), so no other server reads it meanwhile.
func installationOf(dataDirectory string, emitter wideevent.Emitter) (uuid.UUID, error) {
	path := filepath.Join(dataDirectory, installationFile)
	content, err := os.ReadFile(path) //nolint:gosec // G304: the server's own data directory
	if err == nil {
		if id, parseError := uuid.Parse(strings.TrimSpace(string(content))); parseError == nil {
			return id, nil
		}
		we := wideevent.Begin(emitter, "startup.installation")
		we.String("installation.file", path).Bool("degraded", true).Failure(errors.New("the installation id file holds no id; a new one replaces it"))
		we.Emit()
		if err := os.Remove(path); err != nil {
			return uuid.Nil, fmt.Errorf("replace %s: %w", path, err)
		}
	} else if !errors.Is(err, fs.ErrNotExist) {
		return uuid.Nil, fmt.Errorf("read %s: %w", path, err)
	}
	id := uuid.New()
	staged := path + ".new"
	if err := writeSynced(staged, []byte(id.String()+"\n")); err != nil {
		return uuid.Nil, fmt.Errorf("write %s: %w", staged, err)
	}
	defer func() { _ = os.Remove(staged) }() // the link holds the id now, or the start fails
	if err := os.Link(staged, path); err != nil {
		return uuid.Nil, fmt.Errorf("publish %s: %w", path, err)
	}
	if err := syncDirectory(dataDirectory); err != nil {
		return uuid.Nil, fmt.Errorf("sync %s: %w", dataDirectory, err)
	}
	return id, nil
}

func writeSynced(path string, content []byte) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o640) //nolint:gosec // G304: the server's own data directory
	if err != nil {
		return err
	}
	_, err = file.Write(content)
	return errors.Join(err, file.Sync(), file.Close())
}

// lockFile is the data directory's lock, held by the one server that uses it.
const lockFile = "lock"

// lockDataDirectory takes an exclusive lock on the data directory, held until the returned file
// is closed or the process ends: two servers on one directory would remove each other's sandboxes
// and write the same repositories (B81 (1)). A second server waits for the lock, a standby, and
// says so on a wide event: the first one's end, not a timer, lets it go on (B1). The wait ends
// when ctx ends; its flock then stays blocked on the open file until the lock is free or the
// process exits, which follows.
func lockDataDirectory(ctx context.Context, dataDirectory string, emitter wideevent.Emitter) (*os.File, error) {
	if err := os.MkdirAll(dataDirectory, 0o750); err != nil {
		return nil, fmt.Errorf("create %s: %w", dataDirectory, err)
	}
	path := filepath.Join(dataDirectory, lockFile)
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o640) //nolint:gosec // G304: the server's own data directory
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", path, err)
	}
	err = syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	if errors.Is(err, syscall.EWOULDBLOCK) {
		err = waitForLock(ctx, file, emitter)
		if ctx.Err() != nil {
			// the wait's flock may still use the file: it stays open until the process ends
			return nil, fmt.Errorf("lock %s: %w", path, ctx.Err())
		}
	}
	if err != nil {
		_ = file.Close() // the lock is the error to report
		return nil, fmt.Errorf("lock %s: %w", path, err)
	}
	return file, nil
}

// waitForLock waits for the lock another server holds. That it waits is a wide event of its own,
// emitted before the wait: an operator, and the tests, see a standby at once.
func waitForLock(ctx context.Context, file *os.File, emitter wideevent.Emitter) error {
	we := wideevent.Begin(emitter, "startup.data_lock")
	we.String("data_lock.file", file.Name()).String("data_lock.state", "another builder server uses the data directory; waiting for it to end").Success()
	we.Emit()
	locked := make(chan error, 1)
	descriptor := int(file.Fd())
	go func() {
		locked <- recovering(func() error { return syscall.Flock(descriptor, syscall.LOCK_EX) })()
	}()
	select {
	case err := <-locked:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func syncDirectory(path string) error {
	directory, err := os.Open(path) //nolint:gosec // G304: the server's own data directory
	if err != nil {
		return err
	}
	return errors.Join(directory.Sync(), directory.Close())
}

// clients are what the execution reaches outside the process: git, the container runtime and
// the files of the run logs.
type clients struct {
	remote    *git.Repositories
	sandboxes *docker.Sandboxes
	logs      *runlog.Logs
	// mirror is nil when the server's git can mirror an origin, model.ErrMirrorUnavailable with
	// the reason otherwise (B111).
	mirror error
	// room is the data volume's one ledger: the collection's windows and, from W5b, the origin's
	// fetches reserve in it (B112, B117).
	room *service.RoomLedger
}

// execution is the git remote, the executor, the log stream and housekeeping, wired.
type execution struct {
	git          *controller.GitController
	logs         *controller.LogController
	dispatcher   *service.Dispatcher
	housekeeping *service.HousekeepingService
}

// The executions of EXECUTION (B80): M1's executor in the server's process until W8g, or the
// agents.
const (
	executionServer = "server"
	executionAgent  = "agent"
)

// dispatching are the services the dispatcher dispatches through.
type dispatching struct {
	intake     *service.IntakeService
	executions *service.ExecutionService
	answers    *service.AnswerService
	reached    *clients
}

// newDispatcher wires the dispatcher on a LISTEN connection of its own (livewire's engine owns
// the other, design B1; its failures are recorded and counted with the engine's, LOG-002) and the
// Agents of EXECUTION.
func newDispatcher(options *applicationOptions, businessServices *services, with *dispatching, feedErrors func(err error)) (*service.Dispatcher, error) {
	values := options.Execution
	feed, err := postgresadapter.NewListener(&postgresadapter.ListenerOptions{
		Connect: func(ctx context.Context) (*pgx.Conn, error) {
			return pgx.ConnectConfig(ctx, options.Pool.Config().ConnConfig.Copy())
		},
		OnError: feedErrors,
	})
	if err != nil {
		return nil, err
	}
	onAgents, err := agentsOf(options, businessServices)
	if err != nil {
		return nil, err
	}
	return service.NewDispatcher(&service.DispatcherOptions{
		RunService: businessServices.runs, IntakeService: with.intake, ExecutionService: with.executions, AnswerService: with.answers,
		Sandboxes: with.reached.sandboxes, Logs: with.reached.logs, ChangeFeed: options.Leader.Feed(feed), Leadership: options.Leader, Emitter: options.Emitter,
		Slots: values.runsAtOnce, WaitingDeadline: time.Duration(values.waitingDeadlineSeconds) * time.Second,
		Registerer: options.Metrics, Namespace: server.Namespace, Agents: onAgents,
		Observers: []service.RunObserver{businessServices.figures, businessServices.facts}, SlotsChanged: businessServices.figures.SlotsChanged,
	})
}

// agentsOf are the dispatcher's Agents of EXECUTION=agent, nil for M1's executor (B80).
func agentsOf(options *applicationOptions, businessServices *services) (service.Agents, error) {
	if options.Execution.executionMode != executionAgent {
		return nil, nil //nolint:nilnil // nil Agents: M1's executor
	}
	return service.NewAgentDispatch(&service.AgentDispatchOptions{
		AgentHub: businessServices.agents, RunService: businessServices.runs, Emitter: options.Emitter,
	})
}

// newExecutors wires the services that execute a run and that answer one from the record, both
// under one execution policy (B74).
func newExecutors(options *applicationOptions, businessServices *services, reached *clients) (*service.ExecutionService, *service.AnswerService, error) {
	values := options.Execution
	head, tail := reached.logs.Bounds()
	policy := model.ExecutionPolicy{
		Sandbox: reached.sandboxes.Policy(), LogHead: head, LogTail: tail, Caches: model.SandboxCaches,
		WorkspaceBytes: values.treeBounds().MaximumBytes, WorkspaceFiles: values.treeBounds().MaximumFiles,
	}.Fingerprint()
	executions, err := service.NewExecutionService(&service.ExecutionServiceOptions{
		RunService: businessServices.runs, Remote: reached.remote, Sandboxes: reached.sandboxes, Logs: reached.logs,
		DataDirectory: values.dataDirectory, ExecutionPolicy: policy, Leadership: options.Leader, Emitter: options.Emitter, Registerer: options.Metrics, Namespace: server.Namespace,
	})
	if err != nil {
		return nil, nil, err
	}
	answers, err := service.NewAnswerService(&service.AnswerServiceOptions{
		RunService: businessServices.runs, RunRepository: businessServices.runRecords, Remote: reached.remote, Images: reached.sandboxes,
		Logs: reached.logs, ExecutionPolicy: policy, Emitter: options.Emitter, MaximumAge: time.Duration(values.answerMaximumAgeHours) * time.Hour,
		Disabled: values.executionMode == executionAgent, Registerer: options.Metrics, Namespace: server.Namespace,
	})
	return executions, answers, err
}

// newExecution wires, on the clients, the services that take a push, execute a run and dispatch
// runs, and their controllers, in this order (LAY-002).
func newExecution(options *applicationOptions, businessServices *services, reached *clients, feedErrors func(err error)) (*execution, error) {
	values := options.Execution
	if err := reportEngine(reached.sandboxes, options.Emitter, options.Metrics); err != nil {
		return nil, err
	}
	reached.mirror = reportMirror(reached.remote, options.Emitter)
	remote, sandboxes, logs := reached.remote, reached.sandboxes, reached.logs
	executions, answers, err := newExecutors(options, businessServices, reached)
	if err != nil {
		return nil, err
	}
	intake, err := service.NewIntakeService(&service.IntakeServiceOptions{
		RunService: businessServices.runs, Failures: executions, ProjectRepository: businessServices.projectRecords,
		Consolidations: businessServices.housekeepingRecords, Remote: remote, Registerer: options.Metrics, Namespace: server.Namespace,
		WaitingDeadline: time.Duration(values.waitingDeadlineSeconds) * time.Second, Leadership: options.Leader,
	})
	if err != nil {
		return nil, err
	}
	logService, err := service.NewLogService(&service.LogServiceOptions{
		RunService: businessServices.runs, Logs: logs, Leadership: options.Leader, Registerer: options.Metrics, Namespace: server.Namespace,
	})
	if err != nil {
		return nil, err
	}
	dispatcher, err := newDispatcher(options, businessServices, &dispatching{intake: intake, executions: executions, answers: answers, reached: reached}, feedErrors)
	if err != nil {
		return nil, err
	}
	businessServices.slots.dispatcher = dispatcher
	gitController, err := controller.NewGitController(&controller.GitControllerOptions{IntakeService: intake, MaximumPackBytes: int64(values.packMaximumMebibytes) * mebibyte})
	if err != nil {
		return nil, err
	}
	logController, err := controller.NewLogController(&controller.LogControllerOptions{LogService: logService, AllowedOrigins: options.AllowedOrigins})
	if err != nil {
		return nil, err
	}
	housekeeping, err := service.NewHousekeepingService(&service.HousekeepingServiceOptions{
		Record: businessServices.housekeepingRecords, Remote: remote, Sandboxes: sandboxes, ExecutionService: executions, Logs: logs, Reconciled: dispatcher.AwaitReconciled,
		DataDirectory: values.dataDirectory, Retention: options.Housekeeping.retention(), Room: reached.room,
		Registerer: options.Metrics, Namespace: server.Namespace,
	})
	if err != nil {
		return nil, err
	}
	return &execution{git: gitController, logs: logController, dispatcher: dispatcher, housekeeping: housekeeping}, nil
}
