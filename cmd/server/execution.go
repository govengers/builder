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
// serves, the container runtime's client and the run logs.
func newClients(values executionConfiguration, emitter wideevent.Emitter) (*clients, error) {
	var created clients
	var err error
	created.remote, err = git.New(&git.Options{
		Runner: process.Exec{}, Program: gitProgram, DataDirectory: values.dataDirectory, MaximumPackBytes: int64(values.packMaximumMebibytes) * mebibyte,
	})
	if err != nil {
		return nil, err
	}
	if err := created.remote.Prepare(); err != nil {
		return nil, err
	}
	installation, err := installationOf(values.dataDirectory, emitter)
	if err != nil {
		return nil, err
	}
	created.sandboxes, err = docker.New(&docker.Options{
		Runner: process.Exec{}, Program: values.dockerProgram, Instance: installation, CPUs: values.sandboxCPUs,
		MemoryBytes: int64(values.sandboxMemoryMebibytes) * mebibyte, Processes: values.sandboxProcesses,
	})
	if err != nil {
		return nil, err
	}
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

// installationFile holds the installation's id in the data directory.
const installationFile = "installation-id"

// installationOf names this installation among the runtime's users (docker.InstanceLabel): a UUID
// kept in the data directory, published once, at the first start, so every spelling of the
// directory's path and every later start name the same installation. It is written to a
// temporary file, synced, and linked into place, which never replaces an id already there; a
// crash leaves either no id or a whole one. An empty or broken id file (from a copy, a hand edit)
// is replaced with a new id and a loud event: no container can carry an id that never was. The
// caller holds the data directory's lock (lockDataDirectory), so no other server reads it meanwhile.
func installationOf(dataDirectory string, emitter wideevent.Emitter) (string, error) {
	path := filepath.Join(dataDirectory, installationFile)
	content, err := os.ReadFile(path) //nolint:gosec // G304: the server's own data directory
	if err == nil {
		if id, parseError := uuid.Parse(strings.TrimSpace(string(content))); parseError == nil {
			return id.String(), nil
		}
		we := wideevent.Begin(emitter, "startup.installation")
		we.String("installation.file", path).Bool("degraded", true).Failure(errors.New("the installation id file holds no id; a new one replaces it"))
		we.Emit()
		if err := os.Remove(path); err != nil {
			return "", fmt.Errorf("replace %s: %w", path, err)
		}
	} else if !errors.Is(err, fs.ErrNotExist) {
		return "", fmt.Errorf("read %s: %w", path, err)
	}
	id := uuid.NewString()
	staged := path + ".new"
	if err := writeSynced(staged, []byte(id+"\n")); err != nil {
		return "", fmt.Errorf("write %s: %w", staged, err)
	}
	defer func() { _ = os.Remove(staged) }() // the link holds the id now, or the start fails
	if err := os.Link(staged, path); err != nil {
		return "", fmt.Errorf("publish %s: %w", path, err)
	}
	if err := syncDirectory(dataDirectory); err != nil {
		return "", fmt.Errorf("sync %s: %w", dataDirectory, err)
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
// and write the same repositories. A second server fails its start with a clear message.
func lockDataDirectory(dataDirectory string) (*os.File, error) {
	if err := os.MkdirAll(dataDirectory, 0o750); err != nil {
		return nil, fmt.Errorf("create %s: %w", dataDirectory, err)
	}
	path := filepath.Join(dataDirectory, lockFile)
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o640) //nolint:gosec // G304: the server's own data directory
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", path, err)
	}
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = file.Close() // the lock is the error to report
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, fmt.Errorf("another builder server uses the data directory %s (it holds %s)", dataDirectory, path)
		}
		return nil, fmt.Errorf("lock %s: %w", path, err)
	}
	return file, nil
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
}

// execution is the git remote, the executor, the log stream and housekeeping, wired.
type execution struct {
	git          *controller.GitController
	logs         *controller.LogController
	dispatcher   *service.Dispatcher
	housekeeping *service.HousekeepingService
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
		DataDirectory: values.dataDirectory, ExecutionPolicy: policy, Emitter: options.Emitter, Registerer: options.Metrics, Namespace: server.Namespace,
	})
	if err != nil {
		return nil, nil, err
	}
	answers, err := service.NewAnswerService(&service.AnswerServiceOptions{
		RunService: businessServices.runs, RunRepository: businessServices.runRecords, Remote: reached.remote, Images: reached.sandboxes,
		Logs: reached.logs, ExecutionPolicy: policy, Emitter: options.Emitter, MaximumAge: time.Duration(values.answerMaximumAgeHours) * time.Hour,
		Registerer: options.Metrics, Namespace: server.Namespace,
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
	remote, sandboxes, logs := reached.remote, reached.sandboxes, reached.logs
	executions, answers, err := newExecutors(options, businessServices, reached)
	if err != nil {
		return nil, err
	}
	intake, err := service.NewIntakeService(&service.IntakeServiceOptions{
		RunService: businessServices.runs, Failures: executions, ProjectRepository: businessServices.projectRecords,
		Consolidations: businessServices.housekeepingRecords, Remote: remote, Registerer: options.Metrics, Namespace: server.Namespace,
		WaitingDeadline: time.Duration(values.waitingDeadlineSeconds) * time.Second,
	})
	if err != nil {
		return nil, err
	}
	logService, err := service.NewLogService(&service.LogServiceOptions{RunService: businessServices.runs, Logs: logs, Registerer: options.Metrics, Namespace: server.Namespace})
	if err != nil {
		return nil, err
	}
	// The dispatcher's own LISTEN connection: livewire's engine owns the other (design B1). Its
	// failures are recorded and counted with the engine's (LOG-002).
	feed, err := postgresadapter.NewListener(&postgresadapter.ListenerOptions{
		Connect: func(ctx context.Context) (*pgx.Conn, error) {
			return pgx.ConnectConfig(ctx, options.Pool.Config().ConnConfig.Copy())
		},
		OnError: feedErrors,
	})
	if err != nil {
		return nil, err
	}
	dispatcher, err := service.NewDispatcher(&service.DispatcherOptions{
		RunService: businessServices.runs, IntakeService: intake, ExecutionService: executions, AnswerService: answers, Sandboxes: sandboxes,
		Logs: logs, ChangeFeed: feed, Emitter: options.Emitter, Slots: values.runsAtOnce, WaitingDeadline: time.Duration(values.waitingDeadlineSeconds) * time.Second,
		Registerer: options.Metrics, Namespace: server.Namespace,
		Observers: []service.RunObserver{businessServices.figures, businessServices.facts}, SlotsChanged: businessServices.figures.SlotsChanged,
	})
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
		DataDirectory: values.dataDirectory, Retention: options.Housekeeping.retention(),
		Registerer: options.Metrics, Namespace: server.Namespace,
	})
	if err != nil {
		return nil, err
	}
	return &execution{git: gitController, logs: logController, dispatcher: dispatcher, housekeeping: housekeeping}, nil
}
