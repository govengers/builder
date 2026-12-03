package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"path/filepath"
	"time"

	"github.com/govengers/livewire/postgresadapter"
	"github.com/jackc/pgx/v5"

	"github.com/govengers/builder/internal/client/docker"
	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/controller"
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
	return nil
}

// newClients builds the git repositories, with their hook directory written before anything
// serves, the container runtime's client and the run logs.
func newClients(values executionConfiguration) (*clients, error) {
	var created clients
	var err error
	created.remote, err = git.New(&git.Options{
		Runner: process.Exec{}, Program: gitProgram, DataDirectory: values.dataDirectory, MaximumPackBytes: int64(values.packMaximumMebibytes) * mebibyte,
		MaximumWorkspaceBytes: int64(values.workspaceMaximumMebibytes) * mebibyte, MaximumWorkspaceFiles: int64(values.workspaceMaximumFiles),
	})
	if err != nil {
		return nil, err
	}
	if err := created.remote.Prepare(); err != nil {
		return nil, err
	}
	created.sandboxes, err = docker.New(&docker.Options{
		Runner: process.Exec{}, Program: values.dockerProgram, Instance: instanceOf(values.dataDirectory), CPUs: values.sandboxCPUs,
		MemoryBytes: int64(values.sandboxMemoryMebibytes) * mebibyte, Processes: values.sandboxProcesses,
	})
	if err != nil {
		return nil, err
	}
	created.logs, err = runlog.New(&runlog.Options{DataDirectory: values.dataDirectory})
	return &created, err
}

// instanceOf names this server among the runtime's users by its data directory: a server owns the
// sandboxes it labelled, and two servers never share a data directory.
func instanceOf(dataDirectory string) string {
	sum := sha256.Sum256([]byte(dataDirectory))
	return hex.EncodeToString(sum[:8])
}

// clients are what the execution reaches outside the process: git, the container runtime and
// the files of the run logs.
type clients struct {
	remote    *git.Repositories
	sandboxes *docker.Sandboxes
	logs      *runlog.Logs
}

// execution is the git remote, the executor and the log stream, wired.
type execution struct {
	git        *controller.GitController
	logs       *controller.LogController
	dispatcher *service.Dispatcher
}

// newExecution wires the clients, the services that take a push, execute a run and dispatch
// runs, and their controllers, in this order (LAY-002).
func newExecution(options *applicationOptions, businessServices *services, feedErrors func(err error)) (*execution, error) {
	values := options.Execution
	reached, err := newClients(values)
	if err != nil {
		return nil, err
	}
	remote, sandboxes, logs := reached.remote, reached.sandboxes, reached.logs
	intake, err := service.NewIntakeService(&service.IntakeServiceOptions{
		RunService: businessServices.runs, ProjectRepository: businessServices.projectRecords,
		Remote: remote, Registerer: options.Metrics, Namespace: server.Namespace,
		WaitingDeadline: time.Duration(values.waitingDeadlineSeconds) * time.Second,
	})
	if err != nil {
		return nil, err
	}
	executions, err := service.NewExecutionService(&service.ExecutionServiceOptions{
		RunService: businessServices.runs, Remote: remote, Sandboxes: sandboxes, Logs: logs, DataDirectory: values.dataDirectory,
		Emitter: options.Emitter, Registerer: options.Metrics, Namespace: server.Namespace,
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
		RunService: businessServices.runs, IntakeService: intake, ExecutionService: executions, Sandboxes: sandboxes, Logs: logs,
		ChangeFeed: feed, Emitter: options.Emitter, Slots: values.runsAtOnce, WaitingDeadline: time.Duration(values.waitingDeadlineSeconds) * time.Second,
		Registerer: options.Metrics, Namespace: server.Namespace,
	})
	if err != nil {
		return nil, err
	}
	gitController, err := controller.NewGitController(&controller.GitControllerOptions{IntakeService: intake, MaximumPackBytes: int64(values.packMaximumMebibytes) * mebibyte})
	if err != nil {
		return nil, err
	}
	logController, err := controller.NewLogController(&controller.LogControllerOptions{LogService: logService, AllowedOrigins: options.AllowedOrigins})
	if err != nil {
		return nil, err
	}
	return &execution{git: gitController, logs: logController, dispatcher: dispatcher}, nil
}
