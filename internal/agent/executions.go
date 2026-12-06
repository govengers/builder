package agent

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/agent/runs"
)

// Executions executes the agent's assignments on its runtime (W8f): the state machine's
// Executor, the log it has of each executing run (B86's hello), the removal of what an earlier
// process left (B86), and the runtime's events of its containers (B88).
type Executions interface {
	runs.Executor
	LogBytes(pair runs.Pair) int64
	RemoveLeftovers(ctx context.Context) error
	RemoveOrphanLogs(held func(run uuid.UUID) bool) error
	ProveCgroups(ctx context.Context) error
	ContainerDied(containerID string)
	ContainerOOM(containerID string)
	Resync(ctx context.Context)
}

// ExecutionsOf adapts W8f's executor to Executions: each assignment runs in a sandbox of its own
// id (never reused, B90) under the agent's limits, with the job's environment of B87. The start
// check of B88 probes the runtime's cgroups with probeImage, the agent's own image, by the id the
// runtime answers for it (B74).
func ExecutionsOf(executor *execute.Executor, runtime execute.Runtime, limits protocol.Limits, probeImage string) Executions {
	return &executions{
		executor:   executor,
		runtime:    runtime,
		limits:     execute.Limits{CPUs: limits.CPUs, Memory: limits.Memory, Processes: int64(limits.Processes)},
		probeImage: probeImage,
	}
}

type executions struct {
	executor   *execute.Executor
	runtime    execute.Runtime
	limits     execute.Limits
	probeImage string
}

func (e *executions) ProveCgroups(ctx context.Context) error {
	id, err := e.runtime.Digest(ctx, e.probeImage)
	if err != nil {
		return fmt.Errorf("look the agent's image %s up: %w", e.probeImage, err)
	}
	return e.executor.ProveCgroups(ctx, id)
}

func (e *executions) Execute(ctx context.Context, assign protocol.Assign, started func(at time.Time)) runs.Execution {
	sandbox := uuid.New()
	result := e.executor.Execute(ctx, execute.Assignment{
		Run: assign.Run, Fence: assign.Fence, Project: assign.Project, Sandbox: sandbox, Commit: assign.Commit, Tree: assign.Tree,
		Image: assign.Image, Command: assign.Command, Timeout: time.Duration(assign.Timeout) * time.Second,
		Environment: []string{"BUILDER_RUN_ID=" + assign.Run.String()}, Limits: e.limits, Started: started,
	})
	return runs.Execution{
		Outcome: protocol.Outcome{Verdict: string(result.Outcome.Verdict), ExitCode: result.Outcome.ExitCode, Summary: result.Outcome.Summary},
		Digest:  result.Digest, LogBytes: result.LogBytes, Stages: result.Stages.JSON(),
		Release: func(ctx context.Context) (runs.Release, error) {
			if err := result.Release(ctx); err != nil {
				return runs.Release{}, err
			}
			return runs.Release{Sandbox: sandbox.String()}, nil
		},
	}
}

func (e *executions) LogBytes(pair runs.Pair) int64 { return e.executor.LogBytes(pair.Run) }

func (e *executions) RemoveOrphanLogs(held func(run uuid.UUID) bool) error {
	return e.executor.RemoveOrphanLogs(held)
}

func (e *executions) RemoveLeftovers(ctx context.Context) error {
	return e.executor.RemoveLeftovers(ctx)
}

func (e *executions) ContainerDied(containerID string) { e.executor.ContainerDied(containerID) }

func (e *executions) ContainerOOM(containerID string) { e.executor.ContainerOOM(containerID) }

func (e *executions) Resync(ctx context.Context) { e.executor.Resync(ctx) }

// InstallRunner copies the agent's own binary to `<agent directory>/bin/builder-<version>`, the
// runner every sandbox mounts read-only (B87), and answers its path. The copy is written beside
// it, synced and renamed into place: a sandbox that still mounts an older copy keeps it.
func InstallRunner(agentDirectory, version string) (string, error) {
	executable, err := os.Executable()
	if err != nil {
		return "", fmt.Errorf("the agent's own binary: %w", err)
	}
	directory := filepath.Join(agentDirectory, "bin")
	if err := os.MkdirAll(directory, 0o750); err != nil {
		return "", fmt.Errorf("create the runner's directory: %w", err)
	}
	target := filepath.Join(directory, "builder-"+version)
	staged, err := os.CreateTemp(directory, ".builder-")
	if err != nil {
		return "", fmt.Errorf("stage the runner: %w", err)
	}
	defer func() { _ = os.Remove(staged.Name()) }() // renamed away on success
	source, err := os.Open(executable)              //nolint:gosec // G304: the agent's own binary
	if err != nil {
		_ = staged.Close()
		return "", fmt.Errorf("open the agent's own binary: %w", err)
	}
	_, copyErr := io.Copy(staged, source)
	err = errors.Join(copyErr, source.Close(), staged.Chmod(0o555), staged.Sync(), staged.Close())
	if err != nil {
		return "", fmt.Errorf("copy the runner: %w", err)
	}
	if err := os.Rename(staged.Name(), target); err != nil {
		return "", fmt.Errorf("install the runner: %w", err)
	}
	return target, nil
}
