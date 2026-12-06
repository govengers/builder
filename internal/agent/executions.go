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
	"github.com/govengers/builder/internal/agent/hostshare"
	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/agent/runs"
	"github.com/govengers/builder/internal/model"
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

// ExecutionsOf adapts W8f's executor to Executions: each assignment's objects are fetched into the
// agent's store first (stage `fetch`, B80, B92, B99), pinned by the run's id until the execution
// ended; then it runs in a sandbox of its own id (never reused, B90) under the agent's limits, with
// the job's environment of B87. The workspace's checkout reads the store itself: the execution,
// and with it the checkout, starts only once the run's fetch succeeded. The start check of B88
// probes the runtime's cgroups with probeImage, the agent's own image, by the id the runtime
// answers for it (B74).
func ExecutionsOf(executor *execute.Executor, runtime execute.Runtime, objects hostshare.Objects, limits protocol.Limits, probeImage string) Executions {
	return &executions{
		executor:   executor,
		runtime:    runtime,
		objects:    objects,
		limits:     execute.Limits{CPUs: limits.CPUs, Memory: limits.Memory, Processes: int64(limits.Processes)},
		probeImage: probeImage,
	}
}

type executions struct {
	executor   *execute.Executor
	runtime    execute.Runtime
	objects    hostshare.Objects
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

// The fetch's retries of a commit the server's repository lacks for now (B117: a collection's
// window), bounded as a whole.
const (
	fetchBackoffFirst = 500 * time.Millisecond
	fetchBackoffCap   = 10 * time.Second
	fetchBound        = 2 * time.Minute
)

// fetchFailed is the summary prefix of a run whose objects could not be fetched.
const fetchFailed = "the run's objects could not be fetched: "

func (e *executions) Execute(ctx context.Context, assign protocol.Assign, started func(at time.Time)) runs.Execution {
	pin := assign.Run.String()
	defer func() { // the checkout unpins once it prepared; a run that ended before leaves no pin either
		unpinning, cancel := context.WithTimeout(context.WithoutCancel(ctx), fetchBound)
		defer cancel()
		_ = e.objects.Unpin(unpinning, assign.Project, pin) // a pin left is pruned with W9b's unpinned objects
	}()
	began := time.Now()
	err := e.fetch(ctx, assign.Project, pin, assign.Commit)
	fetched := time.Since(began)
	if err != nil {
		return runs.Execution{
			Outcome: protocol.Outcome{Verdict: string(model.VerdictErrored), Summary: model.SummaryLine(fetchFailed + err.Error())},
			Stages:  execute.Stages{Fetch: &fetched}.JSON(),
		}
	}
	sandbox := uuid.New()
	result := e.executor.Execute(ctx, execute.Assignment{
		Run: assign.Run, Fence: assign.Fence, Project: assign.Project, Sandbox: sandbox, Commit: assign.Commit, Tree: assign.Tree,
		Image: assign.Image, Command: assign.Command, Timeout: time.Duration(assign.Timeout) * time.Second,
		Environment: []string{"BUILDER_RUN_ID=" + assign.Run.String()}, Limits: e.limits, Started: started,
	})
	result.Stages.Fetch = &fetched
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

// fetch copies the commit's objects into the store under pin, again with backoff while the
// server's repository lacks it, within fetchBound; any other failure ends it.
func (e *executions) fetch(ctx context.Context, project uuid.UUID, pin, commit string) error {
	bounded, cancel := context.WithTimeout(ctx, fetchBound)
	defer cancel()
	wait := fetchBackoffFirst
	for {
		_, err := e.objects.Fetch(bounded, project, pin, commit)
		if !errors.Is(err, hostshare.ErrCommitMissing) {
			return err
		}
		timer := time.NewTimer(wait)
		select {
		case <-timer.C:
		case <-bounded.Done():
			timer.Stop()
			return err
		}
		wait = min(2*wait, fetchBackoffCap)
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
