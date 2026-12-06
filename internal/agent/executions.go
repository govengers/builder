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
	UnpinStale(ctx context.Context, held func(run uuid.UUID) bool) error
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

// The fetch's bound and its retries (B117 (6)): an agent's fetch waits for the server's hold and
// runs at most fetchBound as a whole, its attempts again with backoff while the server's
// repository lacks the commit or an attempt ran into its own timeout. It fits B85's backstop with
// a cold preparation: started plus 15 minutes, 5 more beyond the command.
const (
	fetchBackoffFirst = 500 * time.Millisecond
	fetchBackoffCap   = 10 * time.Second
	fetchBound        = 10 * time.Minute
)

func (e *executions) Execute(ctx context.Context, assign protocol.Assign, started func(at time.Time)) runs.Execution {
	pin := assign.Run.String()
	unpin := func(ctx context.Context) error { return e.objects.Unpin(ctx, assign.Project, pin) }
	began := time.Now()
	err := e.fetch(ctx, assign.Project, pin, assign.Commit)
	fetched := time.Since(began)
	if err != nil {
		return runs.Execution{
			Outcome: protocol.Outcome{Verdict: string(model.VerdictErrored), Summary: fetchSummary(err)},
			Stages:  execute.Stages{Fetch: &fetched}.JSON(),
			Release: func(ctx context.Context) (runs.Release, error) { return runs.Release{}, unpin(ctx) }, // a partial fetch's pin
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
			// the pin of a run that ended before its checkout unpinned it; on the release's
			// context, never on the verdict's path, its slot held meanwhile
			if err := errors.Join(unpin(ctx), result.Release(ctx)); err != nil {
				return runs.Release{}, err
			}
			return runs.Release{Sandbox: sandbox.String()}, nil
		},
	}
}

// fetch copies the commit's objects into the store under pin within fetchBound, again with backoff
// while the server's repository lacks the commit or an attempt ran into its timeout; any other
// failure ends it.
func (e *executions) fetch(ctx context.Context, project uuid.UUID, pin, commit string) error {
	bounded, cancel := context.WithTimeout(ctx, fetchBound)
	defer cancel()
	wait := fetchBackoffFirst
	for {
		_, err := e.objects.Fetch(bounded, project, pin, commit)
		if !errors.Is(err, hostshare.ErrCommitMissing) && !errors.Is(err, hostshare.ErrTimedOut) {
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

// fetchSummary is the verdict of a run whose objects could not be fetched: its cause named, never a
// path of the agent's host.
func fetchSummary(err error) string {
	switch {
	case errors.Is(err, hostshare.ErrHeld):
		return "the run's objects could not be fetched: the project's repository was under maintenance"
	case errors.Is(err, hostshare.ErrCommitMissing):
		return "the run's objects could not be fetched: the project's repository lacks the commit"
	case errors.Is(err, hostshare.ErrNoRepository):
		return "the run's objects could not be fetched: the server has no repository of the project"
	case errors.Is(err, hostshare.ErrTimedOut):
		return "the run's objects could not be fetched: the fetch ran into its timeout"
	case errors.Is(err, context.Canceled):
		return "the run's objects could not be fetched: the run was stopped"
	default:
		return "the run's objects could not be fetched"
	}
}

// UnpinningCheckout is checkout followed, once it succeeded, by the unpin of the run's objects:
// the workspace holds the tree then (B92). A failed unpin is left to the release.
func UnpinningCheckout(objects hostshare.Objects, checkout execute.Checkout) execute.Checkout {
	return func(ctx context.Context, assignment execute.Assignment, workspace string) error {
		if err := checkout(ctx, assignment, workspace); err != nil {
			return err
		}
		_ = objects.Unpin(ctx, assignment.Project, assignment.Run.String()) // the release unpins what is left
		return nil
	}
}

func (e *executions) LogBytes(pair runs.Pair) int64 { return e.executor.LogBytes(pair.Run) }

func (e *executions) UnpinStale(ctx context.Context, held func(run uuid.UUID) bool) error {
	return e.objects.UnpinAllBut(ctx, func(pin string) bool {
		run, err := uuid.Parse(pin)
		return err != nil || held(run) // a pin that names no run is none of the runs path's
	})
}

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
