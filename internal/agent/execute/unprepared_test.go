package execute_test

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/containers"
	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/datadir"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/workspace"
)

// A preparation that fails names its step, so the leader knows that no command ran; a command that
// ran, and a failure every host would have alike, name none.
func TestAFailedPreparationNamesItsStep(t *testing.T) {
	t.Parallel()
	for name, test := range map[string]struct {
		shape func(*fakeRuntime)
		want  *model.Unprepared
	}{
		"a command that ran": {shape: func(*fakeRuntime) {}},
		"a missing image":    {shape: func(runtime *fakeRuntime) { runtime.image = missingImage }},
		"a checkout": {
			shape: func(runtime *fakeRuntime) { runtime.checkErr = errors.New("the disk does not answer") },
			want:  &model.Unprepared{Stage: model.PreparationCheckout},
		},
		"a checkout refused before it read an object": {shape: func(runtime *fakeRuntime) {
			runtime.checkErr = &execute.SummaryError{Summary: "the leader named no bounds", Err: errors.New("x"), Unread: true}
		}},
		"a workspace that is not its tree": {
			shape: func(runtime *fakeRuntime) { runtime.checkErr = workspace.ErrMismatch },
			want:  &model.Unprepared{Stage: model.PreparationMismatch},
		},
		"a tree that cannot be written": {shape: func(runtime *fakeRuntime) { runtime.checkErr = workspace.ErrTree }},
		"a checkout whose network storage runs out of time": {
			shape: func(runtime *fakeRuntime) {
				runtime.checkErr = &net.OpError{Op: "read", Err: os.ErrDeadlineExceeded}
			},
			want: &model.Unprepared{Stage: model.PreparationCheckout, Timeout: true},
		},
		"a network that cannot be made": {
			shape: func(runtime *fakeRuntime) { runtime.netErr = errors.New("no address left") },
			want:  &model.Unprepared{Stage: model.PreparationNetwork},
		},
		"an input that is not the file its hash names": {
			shape: func(runtime *fakeRuntime) {
				runtime.shapeJob = func(assignment *execute.Assignment) {
					source := filepath.Join(runtime.t.TempDir(), "input")
					require.NoError(runtime.t, os.WriteFile(source, []byte("bytes"), 0o600))
					assignment.Inputs = []execute.Input{{Name: "0.test", Path: source, SHA256: shaOf("other bytes")}}
				}
			},
			want: &model.Unprepared{Stage: model.PreparationChangedInput},
		},
		"an image whose home is over its bound": {shape: func(runtime *fakeRuntime) { runtime.startErr = containers.ErrImageHome }},
		"a container that does not start": {
			shape: func(runtime *fakeRuntime) { runtime.startErr = errors.New("no such cgroup") },
			want:  &model.Unprepared{Stage: model.PreparationContainer},
		},
		"a container's create that runs out of time": {
			shape: func(runtime *fakeRuntime) { runtime.loseCreate = true },
			want:  &model.Unprepared{Stage: model.PreparationContainer, Timeout: true},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			result, _, _ := executesOn(t, time.Minute, greenScript, test.shape)
			require.Equal(t, test.want, result.Unprepared)
		})
	}
}

// The command of a job that runs again after a kill for memory ran, so a second sandbox that
// cannot be prepared says nothing of the run's own preparation.
func TestASecondSandboxThatCannotBePreparedNamesNoStep(t *testing.T) {
	t.Parallel()
	run := twice(t, time.Minute, func(*fakeRuntime) {}, func(_ *testing.T, runner *fakeRunner) {
		runner.started()
		runner.runtime.mutex.Lock()
		runner.runtime.startErr = errors.New("no such cgroup")
		runner.runtime.mutex.Unlock()
		killedRunner(runner)
	}, func(*testing.T, *fakeRunner) {})
	require.Equal(t, 2, run.runtime.starts, "the second sandbox's start was tried")
	require.Nil(t, run.result.Unprepared)
}

// A preparation that the execution's stop ended says nothing of the host.
func TestAStoppedPreparationNamesNoStep(t *testing.T) {
	t.Parallel()
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	data := shortDirectory(t)
	runtime := &fakeRuntime{t: t, cgroups: execute.Cgroups{Root: filepath.Join(data, "cgroup")}, script: greenScript}
	executor, err := execute.New(execute.Options{
		DataDirectory: data, Instance: "instance-1", RunnerBinary: "builder", Runtime: runtime, Cgroups: runtime.cgroups,
		Logs: logsOf(t, data), Shutdown: context.Background(),
		Checkout: func(ctx context.Context, _ execute.Assignment, _ string) error {
			stop()
			return ctx.Err()
		},
	})
	require.NoError(t, err)
	runtime.executor = func() *execute.Executor { return executor }
	result := executor.Execute(ctx, execute.Assignment{
		ID: uuid.New(), Fence: 1, Project: uuid.New(), Sandbox: uuid.New(), Image: reference, Command: []string{"true"},
		Timeout: time.Minute, Limits: execute.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64},
	})
	require.NoError(t, result.Release(t.Context()))
	require.Nil(t, result.Unprepared)
}

// A sandbox whose directories cannot be made, as on a full disk, names that step.
func TestASandboxWhoseDirectoriesCannotBeMadeNamesTheStep(t *testing.T) {
	t.Parallel()
	sandbox := uuid.New()
	run := unreleased(t, time.Minute, greenScript, func(runtime *fakeRuntime) {
		runtime.shapeJob = func(assignment *execute.Assignment) { assignment.Sandbox = sandbox }
		runtime.options = func(options execute.Options) execute.Options {
			sandboxes := filepath.Join(options.DataDirectory, "agent", "sandboxes")
			require.NoError(runtime.t, os.MkdirAll(sandboxes, 0o750))
			require.NoError(runtime.t, os.WriteFile(filepath.Join(sandboxes, sandbox.String()), nil, 0o600)) // no directory can be made there
			return options
		}
	})
	require.Equal(t, &model.Unprepared{Stage: model.PreparationDirectory}, run.result.Unprepared, run.result.Outcome.Summary)
}

// A full disk is looked for while a started command runs, a step is named where no command
// started: a result has one of the two at most. A preparation that fails on a full disk moves the
// run and counts against the host (B176); a command that fails on one is errored where it ran
// (B179).
func TestAFullDiskAndAFailedStepAreNeverBothSaid(t *testing.T) {
	t.Parallel()
	full := func(options execute.Options) execute.Options {
		return execute.WithSpace(options, func(string) (datadir.Space, error) { return datadir.Space{}, nil }, time.Millisecond)
	}
	prepared, _, _ := executesOn(t, time.Minute, greenScript, func(runtime *fakeRuntime) {
		runtime.options, runtime.checkErr = full, errors.New("write: no space left on device")
	})
	require.Equal(t, &model.Unprepared{Stage: model.PreparationCheckout}, prepared.Unprepared)
	require.Empty(t, prepared.OutOfRoom)
	require.Contains(t, prepared.Outcome.Summary, "no space left on device")

	ran, _, _ := executesOn(t, time.Minute, func(_ *testing.T, runner *fakeRunner) {
		runner.started()
		runner.exited(1)
		runner.echo()
	}, func(runtime *fakeRuntime) { runtime.options = full })
	require.Nil(t, ran.Unprepared)
	require.Equal(t, execute.SummaryDiskFull, ran.OutOfRoom)
	require.Equal(t, execute.SummaryDiskFull, ran.Outcome.Summary)
}

// A run's log is the execution's first write to the disk: one that cannot be opened, as on a full
// disk, names the step, unless the execution was stopped.
func TestARunsLogThatCannotBeOpenedNamesTheStep(t *testing.T) {
	t.Parallel()
	for name, test := range map[string]struct {
		stopped bool
		want    *model.Unprepared
	}{
		"on a full disk": {want: &model.Unprepared{Stage: model.PreparationDirectory}},
		"stopped":        {stopped: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			data := shortDirectory(t)
			runtime := &fakeRuntime{t: t, cgroups: execute.Cgroups{Root: filepath.Join(data, "cgroup")}, script: greenScript}
			logs := logsOf(t, data)
			executor, err := execute.New(execute.Options{
				DataDirectory: data, Instance: "instance-1", RunnerBinary: "builder", Runtime: runtime, Cgroups: runtime.cgroups,
				Logs: logs, Checkout: runtime.checkout, Shutdown: context.Background(),
			})
			require.NoError(t, err)
			run := uuid.New()
			require.NoError(t, os.MkdirAll(filepath.Dir(logs.Directory(run)), 0o750))
			require.NoError(t, os.WriteFile(logs.Directory(run), nil, 0o600)) // no log can be made there
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			if test.stopped {
				stop()
			}
			result := executor.Execute(ctx, execute.Assignment{
				ID: run, Fence: 1, Project: uuid.New(), Sandbox: uuid.New(), Image: reference, Command: []string{"true"},
				Timeout: time.Minute, Limits: execute.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64},
			})
			require.Contains(t, result.Outcome.Summary, "the run's log could not be opened")
			require.Equal(t, test.want, result.Unprepared)
		})
	}
}
