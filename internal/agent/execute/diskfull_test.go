package execute_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/datadir"
	"github.com/govengers/builder/internal/model"
)

var roomy = datadir.Space{Bytes: 100 << 30, Inodes: 1000, FreeInodes: 500}

// A command that fails while a volume the sandbox writes to, or the sandboxes' mount, is out of room is `errored`, never
// `red`, whether the look that saw it came before, during or after it; a green one stays green, and
// with room a failure is the command's own (B179).
func TestAFailureOnAFullDiskIsNotRed(t *testing.T) {
	t.Parallel()
	const during, before, after = "during", "before", "after"
	const disk, mount = execute.SummaryDiskFull, execute.SummaryWorkspacesFull
	noBytes := datadir.Space{}
	for name, test := range map[string]struct {
		full    datadir.Space
		when    string
		status  int
		volume  string // the one out of room, below the data directory
		also    string // a second one that is, when set
		verdict model.Verdict
		found   string // what the result says was out of room, the summary of an errored run
	}{
		"no bytes during the command":    {datadir.Space{Bytes: 1<<30 - 1}, during, 1, "agent", "", model.VerdictErrored, disk},
		"no inodes during the command":   {datadir.Space{Bytes: 100 << 30, Inodes: 1000, FreeInodes: 9}, during, 1, "agent", "", model.VerdictErrored, disk},
		"full as the command starts":     {noBytes, before, 1, "agent", "", model.VerdictErrored, disk},
		"full as the command ends":       {noBytes, after, 1, "agent", "", model.VerdictErrored, disk},
		"the caches' volume":             {noBytes, during, 1, "cache", "", model.VerdictErrored, disk},
		"the data directory's own":       {noBytes, during, 1, ".", "", model.VerdictRed, ""},
		"the runtime's volume":           {noBytes, during, 1, "runtime", "", model.VerdictErrored, disk},
		"a green run":                    {noBytes, during, 0, "agent", "", model.VerdictGreen, disk},
		"just enough room":               {datadir.Space{Bytes: 1 << 30, Inodes: 1000, FreeInodes: 10}, during, 1, "agent", "", model.VerdictRed, ""},
		"no inodes counted":              {datadir.Space{Bytes: 100 << 30}, during, 1, "agent", "", model.VerdictRed, ""},
		"the workspace mount":            {noBytes, during, 1, "agent/sandboxes", "", model.VerdictErrored, mount},
		"the mount at the command's end": {noBytes, after, 1, "agent/sandboxes", "", model.VerdictErrored, mount},
		"a green run on a full mount":    {noBytes, during, 0, "agent/sandboxes", "", model.VerdictGreen, mount},
		// without a mount the sandboxes' directory is as full as the agent's volume it lies on
		"both, the disk is named": {noBytes, during, 1, "agent/sandboxes", "agent", model.VerdictErrored, disk},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			data := shortDirectory(t)
			runtimeVolume := filepath.Join(data, "runtime")
			var full atomic.Bool
			var looks atomic.Int64
			full.Store(test.when == before)
			look := func(directory string) (datadir.Space, error) {
				looks.Add(1)
				if (directory == filepath.Join(data, test.volume) || test.also != "" && directory == filepath.Join(data, test.also)) && full.Load() {
					return test.full, nil
				}
				return roomy, nil
			}
			runtime := &fakeRuntime{t: t, cgroups: execute.Cgroups{Root: filepath.Join(data, "cgroup")}}
			runtime.script = func(t *testing.T, runner *fakeRunner) {
				runner.started()
				switch test.when {
				case before:
					full.Store(false)
				case during:
					full.Store(true)
					seen := looks.Load()
					assert.Eventually(t, func() bool { return looks.Load() >= seen+4 }, 10*time.Second, time.Millisecond)
					full.Store(false)
				case after:
					full.Store(true)
				}
				runner.exited(test.status)
				runner.echo()
			}
			every := time.Millisecond
			if test.when != during {
				every = time.Hour // only the looks at the start and the end
			}
			executor, err := execute.New(execute.WithSpace(execute.Options{
				DataDirectory: data, RuntimeVolume: runtimeVolume, Shutdown: context.Background(), Logs: logsOf(t, data), Instance: "instance-1",
				RunnerBinary: "builder", Runtime: runtime, Cgroups: runtime.cgroups,
				Checkout: func(context.Context, execute.Assignment, string) error { return nil },
			}, look, every))
			require.NoError(t, err)
			runtime.executor = func() *execute.Executor { return executor }

			result := executor.Execute(t.Context(), execute.Assignment{
				ID: uuid.New(), Fence: 1, Project: uuid.New(), Sandbox: uuid.New(), Image: reference, Command: []string{"true"},
				Timeout: time.Minute, Limits: execute.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64},
			})

			assert.Equal(t, test.verdict, result.Outcome.Verdict, result.Outcome.Summary)
			assert.Equal(t, test.found, result.OutOfRoom, "what the caller judges a build and a part's outputs by")
			if test.verdict == model.VerdictErrored {
				assert.Equal(t, test.found, result.Outcome.Summary)
			}
			require.NoError(t, result.Release(t.Context()))
		})
	}
}

// A volume that cannot be looked at says nothing about a run.
func TestAVolumeThatCannotBeLookedAtChangesNoVerdict(t *testing.T) {
	t.Parallel()
	data := shortDirectory(t)
	runtime := &fakeRuntime{t: t, cgroups: execute.Cgroups{Root: filepath.Join(data, "cgroup")}}
	runtime.script = func(_ *testing.T, runner *fakeRunner) {
		runner.started()
		runner.exited(1)
		runner.echo()
	}
	executor, err := execute.New(execute.WithSpace(execute.Options{
		DataDirectory: data, Shutdown: context.Background(), Logs: logsOf(t, data), Instance: "instance-1", RunnerBinary: "builder",
		Runtime: runtime, Cgroups: runtime.cgroups, Checkout: func(context.Context, execute.Assignment, string) error { return nil },
	}, func(string) (datadir.Space, error) { return datadir.Space{}, errors.New("no such volume") }, time.Hour))
	require.NoError(t, err)
	runtime.executor = func() *execute.Executor { return executor }

	result := executor.Execute(t.Context(), execute.Assignment{
		ID: uuid.New(), Fence: 1, Project: uuid.New(), Sandbox: uuid.New(), Image: reference, Command: []string{"false"},
		Timeout: time.Minute, Limits: execute.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64},
	})

	assert.Equal(t, model.VerdictRed, result.Outcome.Verdict, result.Outcome.Summary)
	require.NoError(t, result.Release(t.Context()))
}

// A volume whose statfs hangs does not keep the self-fence or the stop from ending the sandbox
// (B85), nor the execution from ending.
func TestAHungVolumeDoesNotKeepAStoppedSandboxAlive(t *testing.T) {
	t.Parallel()
	data := shortDirectory(t)
	var hung atomic.Bool
	release := make(chan struct{})
	look := func(string) (datadir.Space, error) {
		if hung.Load() {
			<-release
		}
		return roomy, nil
	}
	running := make(chan struct{})
	runtime := &fakeRuntime{t: t, cgroups: execute.Cgroups{Root: filepath.Join(data, "cgroup")}}
	runtime.script = func(_ *testing.T, runner *fakeRunner) {
		runner.started()
		hung.Store(true)
		close(running)
		<-release
	}
	executor, err := execute.New(execute.WithSpace(execute.Options{
		DataDirectory: data, Shutdown: context.Background(), Logs: logsOf(t, data), Instance: "instance-1", RunnerBinary: "builder",
		Runtime: runtime, Cgroups: runtime.cgroups, Checkout: func(context.Context, execute.Assignment, string) error { return nil },
	}, look, time.Millisecond))
	require.NoError(t, err)
	runtime.executor = func() *execute.Executor { return executor }
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		result := executor.Execute(ctx, execute.Assignment{
			ID: uuid.New(), Fence: 1, Project: uuid.New(), Sandbox: uuid.New(), Image: reference, Command: []string{"true"},
			Timeout: time.Minute, Limits: execute.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64},
		})
		assert.NoError(t, result.Release(context.Background()))
	}()
	t.Cleanup(func() { close(release) })
	<-running

	cancel() // what the self-fence and the agent's stop do

	select {
	case <-done: // the volume still hangs
	case <-time.After(30 * time.Second):
		t.Fatal("the stopped execution did not end while the volume hangs")
	}
	runtime.mutex.Lock()
	defer runtime.mutex.Unlock()
	assert.True(t, runtime.killed)
}

// smallFileSystem names a directory on a file system the test may fill, a little over the 1 GiB
// under which a volume counts as full (.github/workflows/docker.yml makes one).
const smallFileSystem = "BUILDER_SMALL_FILESYSTEM"

// The same with a file system that a job really fills, and the look at it the agent's own.
func TestAFilledFileSystemTurnsRedIntoErrored(t *testing.T) {
	small := os.Getenv(smallFileSystem)
	if small == "" {
		t.Skip(smallFileSystem + " names no file system to fill")
	}
	before, err := datadir.SpaceOf(small)
	require.NoError(t, err)
	require.Greater(t, before.Bytes, int64(1<<30), "the case starts with room")
	require.Less(t, before.Bytes, int64(2<<30), "a file system of its own, not a whole disk")

	for _, run := range []struct {
		name    string
		fills   bool
		status  int
		verdict model.Verdict
	}{
		{"the job fills it and fails", true, 1, model.VerdictErrored},
		{"the job fills it and passes", true, 0, model.VerdictGreen},
		{"a job that fails with room", false, 1, model.VerdictRed},
	} {
		data := shortDirectory(t)
		runtime := &fakeRuntime{t: t, cgroups: execute.Cgroups{Root: filepath.Join(data, "cgroup")}}
		filler := filepath.Join(small, "filler")
		runtime.script = func(t *testing.T, runner *fakeRunner) {
			runner.started()
			if run.fills {
				assert.NoError(t, fill(filler, before.Bytes-1<<30+1<<20))
			}
			runner.exited(run.status)
			runner.echo()
		}
		executor, err := execute.New(execute.Options{
			DataDirectory: data, RuntimeVolume: small, Shutdown: context.Background(), Logs: logsOf(t, data), Instance: "instance-1",
			RunnerBinary: "builder", Runtime: runtime, Cgroups: runtime.cgroups,
			Checkout: func(context.Context, execute.Assignment, string) error { return nil },
		})
		require.NoError(t, err)
		runtime.executor = func() *execute.Executor { return executor }

		result := executor.Execute(t.Context(), execute.Assignment{
			ID: uuid.New(), Fence: 1, Project: uuid.New(), Sandbox: uuid.New(), Image: reference, Command: []string{"true"},
			Timeout: time.Minute, Limits: execute.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64},
		})

		assert.Equal(t, run.verdict, result.Outcome.Verdict, "%s: %s", run.name, result.Outcome.Summary)
		require.NoError(t, result.Release(t.Context()))
		if run.fills {
			require.NoError(t, os.Remove(filler)) //nolint:gosec // G703: the test's own file
		}
	}
}

// fill writes size bytes of zeros to path.
func fill(path string, size int64) (err error) {
	file, err := os.Create(path) //nolint:gosec // G304: the test's own file
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	block := make([]byte, 1<<20)
	for ; size > 0; size -= int64(len(block)) {
		if _, err := file.Write(block[:min(size, int64(len(block)))]); err != nil {
			return err
		}
	}
	return nil
}
