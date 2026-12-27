package agent_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent"
	"github.com/govengers/builder/internal/agent/containers"
	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/agent/hostshare"
	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/runlog"
)

// fakeFiles is the files between agents in memory: held by hash, what was put by name.
type fakeFiles struct {
	held map[string]string
	put  map[string]string
	err  error
}

func (f *fakeFiles) Put(_ context.Context, _ uuid.UUID, name, path string, _ bool) (string, error) {
	if f.err != nil {
		return "", f.err
	}
	content, err := os.ReadFile(path) //nolint:gosec // G304: the test's file
	f.put[name] = string(content)
	return "", err
}

func (f *fakeFiles) Get(_ context.Context, _ uuid.UUID, hash, destination string, _ bool) error {
	content, found := f.held[hash]
	if !found {
		return hostshare.ErrNoFile
	}
	return os.WriteFile(destination, []byte(content), 0o600)
}

func executionsWithFiles(t *testing.T, files hostshare.Files) agent.Executions {
	t.Helper()
	return executionsWithStore(t, files, nil)
}

func executionsWithStore(t *testing.T, files hostshare.Files, binaries *hostshare.Binaries) agent.Executions {
	t.Helper()
	data := t.TempDir()
	logs, err := runlog.New(&runlog.Options{DataDirectory: filepath.Join(data, "agent")})
	require.NoError(t, err)
	executor, err := execute.New(execute.Options{
		DataDirectory: data, Shutdown: context.Background(), Instance: "instance-1", RunnerBinary: filepath.Join(data, "builder"),
		Runtime: runtimeNever{}, Cgroups: execute.Cgroups{Root: t.TempDir()}, Logs: logs,
		Checkout: func(context.Context, execute.Assignment, string) error { return errNever },
	})
	require.NoError(t, err)
	return agent.ExecutionsOf(agent.ExecutionsOptions{Executor: executor, Runtime: runtimeNever{}, Files: files, Binaries: binaries})
}

func command(shape func(*protocol.Assign)) protocol.Assign {
	assign := protocol.Assign{Type: protocol.TypeAssign, Assignment: uuid.New(), Fence: 1, Kind: protocol.KindCommand}
	shape(&assign)
	return assign
}

func ended(t *testing.T, verdict model.Verdict, exit int, files map[string]string) execute.Result {
	t.Helper()
	workspace := t.TempDir()
	for name, content := range files {
		require.NoError(t, os.WriteFile(filepath.Join(workspace, name), []byte(content), 0o600))
	}
	return execute.Result{Workspace: workspace, Exited: true, Outcome: model.Outcome{Verdict: verdict, ExitCode: &exit}}
}

// A part's declared outputs are put by name whether it is green or red; a green part that left one
// unwritten is red, a red one keeps its own failure, and an upload that fails is errored (B140).
func TestAPartsDeclaredOutputsArePut(t *testing.T) {
	t.Parallel()
	files := &fakeFiles{put: map[string]string{}}
	executions := executionsWithFiles(t, files)
	declares := command(func(assign *protocol.Assign) { assign.Outputs = []string{"cover.out", "report"} })

	_, outcome := agent.PartFiles(t.Context(), executions, declares, ended(t, model.VerdictGreen, 0, map[string]string{"cover.out": "1", "report": "2"}))
	require.Nil(t, outcome)
	assert.Equal(t, map[string]string{"cover.out": "1", "report": "2"}, files.put)

	_, outcome = agent.PartFiles(t.Context(), executions, declares, ended(t, model.VerdictGreen, 0, map[string]string{"cover.out": "1"}))
	require.NotNil(t, outcome)
	assert.Equal(t, protocol.Outcome{Verdict: "red", Summary: "the output report was not written"}, *outcome)

	clear(files.put)
	_, outcome = agent.PartFiles(t.Context(), executions, declares, ended(t, model.VerdictRed, 1, map[string]string{"cover.out": "kept"}))
	assert.Nil(t, outcome)
	assert.Equal(t, map[string]string{"cover.out": "kept"}, files.put)

	files.err = hostshare.ErrFileTooLarge
	_, outcome = agent.PartFiles(t.Context(), executions, declares, ended(t, model.VerdictGreen, 0, map[string]string{"cover.out": "1", "report": "2"}))
	require.NotNil(t, outcome)
	assert.Equal(t, protocol.Outcome{Verdict: "red", Summary: "the output cover.out is over the server's bound"}, *outcome)

	// a run that ended errored keeps its reason when an upload fails after it
	killed := ended(t, model.VerdictErrored, 137, map[string]string{"cover.out": "1", "report": "2"})
	killed.Outcome.Summary = "killed for memory"
	_, outcome = agent.PartFiles(t.Context(), executions, declares, killed)
	assert.Nil(t, outcome)

	// a file whose name no run's file may have makes a green part red, and nothing is put of it
	files.err = nil
	clear(files.put)
	tabbed := command(func(assign *protocol.Assign) { assign.Outputs = []string{"*"} })
	_, outcome = agent.PartFiles(t.Context(), executions, tabbed, ended(t, model.VerdictGreen, 0, map[string]string{"a\tb": "1"}))
	require.NotNil(t, outcome)
	assert.Equal(t, protocol.Outcome{Verdict: "red", Summary: `the output "a\tb" has a name no file of a run may have`}, *outcome)
	assert.Empty(t, files.put)

	files.err = hostshare.ErrNoServerRoom
	_, outcome = agent.PartFiles(t.Context(), executions, declares, ended(t, model.VerdictGreen, 0, map[string]string{"cover.out": "1", "report": "2"}))
	require.NotNil(t, outcome)
	assert.Equal(t, "errored", outcome.Verdict)

	// an output missing after a full disk may be the disk's doing: never red (B179)
	files.err = nil
	full := ended(t, model.VerdictGreen, 0, map[string]string{"cover.out": "1"})
	full.OutOfRoom = execute.SummaryWorkspacesFull
	_, outcome = agent.PartFiles(t.Context(), executions, declares, full)
	require.NotNil(t, outcome)
	assert.Equal(t, protocol.Outcome{Verdict: "errored", Summary: execute.SummaryWorkspacesFull}, *outcome)
}

// The closing part's inputs are fetched by their hashes and placed under their names; one the
// server has not is the run's errored before anything runs (B140).
func TestTheClosingPartsInputsAreFetched(t *testing.T) {
	t.Parallel()
	executions := executionsWithFiles(t, &fakeFiles{held: map[string]string{"h1": "one", "h2": "two"}})
	closing := command(func(assign *protocol.Assign) {
		assign.Inputs = []model.PartInput{{Name: "unit/1/cover.out", SHA256: "h1"}, {Name: "unit/2/cover.out", SHA256: "h2"}}
	})

	job, outcome := agent.PartFiles(t.Context(), executions, closing, execute.Result{})
	require.Nil(t, outcome)
	assert.Equal(t, []string{"unit/1/cover.out=one", "unit/2/cover.out=two"}, job.Command)

	_, refused := agent.PartFiles(t.Context(), executions, command(func(assign *protocol.Assign) {
		assign.Inputs = []model.PartInput{{Name: "lint/a", SHA256: "gone"}}
	}), execute.Result{})
	require.NotNil(t, refused)
	assert.Equal(t, "the input lint/a could not be fetched", refused.Summary)
}

// refusing are files whose server refuses every upload for now, until the transfer's ctx ends.
type refusing struct{ fakeFiles }

func (r *refusing) Put(ctx context.Context, _ uuid.UUID, _, _ string, _ bool) (string, error) {
	<-ctx.Done()
	return "", errors.Join(hostshare.ErrUnavailable, ctx.Err())
}

// The upload of a part's outputs ends when the leader would end the run (B85, B164): 15 minutes of
// preparation, the recipe's timeout and 5 more after the agent began.
func TestAnUploadEndsWithTheRunsBound(t *testing.T) {
	t.Parallel()
	executions := executionsWithFiles(t, &refusing{})
	declares := command(func(assign *protocol.Assign) { assign.Outputs, assign.Timeout = []string{"cover.out"}, 60 })
	bounded, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	began := time.Now().Add(-(15*time.Minute + time.Minute + 5*time.Minute) + time.Second)
	outcome := agent.ResultsOf(bounded, executions, began, declares, ended(t, model.VerdictGreen, 0, map[string]string{"cover.out": "1"}))

	require.NoError(t, bounded.Err(), "the run's bound ended it, not the test's")
	require.NotNil(t, outcome)
	assert.Equal(t, protocol.Outcome{Verdict: "errored", Summary: "the output cover.out could not be uploaded"}, *outcome)
}

// An assign sent again counts from the record's assignment, not from this execution's start.
func TestAnUploadOfAnAssignSentAgainEndsWithTheLeadersBound(t *testing.T) {
	t.Parallel()
	executions := executionsWithFiles(t, &refusing{})
	declares := command(func(assign *protocol.Assign) {
		assign.Outputs, assign.Timeout = []string{"cover.out"}, 60
		assign.AssignedSeconds = int64((15*time.Minute+time.Minute+5*time.Minute)/time.Second) - 1
	})
	bounded, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	outcome := agent.ResultsOf(bounded, executions, time.Now(), declares, ended(t, model.VerdictGreen, 0, map[string]string{"cover.out": "1"}))

	require.NoError(t, bounded.Err(), "the run's bound ended it, not the test's")
	require.NotNil(t, outcome)
}

// An input that is a program is kept by the host: a second follower on it asks the server for
// nothing (B143, B168).
func TestAProgramTwoFollowersAreGivenIsFetchedOnce(t *testing.T) {
	t.Parallel()
	program := "a test binary"
	hash := fmt.Sprintf("%x", sha256.Sum256([]byte(program)))
	files := &fakeFiles{held: map[string]string{hash: program}}
	stored := filepath.Join(t.TempDir(), "binaries")
	store, err := hostshare.NewBinaries(&hostshare.BinariesOptions{Directory: stored, Files: files})
	require.NoError(t, err)
	require.NoError(t, store.Load())
	executions := executionsWithStore(t, files, store)
	follower := func() protocol.Assign {
		return command(func(assign *protocol.Assign) {
			assign.Inputs = []model.PartInput{{Name: "build/test", SHA256: hash, Executable: true}}
		})
	}
	for range 2 {
		job, outcome := agent.PartFiles(t.Context(), executions, follower(), execute.Result{})
		require.Nil(t, outcome)
		require.Equal(t, []string{"build/test=" + program}, job.Command)
		require.NotContains(t, job.Inputs[0].Path, stored, "the store holds it only until it is placed")
		clear(files.held)
	}
}

// Any other input is kept by the host too, and placed as what it is: no program.
func TestAnInputThatIsNoProgramIsFetchedOnceAndStaysNone(t *testing.T) {
	t.Parallel()
	content := "a fixture"
	hash := fmt.Sprintf("%x", sha256.Sum256([]byte(content)))
	files := &fakeFiles{held: map[string]string{hash: content}}
	binaries, err := hostshare.NewBinaries(&hostshare.BinariesOptions{Directory: filepath.Join(t.TempDir(), "binaries"), Files: files})
	require.NoError(t, err)
	require.NoError(t, binaries.Load())
	executions := executionsWithStore(t, files, binaries)
	for range 2 {
		job, outcome := agent.PartFiles(t.Context(), executions, command(func(assign *protocol.Assign) {
			assign.Inputs = []model.PartInput{{Name: "build/fixture", SHA256: hash}}
		}), execute.Result{})
		require.Nil(t, outcome)
		require.Equal(t, []string{"build/fixture=" + content}, job.Command)
		require.Equal(t, hash, job.Inputs[0].SHA256, "the placed file is checked against its name's hash")
		require.Zero(t, job.Modes[0]&0o111)
		clear(files.held)
	}
}

// panickingFiles panic at every fetch.
type panickingFiles struct{ fakeFiles }

func (*panickingFiles) Get(context.Context, uuid.UUID, string, string, bool) error { panic("broken") }

func TestAPanicInAFetchEndsTheAssignmentOnly(t *testing.T) {
	t.Parallel()
	_, refused := agent.PartFiles(t.Context(), executionsWithFiles(t, &panickingFiles{}), command(func(assign *protocol.Assign) {
		assign.Inputs = []model.PartInput{{Name: "build/test", SHA256: "h1"}}
	}), execute.Result{})

	require.NotNil(t, refused)
	require.Equal(t, "the input build/test could not be fetched", refused.Summary)
}

// The store holds a program only until it is placed: one the store has no room for is gone from it
// while its assignment still has it (B143, B168). Where the store's filesystem does not link, the
// assignment has a copy that runs.
func TestAProgramStaysWithItsAssignmentNotWithTheStore(t *testing.T) {
	t.Parallel()
	program := "a test binary"
	hash := fmt.Sprintf("%x", sha256.Sum256([]byte(program)))
	for name, linked := range map[string]bool{"linked": true, "copied": false} {
		files := &fakeFiles{held: map[string]string{hash: program}}
		stored := filepath.Join(t.TempDir(), "binaries")
		store, err := hostshare.NewBinaries(&hostshare.BinariesOptions{Directory: stored, Files: files, MaximumBytes: 1})
		require.NoError(t, err)
		require.NoError(t, store.Load())
		executions := executionsWithStore(t, files, store)
		if !linked {
			agent.FailLinks(executions)
		}

		inputs, done, refused := agent.Staged(t.Context(), executions, command(func(assign *protocol.Assign) {
			assign.Inputs = []model.PartInput{{Name: "build/test", SHA256: hash, Executable: true}}
		}))

		require.Nil(t, refused, name)
		kept, err := os.ReadDir(stored)
		require.NoError(t, err)
		require.Empty(t, kept, name)
		content, err := os.ReadFile(inputs[0].Path)
		require.NoError(t, err, name)
		require.Equal(t, program, string(content), name)
		information, err := os.Stat(inputs[0].Path)
		require.NoError(t, err, name)
		require.Equal(t, os.FileMode(0o555), information.Mode().Perm(), name)
		done()
	}
}

// runtimePrepares is a runtime that gets a sandbox as far as its inputs.
type runtimePrepares struct{ runtimeNever }

func (runtimePrepares) Digest(context.Context, string) (string, error) {
	return "sha256:" + strings.Repeat("a", 64), nil
}

func (runtimePrepares) CreateNetwork(context.Context, string, map[string]string) error { return nil }

func (runtimePrepares) RemoveNetwork(context.Context, string) error { return nil }

// RemoveContainer: the container is asked for beside the checkout and fails, and the release
// removes it by its name.
func (runtimePrepares) RemoveContainer(context.Context, string) error { return nil }

// objectsAtHand have every commit.
type objectsAtHand struct{ objectsFailing }

func (*objectsAtHand) Fetch(context.Context, uuid.UUID, string, ...string) (string, error) {
	return "", nil
}

// A program the server answers with other bytes than its hash names ends the assignment errored
// before anything of it runs, though it is placed from the host's store (B123, B168).
func TestAProgramWithOtherBytesNeverRuns(t *testing.T) {
	t.Parallel()
	hash := fmt.Sprintf("%x", sha256.Sum256([]byte("a test binary")))
	files := &fakeFiles{held: map[string]string{hash: "another program"}}
	data, err := os.MkdirTemp("/tmp", "parts") // a unix socket's path is short
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(data) })
	binaries, err := hostshare.NewBinaries(&hostshare.BinariesOptions{Directory: filepath.Join(data, "agent", "binaries"), Files: files})
	require.NoError(t, err)
	require.NoError(t, binaries.Load())
	logs, err := runlog.New(&runlog.Options{DataDirectory: filepath.Join(data, "agent")})
	require.NoError(t, err)
	runner := filepath.Join(data, "builder")
	require.NoError(t, os.WriteFile(runner, []byte("the runner"), 0o700)) //nolint:gosec // G306: executable
	executor, err := execute.New(execute.Options{
		DataDirectory: data, Shutdown: context.Background(), Instance: "instance-1", RunnerBinary: runner,
		Runtime: runtimePrepares{}, Cgroups: execute.Cgroups{Root: t.TempDir()}, Logs: logs,
		Checkout: func(context.Context, execute.Assignment, string) error { return nil },
	})
	require.NoError(t, err)
	executions := agent.ExecutionsOf(agent.ExecutionsOptions{Executor: executor, Runtime: runtimePrepares{}, Files: files, Binaries: binaries, Objects: &objectsAtHand{}})
	follower := command(func(assign *protocol.Assign) {
		assign.Project, assign.Image, assign.Timeout, assign.Command = uuid.New(), "golang:1", 60, []string{"true"}
		assign.Inputs = []model.PartInput{{Name: "build/test", SHA256: hash, Executable: true}}
	})

	execution := executions.Execute(t.Context(), follower, func(time.Time) { t.Error("the command was started") })

	require.Equal(t, protocol.Outcome{Verdict: "errored", Summary: "the input is not the file its hash names: build/test"}, execution.Outcome)
	require.Equal(t, &model.Unprepared{Stage: model.PreparationChangedInput}, execution.Unprepared)
	require.False(t, execution.Prepared)
	_, err = execution.Release(t.Context())
	require.NoError(t, err)
}

// fullDisk are files the host cannot store.
type fullDisk struct{ fakeFiles }

func (*fullDisk) Get(_ context.Context, _ uuid.UUID, _, destination string, _ bool) error {
	return &fs.PathError{Op: "write", Path: destination, Err: syscall.ENOSPC}
}

// An input the host could not store names the step `fetch`; one the server has not names none.
func TestAnInputTheHostCannotStoreNamesAStep(t *testing.T) {
	t.Parallel()
	for name, test := range map[string]struct {
		files hostshare.Files
		want  *model.Unprepared
	}{
		"a full disk":   {files: &fullDisk{}, want: &model.Unprepared{Stage: model.PreparationFetch}},
		"no such input": {files: &fakeFiles{}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			executions := agent.ExecutionsOf(agent.ExecutionsOptions{
				Executor: executorOf(t, runtimeNever{}), Runtime: runtimeNever{}, Files: test.files, Objects: &objectsAtHand{},
			})
			execution := executions.Execute(t.Context(), command(func(assign *protocol.Assign) {
				assign.Inputs = []model.PartInput{{Name: "lint/a", SHA256: "h1"}}
			}), func(time.Time) {})
			require.Equal(t, "the input lint/a could not be fetched", execution.Outcome.Summary)
			require.Equal(t, test.want, execution.Unprepared)
			_, err := execution.Release(t.Context())
			require.NoError(t, err)
		})
	}
}

// runtimeStarts starts a sandbox whose runner never speaks: the execution is stopped once it runs.
type runtimeStarts struct {
	runtimePrepares
	stop context.CancelFunc
}

func (runtimeStarts) CreateContainer(context.Context, containers.ContainerSpec) (string, error) {
	return "id", nil
}

func (r runtimeStarts) StartContainer(context.Context, string) error {
	time.AfterFunc(200*time.Millisecond, r.stop) // the container's start is over
	return nil
}

// A sandbox that started and whose command's start was never told counts as prepared at its end.
func TestASandboxThatStartedIsPrepared(t *testing.T) {
	t.Parallel()
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	runtime := runtimeStarts{stop: stop}
	executions := agent.ExecutionsOf(agent.ExecutionsOptions{Executor: executorOf(t, runtime), Runtime: runtime, Objects: &objectsAtHand{}})
	execution := executions.Execute(ctx, command(func(assign *protocol.Assign) {
		assign.Image, assign.Timeout, assign.Command = "golang:1", 60, []string{"true"}
	}), func(time.Time) { t.Error("the command was started") })
	require.True(t, execution.Prepared, execution.Outcome.Summary)
	require.Nil(t, execution.Unprepared)
}

// executorOf is an executor over runtime whose checkout writes nothing.
func executorOf(t *testing.T, runtime execute.Runtime) *execute.Executor {
	t.Helper()
	data, err := os.MkdirTemp("/tmp", "parts") // a unix socket's path is short
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(data) })
	return executorIn(t, data, runtime)
}

// executorIn is executorOf in the agent's data directory data.
func executorIn(t *testing.T, data string, runtime execute.Runtime) *execute.Executor {
	t.Helper()
	logs, err := runlog.New(&runlog.Options{DataDirectory: filepath.Join(data, "agent")})
	require.NoError(t, err)
	runner := filepath.Join(data, "builder")
	require.NoError(t, os.WriteFile(runner, []byte("the runner"), 0o700)) //nolint:gosec // G306: executable
	executor, err := execute.New(execute.Options{
		DataDirectory: data, Shutdown: context.Background(), Instance: "instance-1", RunnerBinary: runner,
		Runtime: runtime, Cgroups: execute.Cgroups{Root: t.TempDir()}, Logs: logs,
		Checkout: func(context.Context, execute.Assignment, string) error { return nil },
	})
	require.NoError(t, err)
	return executor
}

// A part whose directory for files cannot be made, as on a full disk, names that step.
func TestAPartWhoseFilesCannotBePlacedNamesAStep(t *testing.T) {
	t.Parallel()
	data := t.TempDir()
	executions := agent.ExecutionsOf(agent.ExecutionsOptions{Executor: executorIn(t, data, runtimeNever{}), Runtime: runtimeNever{}, Files: &fakeFiles{}})
	follower := command(func(assign *protocol.Assign) {
		assign.Inputs = []model.PartInput{{Name: "lint/a", SHA256: "h1"}}
	})
	blocked := execute.RunDirectory(filepath.Join(data, "agent"), follower.Assignment)
	require.NoError(t, os.MkdirAll(filepath.Dir(blocked), 0o750))
	require.NoError(t, os.WriteFile(blocked, nil, 0o600)) // no directory can be made there

	job, refused := agent.JobOf(executions, follower)

	require.NotNil(t, refused)
	require.Equal(t, "the part's files could not be placed", refused.Summary)
	require.Equal(t, &model.Unprepared{Stage: model.PreparationDirectory}, job.Unprepared)
}
