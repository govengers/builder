package execute_test

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/engine"
	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/runner/protocol"
)

// script plays a runner in a started container: it is handed the connection after the hello and
// the job, and the sandbox's cgroup to shape.
type script func(t *testing.T, runner *fakeRunner)

// fakeRuntime is a container runtime whose containers are scripted runners.
type fakeRuntime struct {
	t        *testing.T
	cgroups  execute.Cgroups
	script   script
	executor func() *execute.Executor

	mutex   sync.Mutex
	specs   []engine.ContainerSpec
	removed []string
	killed  bool
	lost    bool   // a kill's die event is dropped, as a daemon with a slow subscriber does
	driver  string // the cgroup driver, systemd if empty
	noScope bool   // a started container gets no cgroup where the agent looks
	state   engine.ContainerState

	failRemovals int  // the next container removals that fail
	loseCreate   bool // the container's create answers an error after it made the container
	gone         bool // an inspection finds no container
	networks     []string
	leftovers    []engine.ContainerSummary
	leftNetworks []engine.NetworkSummary
	removedNets  []string
}

func (r *fakeRuntime) CreateNetwork(_ context.Context, name string, _ map[string]string) error {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.networks = append(r.networks, name)
	return nil
}

func (r *fakeRuntime) RemoveNetwork(_ context.Context, name string) error {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.removedNets = append(r.removedNets, name)
	return nil
}

func (r *fakeRuntime) ListOwnContainers(context.Context) ([]engine.ContainerSummary, error) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	return r.leftovers, nil
}

func (r *fakeRuntime) ListOwnNetworks(context.Context) ([]engine.NetworkSummary, error) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	return r.leftNetworks, nil
}

func (r *fakeRuntime) CgroupDriver(context.Context) (driver, version string, err error) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	if r.driver == "" {
		return "systemd", "2", nil
	}
	return r.driver, "2", nil
}

func (r *fakeRuntime) CreateContainer(_ context.Context, spec engine.ContainerSpec) (string, error) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.specs = append(r.specs, spec)
	if r.loseCreate {
		return "", context.DeadlineExceeded // made, but its answer was lost
	}
	return "id-" + spec.Name, nil
}

func (r *fakeRuntime) StartContainer(_ context.Context, id string) error {
	r.mutex.Lock()
	spec := r.specs[len(r.specs)-1]
	r.mutex.Unlock()
	runner := &fakeRunner{t: r.t, id: id, scope: r.cgroups.Path(id), runtime: r}
	if !r.noScope {
		require.NoError(r.t, os.MkdirAll(runner.scope, 0o750))
		runner.setProcesses(1)
		runner.setKills(0)
	}
	var socket string
	for _, mount := range spec.Mounts {
		if mount.Target == "/run/builder" {
			socket = filepath.Join(mount.Source, "agent.sock")
		}
	}
	go func() {
		connection, err := (&net.Dialer{}).DialContext(r.t.Context(), "unix", socket)
		if err != nil {
			return
		}
		runner.connection = connection
		runner.send(protocol.Hello{Version: protocol.Version, PID: 1})
		frame, err := protocol.ReadFrame(connection)
		if err != nil || frame.Type != protocol.TypeJob {
			return
		}
		r.script(r.t, runner)
	}()
	return nil
}

func (r *fakeRuntime) KillContainer(_ context.Context, id string) error {
	r.mutex.Lock()
	r.killed = true
	r.state.FinishedAt = time.Now()
	lost := r.lost
	r.mutex.Unlock()
	if !lost {
		go r.executor().ContainerDied(id)
	}
	return nil
}

func (r *fakeRuntime) RemoveContainer(ctx context.Context, id string) error {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if r.failRemovals > 0 {
		r.failRemovals--
		return errors.New("the daemon is busy")
	}
	r.removed = append(r.removed, id)
	return nil
}

func (r *fakeRuntime) InspectContainer(context.Context, string) (engine.ContainerState, error) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	if r.gone {
		return engine.ContainerState{}, engine.ErrNotFound
	}
	return r.state, nil
}

// fakeRunner is one scripted runner.
type fakeRunner struct {
	t          *testing.T
	id         string
	scope      string
	runtime    *fakeRuntime
	connection net.Conn
}

func (f *fakeRunner) send(message protocol.Message) {
	frame, err := protocol.Encode(message)
	require.NoError(f.t, err)
	_ = protocol.WriteFrame(f.connection, frame)
}

// read waits for the agent's next frame of that type.
func (f *fakeRunner) read(frameType protocol.Type) (protocol.Message, bool) {
	for {
		frame, err := protocol.ReadFrame(f.connection)
		if err != nil {
			return nil, false
		}
		if frame.Type == frameType {
			message, err := protocol.DecodeFromAgent(frame)
			require.NoError(f.t, err)
			return message, true
		}
	}
}

// echo answers the agent's probe.
func (f *fakeRunner) echo() {
	if probe, ok := f.read(protocol.TypeProbe); ok {
		f.send(protocol.Echo{Nonce: probe.(protocol.Probe).Nonce})
	}
}

func (f *fakeRunner) setProcesses(count int) {
	data := ""
	for range count {
		data += "0\n"
	}
	require.NoError(f.t, os.WriteFile(filepath.Join(f.scope, "cgroup.procs"), []byte(data), 0o600))
}

func (f *fakeRunner) setKills(kills int) {
	require.NoError(f.t, os.WriteFile(filepath.Join(f.scope, "memory.events"), []byte("oom 0\noom_kill "+strconv.Itoa(kills)+"\n"), 0o600))
}

func (f *fakeRunner) exited(status int) { f.send(protocol.Exited{Status: status, At: time.Now()}) }

func (f *fakeRunner) started() { f.send(protocol.Started{PID: 2, At: time.Now()}) }

// executes runs one assignment through a fake runtime playing the script.
func executes(t *testing.T, timeout time.Duration, play script) (execute.Result, *fakeRuntime, []byte) {
	t.Helper()
	return executesOn(t, timeout, play, func(*fakeRuntime) {})
}

// executesOn is executes with the fake runtime shaped first.
func executesOn(t *testing.T, timeout time.Duration, play script, shape func(*fakeRuntime)) (execute.Result, *fakeRuntime, []byte) {
	t.Helper()
	run := unreleased(t, timeout, play, shape)
	require.NoError(t, run.result.Release(t.Context())) // after the verdict was saved and sent, as the agent does
	return run.result, run.runtime, run.output()
}

// execution is an executed assignment not released yet.
type execution struct {
	result   execute.Result
	runtime  *fakeRuntime
	executor *execute.Executor
	data     string
	sandbox  uuid.UUID
	mutex    *sync.Mutex
	written  *[]byte
}

func (e execution) output() []byte {
	e.mutex.Lock()
	defer e.mutex.Unlock()
	return *e.written
}

// unreleased runs one assignment through a fake runtime shaped first and playing the script.
func unreleased(t *testing.T, timeout time.Duration, play script, shape func(*fakeRuntime)) execution {
	t.Helper()
	data := shortDirectory(t)
	runtime := &fakeRuntime{t: t, cgroups: execute.Cgroups{Root: filepath.Join(data, "cgroup")}, script: play}
	shape(runtime)
	var output []byte
	var outputMutex sync.Mutex
	executor, err := execute.New(execute.Shortened(execute.Options{
		DataDirectory: data, Instance: "instance-1", RunnerBinary: filepath.Join(data, "agent", "bin", "builder-1"), Runtime: runtime,
		Cgroups:  runtime.cgroups,
		Checkout: func(context.Context, execute.Assignment, string) error { return nil },
		Output: func(_ uuid.UUID, data []byte) {
			outputMutex.Lock()
			defer outputMutex.Unlock()
			output = append(output, data...)
		},
	}, time.Second, time.Millisecond))
	require.NoError(t, err)
	runtime.executor = func() *execute.Executor { return executor }
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	sandbox := uuid.New()
	result := executor.Execute(ctx, execute.Assignment{
		Run: uuid.New(), Fence: 1, Project: uuid.New(), Sandbox: sandbox, Image: "sha256:abc", Command: []string{"just", "check"},
		Timeout: timeout, Limits: execute.Limits{CPUs: 2, Memory: 1 << 30, Processes: 512},
	})
	return execution{result: result, runtime: runtime, executor: executor, data: data, sandbox: sandbox, mutex: &outputMutex, written: &output}
}

// A command that exits 0 with one process left and an echo after the reads is green, its output
// relayed in order, its sandbox made as B90 says and removed.
func TestAnExecutionThatExitsZeroIsGreen(t *testing.T) {
	t.Parallel()
	result, runtime, output := executes(t, time.Minute, func(_ *testing.T, runner *fakeRunner) {
		runner.started()
		runner.send(protocol.Output("hello "))
		runner.send(protocol.Output("world"))
		runner.exited(0)
		runner.echo()
	})
	require.Equal(t, model.VerdictGreen, result.Outcome.Verdict)
	require.False(t, result.Stages.Started.IsZero())
	require.False(t, result.Stages.Exited.IsZero())
	require.False(t, result.Stages.Claimed.After(result.Stages.Collected))
	require.Equal(t, "hello world", string(output))
	require.Equal(t, int64(len("hello world")), result.LogBytes)
	require.Equal(t, "sha256:abc", result.Digest, "the image that ran")
	spec := runtime.specs[0]
	require.Equal(t, "sha256:abc", spec.Image, "the image's id, never its reference")
	require.Equal(t, "1000:1000", spec.User)
	require.Equal(t, []string{"/opt/builder/builder", "runner"}, spec.Entrypoint)
	require.Equal(t, "instance-1", spec.Labels["builder.agent"])
	require.Contains(t, spec.Env, "GOCACHE=/cache/go-build")
	require.Len(t, runtime.removed, 1)
	require.False(t, runtime.killed, "the fast path kills nothing")
}

// A command that exits non-zero is red; one whose cgroup counted a memory kill is errored
// whatever its status (B88).
func TestAnExecutionsStatusAndMemoryDecide(t *testing.T) {
	t.Parallel()
	red, _, _ := executes(t, time.Minute, func(_ *testing.T, runner *fakeRunner) {
		runner.started()
		runner.exited(2)
		runner.echo()
	})
	require.Equal(t, model.VerdictRed, red.Outcome.Verdict)
	require.Equal(t, 2, *red.Outcome.ExitCode)

	killed, _, _ := executes(t, time.Minute, func(_ *testing.T, runner *fakeRunner) {
		runner.started()
		runner.setKills(1)
		runner.exited(0)
		runner.echo()
	})
	require.Equal(t, model.VerdictErrored, killed.Outcome.Verdict)
	require.Equal(t, execute.SummaryKilledForMemory, killed.Outcome.Summary)
}

// A command past its timeout is stopped and red "timed out" once it exited (B88).
func TestAnExecutionPastItsTimeoutIsStoppedAndRed(t *testing.T) {
	t.Parallel()
	result, _, _ := executes(t, 100*time.Millisecond, func(_ *testing.T, runner *fakeRunner) {
		runner.started()
		if _, ok := runner.read(protocol.TypeStop); ok {
			runner.exited(143)
			runner.echo()
		}
	})
	require.Equal(t, model.VerdictRed, result.Outcome.Verdict)
	require.Equal(t, "timed out after 0 s", result.Outcome.Summary)
}

// A command that did not start, and a runner that ended before `exited`, are errored; a runner
// whose container the kernel killed for memory says so (B88).
func TestAnExecutionWhoseRunnerFailedOrEndedIsErrored(t *testing.T) {
	t.Parallel()
	failed, _, _ := executes(t, time.Minute, func(_ *testing.T, runner *fakeRunner) {
		runner.send(protocol.Failed{Reason: "no such file"})
	})
	require.Equal(t, "the command did not start: no such file", failed.Outcome.Summary)

	ended, _, _ := executes(t, time.Minute, func(_ *testing.T, runner *fakeRunner) {
		runner.started()
		_ = runner.connection.Close()
	})
	require.Equal(t, execute.SummaryRunnerEnded, ended.Outcome.Summary)

	oom, _, _ := executes(t, time.Minute, func(_ *testing.T, runner *fakeRunner) {
		runner.started()
		runner.runtime.mutex.Lock()
		runner.runtime.state = engine.ContainerState{OOMKilled: true}
		runner.runtime.mutex.Unlock()
		_ = runner.connection.Close()
	})
	require.Equal(t, execute.SummaryKilledForMemory, oom.Outcome.Summary)

	event, _, _ := executes(t, time.Minute, func(_ *testing.T, runner *fakeRunner) {
		runner.started()
		runner.runtime.executor().ContainerOOM(runner.id) // the runtime's oom event, OOMKilled unset
		_ = runner.connection.Close()
	})
	require.Equal(t, execute.SummaryKilledForMemory, event.Outcome.Summary)
}

// Another process left in the cgroup after `exited` takes the slow path: the container is killed
// and the status stands by its memory evidence (B88).
func TestAnExecutionWithAProcessLeftTakesTheSlowPath(t *testing.T) {
	t.Parallel()
	result, runtime, _ := executes(t, time.Minute, func(_ *testing.T, runner *fakeRunner) {
		runner.started()
		runner.setProcesses(2)
		runner.exited(0)
		runner.echo()
	})
	require.True(t, runtime.killed)
	require.Equal(t, model.VerdictGreen, result.Outcome.Verdict)
}

// A die event the daemon dropped is found by the resync after the stream opened again: the slow
// path ends with the runtime's word, not after its bound (B88).
func TestAResyncFindsADroppedDieEvent(t *testing.T) {
	t.Parallel()
	began := time.Now()
	result, runtime, _ := executesOn(t, time.Minute, func(t *testing.T, runner *fakeRunner) {
		runner.started()
		runner.setProcesses(2)
		runner.exited(0) // two processes: no probe, the slow path
		require.Eventually(t, func() bool {
			runner.runtime.mutex.Lock()
			defer runner.runtime.mutex.Unlock()
			return runner.runtime.killed
		}, 5*time.Second, 5*time.Millisecond)
		runner.runtime.mutex.Lock()
		runner.runtime.state.OOMKilled = true
		runner.runtime.mutex.Unlock()
		runner.runtime.executor().Resync(t.Context())
	}, func(runtime *fakeRuntime) { runtime.lost = true })
	require.True(t, runtime.killed)
	require.Equal(t, execute.SummaryKilledForMemory, result.Outcome.Summary)
	require.Less(t, time.Since(began), 10*time.Second, "the resync, not the 30 s bound, ended the wait")
}

// A container created and not started yet has not ended: a resync then hands it no end.
func TestAResyncSkipsAContainerNotStarted(t *testing.T) {
	t.Parallel()
	result, _, _ := executes(t, time.Minute, func(_ *testing.T, runner *fakeRunner) {
		runner.runtime.executor().Resync(runner.runtime.t.Context()) // its state has no end time
		runner.started()
		runner.exited(0)
		runner.echo()
	})
	require.Equal(t, model.VerdictGreen, result.Outcome.Verdict)
}

// greenScript is a command that exits 0 on the fast path.
func greenScript(_ *testing.T, runner *fakeRunner) {
	runner.started()
	runner.exited(0)
	runner.echo()
}

// A release removes the container, the network and the sandbox's directory, also on the stopping
// agent's cancelled context (B86, B90).
func TestAReleaseRemovesTheWholeSandbox(t *testing.T) {
	t.Parallel()
	run := unreleased(t, time.Minute, greenScript, func(*fakeRuntime) {})
	directory := filepath.Join(run.data, "agent", "sandboxes", run.sandbox.String())
	require.DirExists(t, directory)
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	require.NoError(t, run.result.Release(cancelled))
	require.NoDirExists(t, directory)
	require.Len(t, run.runtime.removed, 1)
	require.Equal(t, run.runtime.networks, run.runtime.removedNets)
	require.NoError(t, run.result.Release(t.Context()), "a second release finds nothing left")
	require.Len(t, run.runtime.removed, 1)
}

// A removal that keeps failing makes the release answer its error with the sandbox still
// recorded; the next release removes it (B86: the slot stays occupied until then).
func TestAFailedReleaseKeepsTheSandboxForTheNext(t *testing.T) {
	t.Parallel()
	run := unreleased(t, time.Minute, greenScript, func(*fakeRuntime) {})
	run.runtime.mutex.Lock()
	run.runtime.failRemovals = 3
	run.runtime.mutex.Unlock()
	require.ErrorContains(t, run.result.Release(t.Context()), "the daemon is busy")
	directory := filepath.Join(run.data, "agent", "sandboxes", run.sandbox.String())
	require.DirExists(t, directory, "nothing goes before its container")
	require.Empty(t, run.runtime.removedNets)
	require.NoError(t, run.result.Release(t.Context()))
	require.NoDirExists(t, directory)
	require.Len(t, run.runtime.removed, 1)
}

// A container whose create answered an error after the daemon made it is removed by its name
// (B90).
func TestALostCreateIsRemovedByName(t *testing.T) {
	t.Parallel()
	result, runtime, _ := executesOn(t, time.Minute, greenScript, func(runtime *fakeRuntime) { runtime.loseCreate = true })
	require.Equal(t, model.VerdictErrored, result.Outcome.Verdict)
	require.Equal(t, []string{runtime.specs[0].Name}, runtime.removed)
}

// The runtime's oom event decides on the fast path too: a zero counter and an echo do not make
// the run green (B88).
func TestAnOOMEventDecidesOnTheFastPath(t *testing.T) {
	t.Parallel()
	result, runtime, _ := executes(t, time.Minute, func(_ *testing.T, runner *fakeRunner) {
		runner.started()
		runner.runtime.executor().ContainerOOM(runner.id)
		runner.exited(0)
		runner.echo()
	})
	require.False(t, runtime.killed, "the fast path")
	require.Equal(t, execute.SummaryKilledForMemory, result.Outcome.Summary)
}

// A container's end before `exited` ends the supervision, from a die event or from a resync that
// finds the container gone (B88).
func TestAContainersEndEndsTheSupervision(t *testing.T) {
	t.Parallel()
	died, _, _ := executes(t, time.Minute, func(_ *testing.T, runner *fakeRunner) {
		runner.started()
		runner.runtime.executor().ContainerDied(runner.id)
		runner.read(protocol.TypeStop) // the connection stays open until the release
	})
	require.Equal(t, execute.SummaryRunnerEnded, died.Outcome.Summary)

	gone, _, _ := executes(t, time.Minute, func(_ *testing.T, runner *fakeRunner) {
		runner.started()
		runner.runtime.mutex.Lock()
		runner.runtime.gone = true
		runner.runtime.mutex.Unlock()
		runner.runtime.executor().Resync(runner.runtime.t.Context())
		runner.read(protocol.TypeStop)
	})
	require.Equal(t, execute.SummaryRunnerEnded, gone.Outcome.Summary)
}

// A runner that answers the job with neither `started` nor `failed` in time is errored.
func TestARunnerThatNeverStartsIsErrored(t *testing.T) {
	t.Parallel()
	result, _, _ := executes(t, time.Minute, func(_ *testing.T, runner *fakeRunner) {
		runner.read(protocol.TypeStop) // holds the connection open until the release closes it
	})
	require.Equal(t, execute.SummaryNoStartReport, result.Outcome.Summary)
}

// The leftovers of an earlier agent are removed, what an execution holds is kept (B86).
func TestLeftoversAreRemoved(t *testing.T) {
	t.Parallel()
	data := shortDirectory(t)
	runtime := &fakeRuntime{
		t: t, cgroups: execute.Cgroups{Root: filepath.Join(data, "cgroup")},
		leftovers:    []engine.ContainerSummary{{ID: "old", Labels: map[string]string{"builder.sandbox": "s1"}}},
		leftNetworks: []engine.NetworkSummary{{ID: "n", Name: "builder-sandbox-s1", Labels: map[string]string{"builder.sandbox": "s1"}}},
	}
	left := filepath.Join(data, "agent", "sandboxes", "s1", "workspace")
	require.NoError(t, os.MkdirAll(left, 0o750))
	executor, err := execute.New(execute.Options{
		DataDirectory: data, Instance: "instance-1", RunnerBinary: "builder", Runtime: runtime, Cgroups: runtime.cgroups,
		Checkout: func(context.Context, execute.Assignment, string) error { return nil },
	})
	require.NoError(t, err)
	require.NoError(t, executor.RemoveLeftovers(t.Context()))
	require.Equal(t, []string{"old"}, runtime.removed)
	require.Equal(t, []string{"builder-sandbox-s1"}, runtime.removedNets)
	require.NoDirExists(t, filepath.Join(data, "agent", "sandboxes", "s1"))
}

// A cancelled context ends the execution at once, "the agent stopped"; the release that follows
// kills and removes the sandbox (B86).
func TestACancelledExecutionEndsAtOnce(t *testing.T) {
	t.Parallel()
	data := shortDirectory(t)
	runtime := &fakeRuntime{t: t, cgroups: execute.Cgroups{Root: filepath.Join(data, "cgroup")}}
	started := make(chan struct{})
	runtime.script = func(_ *testing.T, runner *fakeRunner) {
		runner.started()
		close(started)
		runner.read(protocol.TypeStop) // the command runs on until the release closes the connection
	}
	executor, err := execute.New(execute.Options{
		DataDirectory: data, Instance: "instance-1", RunnerBinary: "builder", Runtime: runtime, Cgroups: runtime.cgroups,
		Checkout: func(context.Context, execute.Assignment, string) error { return nil },
	})
	require.NoError(t, err)
	runtime.executor = func() *execute.Executor { return executor }
	ctx, cancel := context.WithCancel(t.Context())
	go func() {
		<-started
		cancel()
	}()
	began := time.Now()
	result := executor.Execute(ctx, execute.Assignment{
		Run: uuid.New(), Fence: 1, Project: uuid.New(), Sandbox: uuid.New(), Image: "sha256:abc", Command: []string{"sleep", "300"},
		Timeout: time.Hour, Limits: execute.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64},
	})
	require.Less(t, time.Since(began), 5*time.Second)
	require.Equal(t, execute.SummaryAgentStopped, result.Outcome.Summary)
	require.NoError(t, result.Release(ctx), "the release removes on its own context")
	require.Len(t, runtime.removed, 1)
}
