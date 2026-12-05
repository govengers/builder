package execute_test

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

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
	specs   []execute.ContainerSpec
	removed []string
	killed  bool
	state   execute.ContainerState
}

func (r *fakeRuntime) CreateNetwork(context.Context, string, map[string]string) error { return nil }
func (r *fakeRuntime) RemoveNetwork(context.Context, string) error                    { return nil }

func (r *fakeRuntime) CreateContainer(_ context.Context, spec execute.ContainerSpec) (string, error) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.specs = append(r.specs, spec)
	return "id-" + spec.Name, nil
}

func (r *fakeRuntime) StartContainer(_ context.Context, id string) error {
	r.mutex.Lock()
	spec := r.specs[len(r.specs)-1]
	r.mutex.Unlock()
	scope := r.cgroups.Path(id)
	require.NoError(r.t, os.MkdirAll(scope, 0o750))
	runner := &fakeRunner{t: r.t, id: id, scope: scope, runtime: r}
	runner.setProcesses(1)
	runner.setKills(0)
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
	r.mutex.Unlock()
	go r.executor().ContainerDied(id, execute.Died{})
	return nil
}

func (r *fakeRuntime) RemoveContainer(_ context.Context, id string) error {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.removed = append(r.removed, id)
	return nil
}

func (r *fakeRuntime) InspectContainer(context.Context, string) (execute.ContainerState, error) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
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
	data := shortDirectory(t)
	runtime := &fakeRuntime{t: t, cgroups: execute.Cgroups{Root: filepath.Join(data, "cgroup")}, script: play}
	var output []byte
	var outputMutex sync.Mutex
	executor, err := execute.New(execute.Options{
		DataDirectory: data, Instance: "instance-1", RunnerBinary: filepath.Join(data, "agent", "bin", "builder-1"), Runtime: runtime,
		Cgroups: runtime.cgroups, Caches: []string{"go-build"},
		Checkout: func(context.Context, execute.Assignment, string) error { return nil },
		Output: func(_ uuid.UUID, data []byte) {
			outputMutex.Lock()
			defer outputMutex.Unlock()
			output = append(output, data...)
		},
	})
	require.NoError(t, err)
	runtime.executor = func() *execute.Executor { return executor }
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	result := executor.Execute(ctx, execute.Assignment{
		Run: uuid.New(), Fence: 1, Project: uuid.New(), Sandbox: uuid.New(), Image: "sha256:abc", Command: []string{"just", "check"},
		Timeout: timeout, Limits: execute.Limits{CPUs: 2, Memory: 1 << 30, Processes: 512},
	})
	result.Release(ctx) // after the verdict was saved and sent, as the agent does
	outputMutex.Lock()
	defer outputMutex.Unlock()
	return result, runtime, output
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
		runner.runtime.state = execute.ContainerState{OOMKilled: true}
		runner.runtime.mutex.Unlock()
		_ = runner.connection.Close()
	})
	require.Equal(t, execute.SummaryKilledForMemory, oom.Outcome.Summary)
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
