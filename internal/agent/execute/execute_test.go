package execute_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/containers"
	"github.com/govengers/builder/internal/agent/execute"
	agentprotocol "github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/datadir"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/runlog"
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
	specs   []containers.ContainerSpec
	removed []string
	killed  bool
	lost    bool              // a kill's die event is dropped, as a daemon with a slow subscriber does
	driver  string            // the cgroup driver, systemd if empty
	noScope bool              // a started container gets no cgroup where the agent looks
	atStart map[string]string // files of the started container's cgroup
	state   containers.ContainerState

	image    string                                // the assignment's image reference, reference if empty
	digests  map[string]string                     // an image reference's id, imageID for any other
	job      protocol.Job                          // the job frame the runner received
	shapeJob func(*execute.Assignment)             // shapes the assignment before it executes, if set
	run      uuid.UUID                             // the assignment's run
	sync     func(file *os.File) error             // the log's file sync, the file's own when nil
	head     int                                   // the log's live head (B71), runlog's when 0
	tail     int                                   // the log's kept tail (B71), runlog's when 0
	lookups  []string                              // the references Digest was asked
	started  atomic.Pointer[time.Time]             // what the started callback was told
	checkErr error                                 // what the checkout answers
	netErr   error                                 // what the network's creation answers
	options  func(execute.Options) execute.Options // shapes the executor's options last, if set

	failKills    int           // the next kills that fail
	kills        int           // the kills asked for
	starts       int           // the container starts asked for
	runsUntil    bool          // the container runs until a kill succeeds, as inspected
	killGate     chan struct{} // a successful kill waits for it, at most 5 s
	failRemovals int           // the next container removals that fail
	startErr     error         // what the container's start answers, nothing of it running
	startTakes   time.Duration // how long the container's start takes
	createTakes  time.Duration // how long the container's create takes
	netTakes     time.Duration // how long the network's create takes
	beforeStart  func(containers.ContainerSpec)
	loseCreate   bool // the container's create answers an error after it made the container
	gone         bool // an inspection finds no container
	networks     []string
	leftovers    []containers.ContainerSummary
	leftNetworks []containers.NetworkSummary
	removedNets  []string
	removalTakes time.Duration // what each container removal takes
}

func (r *fakeRuntime) Digest(_ context.Context, image string) (string, error) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.lookups = append(r.lookups, image)
	if image == missingImage {
		return "", model.ErrImageMissing
	}
	if digest, found := r.digests[image]; found {
		return digest, nil
	}
	return imageID, nil
}

func (r *fakeRuntime) checkout(context.Context, execute.Assignment, string) error {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	return r.checkErr
}

func (r *fakeRuntime) CreateNetwork(_ context.Context, name string, _ map[string]string) error {
	time.Sleep(r.netTakes)
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.networks = append(r.networks, name)
	return r.netErr
}

func (r *fakeRuntime) RemoveNetwork(_ context.Context, name string) error {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.removedNets = append(r.removedNets, name)
	return nil
}

func (r *fakeRuntime) ListOwnContainers(context.Context) ([]containers.ContainerSummary, error) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	return r.leftovers, nil
}

func (r *fakeRuntime) ListOwnNetworks(context.Context) ([]containers.NetworkSummary, error) {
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

func (r *fakeRuntime) CreateContainer(_ context.Context, spec containers.ContainerSpec) (string, error) {
	time.Sleep(r.createTakes)
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.specs = append(r.specs, spec)
	// a directory that is missing here the kubelet makes itself, as root's, which the agent cannot
	// remove again (B178)
	for _, mount := range append(slices.Clone(spec.Mounts), spec.Home) {
		if filepath.IsAbs(mount.Source) && mount.Target != "/opt/builder/builder" { // the program is a file
			assert.DirExists(r.t, mount.Source, "mounted at %s", mount.Target)
		}
	}
	if r.loseCreate {
		return "", context.DeadlineExceeded // made, but its answer was lost
	}
	return "id-" + spec.Name, nil
}

func (r *fakeRuntime) StartContainer(_ context.Context, id string) error {
	r.mutex.Lock()
	r.starts++
	spec, startErr, takes := r.specs[len(r.specs)-1], r.startErr, r.startTakes
	r.mutex.Unlock()
	if r.beforeStart != nil {
		r.beforeStart(spec)
	}
	time.Sleep(takes)
	if startErr != nil {
		return startErr
	}
	runner := &fakeRunner{t: r.t, id: id, scope: r.cgroups.Path(id), runtime: r}
	if !r.noScope {
		require.NoError(r.t, os.MkdirAll(runner.scope, 0o750))
		runner.setProcesses(1)
		runner.setKills(0)
		writeCgroup(r.t, runner.scope, r.atStart)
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
		if job, err := protocol.DecodeFromAgent(frame); err == nil {
			r.mutex.Lock()
			r.job = job.(protocol.Job)
			r.mutex.Unlock()
		}
		r.script(r.t, runner)
	}()
	return nil
}

func (r *fakeRuntime) KillContainer(_ context.Context, id string) error {
	r.mutex.Lock()
	r.kills++
	if r.failKills > 0 {
		r.failKills--
		r.mutex.Unlock()
		return errors.New("the daemon does not answer")
	}
	if gate := r.killGate; gate != nil { // the kill succeeds only once the gate opened, or 5 s on
		r.mutex.Unlock()
		select {
		case <-gate:
		case <-time.After(5 * time.Second):
		}
		r.mutex.Lock()
	}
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
	time.Sleep(r.removalTakes)
	if r.failRemovals > 0 {
		r.failRemovals--
		return errors.New("the daemon is busy")
	}
	r.removed = append(r.removed, id)
	return nil
}

func (r *fakeRuntime) InspectContainer(context.Context, string) (containers.ContainerState, error) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	if r.gone {
		return containers.ContainerState{}, containers.ErrNotFound
	}
	state := r.state
	if r.runsUntil {
		state.Running = !r.killed
	}
	return state, nil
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

func (f *fakeRunner) exited(status int) {
	f.send(protocol.Exited{Status: status, At: time.Now(), Evidence: unread})
}

func (f *fakeRunner) started() { f.send(protocol.Started{PID: 2, At: time.Now()}) }

// executes runs one assignment through a fake runtime playing the script.
func executes(t *testing.T, timeout time.Duration, play script) (execute.Result, *fakeRuntime, []byte) {
	t.Helper()
	return executesOn(t, timeout, play, func(*fakeRuntime) {})
}

// roomyDisks answers that every volume has room to spare. The real one is the /tmp of the sandbox the
// tests run in, which the whole check writes to at once: short of room for a moment, it turns a red
// command errored (B179). A test about a full disk sets its own look in the runtime's options.
func roomyDisks(string) (datadir.Space, error) { return roomy, nil }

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
	run      uuid.UUID
	sandbox  uuid.UUID
}

// output is the run's log file as the execution left it.
func (e execution) output() []byte {
	return readLog(e.data, e.run)
}

// readLog reads a run's log in the agent's directory.
func readLog(data string, run uuid.UUID) []byte {
	output, _ := os.ReadFile(filepath.Join(data, "agent", "runs", run.String(), "log")) //nolint:gosec // G304: the test's own directory
	return output
}

// logsOf is the agent's logs below the data directory, as cmd/builder makes them.
func logsOf(t *testing.T, data string) *runlog.Logs {
	t.Helper()
	return boundedLogs(t, data, 0, 0, nil)
}

// boundedLogs is logsOf with the bounds of B71 set, runlog's own where 0, and the file's sync.
func boundedLogs(t *testing.T, data string, head, tail int, sync func(file *os.File) error) *runlog.Logs {
	t.Helper()
	logs, err := runlog.New(&runlog.Options{DataDirectory: filepath.Join(data, "agent"), Head: head, Tail: tail, Sync: sync})
	require.NoError(t, err)
	return logs
}

// reference is the image's reference an assignment names; the fake runtime's id of it is imageID.
const (
	reference    = "example.com/sandbox:1"
	imageID      = "sha256:abc"
	missingImage = "example.com/missing:1"
)

// unreleased runs one assignment through a fake runtime shaped first and playing the script.
func unreleased(t *testing.T, timeout time.Duration, play script, shape func(*fakeRuntime)) execution {
	t.Helper()
	data := shortDirectory(t)
	runtime := &fakeRuntime{t: t, cgroups: execute.Cgroups{Root: filepath.Join(data, "cgroup")}, script: play}
	shape(runtime)
	options := execute.Shortened(execute.Options{
		DataDirectory: data, Shutdown: context.Background(), Instance: "instance-1", RunnerBinary: filepath.Join(data, "agent", "bin", "builder-1"), Runtime: runtime,
		Cgroups: runtime.cgroups, Logs: boundedLogs(t, data, runtime.head, runtime.tail, runtime.sync), Checkout: runtime.checkout,
	}, time.Second, time.Millisecond)
	options = execute.WithSpace(options, roomyDisks, time.Second)
	if runtime.options != nil {
		options = runtime.options(options)
	}
	executor, err := execute.New(options)
	require.NoError(t, err)
	runtime.executor = func() *execute.Executor { return executor }
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	sandbox, run := uuid.New(), uuid.New()
	runtime.run = run
	image := reference
	if runtime.image != "" {
		image = runtime.image
	}
	assignment := execute.Assignment{
		ID: run, Fence: 1, Project: uuid.New(), Sandbox: sandbox, Commit: "c0ffee", Tree: "7ee", Image: image, Command: []string{"just", "check"},
		Timeout: timeout, Limits: execute.Limits{CPUs: 2, Memory: 1 << 30, Processes: 512, Tmpfs: 256 << 20},
		Started: func(at time.Time) { runtime.started.Store(&at) },
	}
	if runtime.shapeJob != nil {
		runtime.shapeJob(&assignment)
	}
	result := executor.Execute(ctx, assignment)
	return execution{result: result, runtime: runtime, executor: executor, data: data, run: run, sandbox: sandbox}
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
	for name, stage := range map[string]*time.Duration{
		"claim": result.Stages.Claim, "image": result.Stages.Image, "network": result.Stages.Network, "checkout": result.Stages.Checkout,
		"container": result.Stages.Container, "events": result.Stages.Events, "handoff": result.Stages.Handoff,
		"command": result.Stages.Command, "collect": result.Stages.Collect,
	} {
		require.NotNil(t, stage, "stage %s measured", name)
	}
	require.NotNil(t, runtime.started.Load(), "the started callback was told")
	require.Equal(t, "hello world", string(output))
	require.Equal(t, int64(len("hello world")), result.LogBytes, "the log file's length")
	require.Equal(t, imageID, result.Digest, "the image that ran")
	require.Equal(t, []string{reference}, runtime.lookups, "the reference looked up once")
	spec := runtime.specs[0]
	require.Equal(t, imageID, spec.Image, "the image's id, never its reference")
	require.Equal(t, "1000:1000", spec.User)
	require.Equal(t, []string{"/opt/builder/builder", "runner"}, spec.Entrypoint)
	require.Equal(t, "instance-1", spec.Labels["builder.agent"])
	require.Equal(t, []string{
		"HOME=/home/builder", "TZ=UTC", "CI=true", "GOCACHE=/cache/go-build", "GOMODCACHE=/cache/go-mod",
		"BUN_INSTALL_CACHE_DIR=/cache/bun", "GOLANGCI_LINT_CACHE=/cache/golangci-lint",
	}, spec.Env, "B90's environment, which the agent's runs' policy names (B74)")
	require.Equal(t, model.AgentSandboxUser, spec.User)
	require.Equal(t, model.AgentSandboxEntrypoint(), spec.Entrypoint)
	require.Equal(t, int64(256<<20), spec.Tmpfs, "the limits' tmpfs at /tmp (B90)")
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
	require.True(t, result.Outcome.TimedOut)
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
		runner.runtime.state = containers.ContainerState{OOMKilled: true}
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

// A release removes the container, the network and the sandbox's directory, also on a cancelled
// caller's context: only the agent's shutdown ends a removal (B86, B90).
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

// A container start over the bound is said with its length and its run, whether it ended well or
// not; a quick one is not. One that failed is not tried again, and its container is removed (B90).
func TestASlowContainerStartIsSaid(t *testing.T) {
	t.Parallel()
	for name, test := range map[string]struct {
		slow    time.Duration
		err     error
		verdict model.Verdict
		said    int
	}{
		"slow":            {time.Millisecond, nil, model.VerdictGreen, 1},
		"slow and failed": {time.Millisecond, context.DeadlineExceeded, model.VerdictErrored, 1},
		"quick":           {time.Hour, nil, model.VerdictGreen, 0},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var mutex sync.Mutex
			var said []map[string]any
			run := unreleased(t, time.Minute, greenScript, func(runtime *fakeRuntime) {
				runtime.startErr, runtime.startTakes = test.err, 2*time.Millisecond
				runtime.options = func(options execute.Options) execute.Options {
					options.Emitter = wideevent.EmitterFunc(func(event *wideevent.Event) {
						if fields := event.FieldsMap(); fields["name"] == "execute.slow_start" {
							mutex.Lock()
							defer mutex.Unlock()
							said = append(said, fields)
						}
					})
					return execute.WithSlowStart(options, test.slow)
				}
			})
			require.NoError(t, run.result.Release(t.Context()))
			require.Equal(t, test.verdict, run.result.Outcome.Verdict)
			require.Equal(t, 1, run.runtime.starts)
			require.Len(t, run.runtime.removed, 1)
			mutex.Lock()
			defer mutex.Unlock()
			require.Len(t, said, test.said)
			for _, fields := range said {
				require.Equal(t, map[string]any{"id": run.run.String()}, fields["assignment"])
				require.Equal(t, map[string]any{"id": run.sandbox.String()}, fields["sandbox"])
				require.Greater(t, fields["container"].(map[string]any)["start_seconds"], 0.0)
				require.Equal(t, map[bool]string{false: "success", true: "failure"}[test.err != nil], fields["outcome"])
			}
		})
	}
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

// A runner the kernel took with its job ends its connection before the runtime knows why its
// container ended: the verdict waits for that end and says memory (B88).
func TestARunnersEndBeforeItsContainersStillSaysMemory(t *testing.T) {
	t.Parallel()
	result, _, _ := executes(t, time.Minute, func(_ *testing.T, runner *fakeRunner) {
		runner.started()
		require.NoError(t, runner.connection.Close())
		time.Sleep(200 * time.Millisecond) // the runtime is behind the socket
		runner.runtime.mutex.Lock()
		runner.runtime.state.OOMKilled = true
		runner.runtime.mutex.Unlock()
		runner.runtime.executor().ContainerDied(runner.id)
	})
	require.Equal(t, execute.SummaryKilledForMemory, result.Outcome.Summary)
}

// A container's end before `exited` ends the supervision, from a die event or from a resync that
// finds the container gone (B88).
func TestAContainersEndEndsTheSupervision(t *testing.T) {
	t.Parallel()
	// Each waits the drain's bound out, its connection held open: side by side.
	for name, end := range map[string]func(runner *fakeRunner){
		"a die event": func(runner *fakeRunner) { runner.runtime.executor().ContainerDied(runner.id) },
		"a resync": func(runner *fakeRunner) {
			runner.runtime.mutex.Lock()
			runner.runtime.gone = true
			runner.runtime.mutex.Unlock()
			runner.runtime.executor().Resync(runner.runtime.t.Context())
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			result, _, _ := executes(t, time.Minute, func(_ *testing.T, runner *fakeRunner) {
				runner.started()
				end(runner)
				runner.read(protocol.TypeStop) // the connection stays open until the release
			})
			require.Equal(t, execute.SummaryRunnerEnded, result.Outcome.Summary)
		})
	}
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
		leftovers:    []containers.ContainerSummary{{ID: "old", Labels: map[string]string{"builder.sandbox": "s1"}}},
		leftNetworks: []containers.NetworkSummary{{Name: "builder-sandbox-s1", Labels: map[string]string{"builder.sandbox": "s1"}}},
	}
	left := filepath.Join(data, "agent", "sandboxes", "s1", "workspace")
	require.NoError(t, os.MkdirAll(left, 0o750))
	executor, err := execute.New(execute.Options{
		DataDirectory: data, Shutdown: context.Background(), Logs: logsOf(t, data), Instance: "instance-1", RunnerBinary: "builder", Runtime: runtime, Cgroups: runtime.cgroups,
		Checkout: func(context.Context, execute.Assignment, string) error { return nil },
	})
	require.NoError(t, err)
	require.NoError(t, executor.RemoveLeftovers(t.Context()))
	require.Equal(t, []string{"old"}, runtime.removed)
	require.Equal(t, []string{"builder-sandbox-s1"}, runtime.removedNets)
	require.NoDirExists(t, filepath.Join(data, "agent", "sandboxes", "s1"))
}

// A cancelled context ends the execution at once, "the agent stopped", its container killed before
// the log's durable close (B85's fence, B86's stop); the release that follows removes the sandbox
// on the agent's shutdown context, whatever the caller's (B86).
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
	killedBeforeSync := false
	sync := func(file *os.File) error {
		runtime.mutex.Lock()
		killedBeforeSync = runtime.killed
		runtime.mutex.Unlock()
		return file.Sync()
	}
	executor, err := execute.New(execute.Options{
		DataDirectory: data, Shutdown: context.Background(), Logs: boundedLogs(t, data, 0, 0, sync), Instance: "instance-1", RunnerBinary: "builder", Runtime: runtime,
		Cgroups: runtime.cgroups, Checkout: func(context.Context, execute.Assignment, string) error { return nil },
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
		ID: uuid.New(), Fence: 1, Project: uuid.New(), Sandbox: uuid.New(), Image: reference, Command: []string{"sleep", "300"},
		Timeout: time.Hour, Limits: execute.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64},
	})
	require.Less(t, time.Since(began), 30*time.Second, "at once, not the hour of its timeout (a loaded host takes seconds)")
	require.Equal(t, execute.SummaryAgentStopped, result.Outcome.Summary)
	require.True(t, killedBeforeSync, "the container was killed before the log's sync")
	require.NoError(t, result.Release(ctx), "the caller's end does not cut the removal")
	require.Len(t, runtime.removed, 1)
}

// An image the runtime lacks is errored as M1 names it, before anything is created; its reference
// is looked up once (B91).
func TestAMissingImageIsErroredBeforeAnythingIsCreated(t *testing.T) {
	t.Parallel()
	result, runtime, _ := executesOn(t, time.Minute, greenScript, func(runtime *fakeRuntime) { runtime.image = missingImage })
	require.Equal(t, model.VerdictErrored, result.Outcome.Verdict)
	require.Equal(t, "the image is missing: "+missingImage, result.Outcome.Summary)
	require.Empty(t, result.Digest)
	require.Empty(t, result.Outputs, "no outputs directory was laid out")
	require.Empty(t, runtime.specs, "no container")
	require.Empty(t, runtime.networks, "no network")
	require.NotNil(t, result.Stages.Image)
	require.Nil(t, result.Stages.Claim, "the claim did not end")
}

// An image the runtime reads as another id than the manifest's is refused before anything is
// created, Stale with the id read (B83); the manifest's own id runs, from that id.
func TestAnImageThatMovedIsRefusedBeforeAnythingIsCreated(t *testing.T) {
	t.Parallel()
	result, runtime, _ := executesOn(t, time.Minute, greenScript, func(runtime *fakeRuntime) {
		runtime.shapeJob = func(assignment *execute.Assignment) { assignment.Digest = "sha256:0ld" }
	})
	require.True(t, result.Stale)
	require.Equal(t, imageID, result.Digest)
	require.Equal(t, model.VerdictErrored, result.Outcome.Verdict)
	require.Equal(t, "the image moved: "+reference+" is "+imageID+", not sha256:0ld", result.Outcome.Summary)
	require.Empty(t, runtime.specs, "no container")
	require.Empty(t, runtime.networks, "no network")

	bound, runtime, _ := executesOn(t, time.Minute, greenScript, func(runtime *fakeRuntime) {
		runtime.shapeJob = func(assignment *execute.Assignment) { assignment.Digest = imageID }
	})
	require.False(t, bound.Stale)
	require.Equal(t, model.VerdictGreen, bound.Outcome.Verdict)
	require.Len(t, runtime.specs, 1)
	require.Equal(t, imageID, runtime.specs[0].Image, "the container comes from the id, never from the reference")
	require.Equal(t, reference, runtime.specs[0].Reference, "and says what the id was asked for")
}

// A checkout's error that names its summary errors the run with exactly that summary; any other
// gets the generic one (B92's errors through the Checkout seam).
func TestACheckoutErrorMayNameItsSummary(t *testing.T) {
	t.Parallel()
	own, _, _ := executesOn(t, time.Minute, greenScript, func(runtime *fakeRuntime) {
		runtime.checkErr = fmt.Errorf("apply: %w", &execute.SummaryError{Summary: "the tree cannot be written: a link to nothing", Err: errors.New("dangling")})
	})
	require.Equal(t, model.VerdictErrored, own.Outcome.Verdict)
	require.Equal(t, "the tree cannot be written: a link to nothing", own.Outcome.Summary)

	generic, runtime, _ := executesOn(t, time.Minute, greenScript, func(runtime *fakeRuntime) { runtime.checkErr = errors.New("the disk is full") })
	require.Equal(t, "the sandbox could not be prepared: check out the workspace: the disk is full", generic.Outcome.Summary)
	require.Len(t, runtime.removed, len(runtime.specs), "a container made beside the failed checkout is removed")
}

// Output past the log's bound is cut as B71 says: the file holds the head, the cut line and the
// tail, and the result's LogBytes is the file's length, which the executor also answers while
// the run writes (B86's hello).
func TestTheLogIsCutAndItsLengthIsTheFiles(t *testing.T) {
	t.Parallel()
	chunk := strings.Repeat("x", 100)
	var live atomic.Int64
	run := unreleased(t, time.Minute, func(_ *testing.T, runner *fakeRunner) {
		runner.started()
		runner.send(protocol.Output(chunk))
		require.Eventually(runner.t, func() bool {
			live.Store(runner.runtime.executor().LogBytes(runner.runtime.run))
			return live.Load() > 0
		}, 5*time.Second, time.Millisecond)
		for range 50 {
			runner.send(protocol.Output(chunk))
		}
		runner.exited(0)
		runner.echo()
	}, func(runtime *fakeRuntime) { runtime.head, runtime.tail = 1000, 500 })
	require.NoError(t, run.result.Release(t.Context()))
	written := run.output()
	require.Equal(t, int64(len(written)), run.result.LogBytes, "the file's length")
	require.Less(t, len(written), 51*len(chunk), "cut")
	require.Contains(t, string(written), "cut")
	require.True(t, strings.HasSuffix(string(written), strings.Repeat("x", 100)), "the tail kept")
	require.Equal(t, int64(len(chunk)), live.Load(), "the live length, without I/O")
	require.Zero(t, run.executor.LogBytes(run.run), "an ended run is no longer written")
}

// finished.stages is a flat object of milliseconds in B99's order, claim's inner stages beside
// it, a stage not reached left out (B86, B99).
func TestTheStagesAreAFlatObjectOfMilliseconds(t *testing.T) {
	t.Parallel()
	took := func(milliseconds int) *time.Duration {
		duration := time.Duration(milliseconds)*time.Millisecond + 400*time.Microsecond
		return &duration
	}
	stages := execute.Stages{
		Fetch: took(3), Claim: took(40), Image: took(19), Network: took(5), Checkout: took(9), Container: took(6), Events: took(0), Handoff: took(10), Command: took(1500),
	}
	require.JSONEq(t, `{"fetch":3,"claim":40,"image":19,"network":5,"checkout":9,"container":6,"events":0,"handoff":10,"command":1500}`, string(stages.JSON()))
	require.Equal(t, `{"fetch":3,"claim":40,"image":19,"network":5,"checkout":9,"container":6,"events":0,"handoff":10,"command":1500}`, string(stages.JSON()), "in B99's order")
	require.Equal(t, `{}`, string(execute.Stages{}.JSON()))
}

// A log that cannot be written, or not closed durably, errors a run that would have been green:
// the log is the original `finished` names the length of (B89).
func TestALogThatFailsErrorsTheRun(t *testing.T) {
	t.Parallel()
	written, _, _ := executesOn(t, time.Minute, outputScript, func(runtime *fakeRuntime) {
		runtime.options = func(options execute.Options) execute.Options {
			return execute.WithFailingLog(options, errors.New("the disk is full"), nil)
		}
	})
	require.Equal(t, model.VerdictErrored, written.Outcome.Verdict)
	require.Equal(t, "the run's log could not be written: the disk is full", written.Outcome.Summary)

	closed, _, _ := executesOn(t, time.Minute, outputScript, func(runtime *fakeRuntime) {
		runtime.options = func(options execute.Options) execute.Options {
			return execute.WithFailingLog(options, nil, errors.New("fsync failed"))
		}
	})
	require.Equal(t, model.VerdictErrored, closed.Outcome.Verdict)
	require.Equal(t, "the run's log could not be written: fsync failed", closed.Outcome.Summary)
	require.Zero(t, closed.LogBytes, "no byte was made durable: the outcome names none (B89)")
}

// The log's file is synced once, whole, before Execute answers the length it names; a sync that
// fails leaves the outcome naming no byte (B89).
func TestTheLogIsSyncedBeforeItsLengthIsNamed(t *testing.T) {
	t.Parallel()
	var synced []int64
	var mutex sync.Mutex
	run := unreleased(t, time.Minute, outputScript, func(runtime *fakeRuntime) {
		runtime.head, runtime.tail = 5, 4
		runtime.sync = func(file *os.File) error {
			information, err := file.Stat()
			if err != nil {
				return err
			}
			mutex.Lock()
			defer mutex.Unlock()
			synced = append(synced, information.Size())
			return file.Sync()
		}
	})
	mutex.Lock()
	require.Equal(t, []int64{run.result.LogBytes}, synced, "one sync of the whole log, head, cut line and tail, before Execute answered")
	mutex.Unlock()
	require.Equal(t, int64(len(run.output())), run.result.LogBytes)
	require.NoError(t, run.result.Release(t.Context()))

	failed := unreleased(t, time.Minute, outputScript, func(runtime *fakeRuntime) {
		runtime.sync = func(*os.File) error { return errors.New("fsync failed") }
	})
	require.Equal(t, model.VerdictErrored, failed.result.Outcome.Verdict)
	require.Contains(t, failed.result.Outcome.Summary, "fsync failed")
	require.Zero(t, failed.result.LogBytes, "the unsynced bytes are not promised")
	require.NoError(t, failed.result.Release(t.Context()))
}

// outputScript writes some output and exits 0 on the fast path.
func outputScript(_ *testing.T, runner *fakeRunner) {
	runner.started()
	runner.send(protocol.Output("some output"))
	runner.exited(0)
	runner.echo()
}

// A summary with its prefix stays within the bound Run.Finished takes, whatever the error's
// length: the bound applies to the whole line, a SummaryError's own summary included.
func TestASummaryWithItsPrefixStaysWithinTheBound(t *testing.T) {
	t.Parallel()
	long := strings.Repeat("e", 600)
	generic, _, _ := executesOn(t, time.Minute, greenScript, func(runtime *fakeRuntime) { runtime.checkErr = errors.New(long) })
	require.Equal(t, model.SummaryLine(generic.Outcome.Summary), generic.Outcome.Summary)
	require.Len(t, generic.Outcome.Summary, len(model.SummaryLine(long)), "cut at the bound with the prefix inside it")
	require.True(t, strings.HasPrefix(generic.Outcome.Summary, "the sandbox could not be prepared: check out the workspace: "))

	own, _, _ := executesOn(t, time.Minute, greenScript, func(runtime *fakeRuntime) {
		runtime.checkErr = &execute.SummaryError{Summary: "the tree cannot be written: " + long, Err: errors.New("x")}
	})
	require.Len(t, own.Outcome.Summary, len(model.SummaryLine(long)))

	written, _, _ := executesOn(t, time.Minute, outputScript, func(runtime *fakeRuntime) {
		runtime.options = func(options execute.Options) execute.Options {
			return execute.WithFailingLog(options, errors.New(long), nil)
		}
	})
	require.Len(t, written.Outcome.Summary, len(model.SummaryLine(long)))
}

// `started` that arrives only after the container's die event still reaches the callback, with
// the runner's own time of it (B87).
func TestStartedAfterADieEventIsTold(t *testing.T) {
	t.Parallel()
	acknowledged := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	taken := make(chan struct{})
	result, runtime, _ := executesOn(t, time.Minute, func(_ *testing.T, runner *fakeRunner) {
		runner.runtime.executor().ContainerDied(runner.id)
		<-taken // the supervision follows the die before `started` is sent
		runner.send(protocol.Started{PID: 2, At: acknowledged})
		runner.exited(0)
		runner.echo()
		runner.read(protocol.TypeStop)
	}, func(runtime *fakeRuntime) {
		runtime.options = func(options execute.Options) execute.Options {
			return execute.OnDiedTaken(options, func() { close(taken) })
		}
	})
	require.Equal(t, model.VerdictGreen, result.Outcome.Verdict, result.Outcome.Summary)
	told := runtime.started.Load()
	require.NotNil(t, told)
	require.True(t, acknowledged.Equal(*told), "the runner's own time")
}

// A log whose directory cannot be synced errors the run too. Not parallel: it replaces the
// package's directory sync.
func TestALogWhosePathCannotBeSyncedErrorsTheRun(t *testing.T) { //nolint:paralleltest // replaces a package variable
	original := *execute.SyncDirectory
	t.Cleanup(func() { *execute.SyncDirectory = original })
	*execute.SyncDirectory = func(directory string) error {
		if filepath.Base(filepath.Dir(directory)) == "runs" {
			return errors.New("the directory's sync failed")
		}
		return original(directory)
	}
	result, _, _ := executes(t, time.Minute, outputScript)
	require.Equal(t, model.VerdictErrored, result.Outcome.Verdict)
	require.Equal(t, "the run's log could not be written: the directory's sync failed", result.Outcome.Summary)
	require.Zero(t, result.LogBytes, "a log whose entry is not durable is no durable prefix")
}

// The executor counts the evidence of every run's end by kind, every kind at 0 from the start,
// and the runs it executes (B88).
func TestTheEvidenceIsCountedByKind(t *testing.T) {
	t.Parallel()
	registry := prometheus.NewRegistry()
	registered := func(runtime *fakeRuntime) {
		runtime.options = func(options execute.Options) execute.Options {
			options.Registerer, options.Namespace = registry, "builder"
			return options
		}
	}
	executesOn(t, time.Minute, greenScript, registered)
	value := func(kind string) float64 {
		families, err := registry.Gather()
		require.NoError(t, err)
		for _, family := range families {
			if family.GetName() != "builder_agent_evidence_total" {
				continue
			}
			for _, metric := range family.GetMetric() {
				if metric.GetLabel()[0].GetValue() == kind {
					return metric.GetCounter().GetValue()
				}
			}
		}
		return -1
	}
	require.InDelta(t, 1, value("fast"), 0)
	for _, kind := range []string{"slow", "events_lost", "memory_gone", "memory_missing", "no_report", "no_start", "stopped"} {
		require.InDelta(t, 0, value(kind), 0, "%s registered at 0", kind)
	}
	problems, err := testutil.GatherAndLint(registry)
	require.NoError(t, err)
	require.Empty(t, problems)
	require.InDelta(t, 0, testutil.ToFloat64(gaugeOf(t, registry, "builder_agent_runs_executing")), 0, "none executes after the run")
}

// gaugeOf is the registry's one gauge of that name.
func gaugeOf(t *testing.T, registry *prometheus.Registry, name string) prometheus.Gauge {
	t.Helper()
	families, err := registry.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() == name {
			gauge := prometheus.NewGauge(prometheus.GaugeOpts{Name: "copy"})
			gauge.Set(family.GetMetric()[0].GetGauge().GetValue())
			return gauge
		}
	}
	t.Fatalf("no gauge %s", name)
	return nil
}

// An execution's log starts empty: an earlier fence's log of the run that a crash left is not
// appended to, and LogBytes is the new log's alone (B89).
func TestAnExecutionsLogStartsEmpty(t *testing.T) {
	t.Parallel()
	data := shortDirectory(t)
	runtime := &fakeRuntime{t: t, cgroups: execute.Cgroups{Root: filepath.Join(data, "cgroup")}, script: outputScript}
	logs := logsOf(t, data)
	executor, err := execute.New(execute.Options{
		DataDirectory: data, Instance: "instance-1", RunnerBinary: "builder", Runtime: runtime, Cgroups: runtime.cgroups,
		Logs: logs, Checkout: runtime.checkout, Shutdown: context.Background(),
	})
	require.NoError(t, err)
	runtime.executor = func() *execute.Executor { return executor }
	run := uuid.New()
	require.NoError(t, os.MkdirAll(logs.Directory(run), 0o750))
	require.NoError(t, os.WriteFile(logs.Path(run), []byte("an earlier fence's log, left by a crash\n"), 0o600))
	result := executor.Execute(t.Context(), execute.Assignment{
		ID: run, Fence: 2, Project: uuid.New(), Sandbox: uuid.New(), Image: reference, Command: []string{"true"},
		Timeout: time.Minute, Limits: execute.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64},
	})
	require.NoError(t, result.Release(t.Context()))
	require.Equal(t, model.VerdictGreen, result.Outcome.Verdict, result.Outcome.Summary)
	require.Equal(t, "some output", string(readLog(data, run)))
	require.Equal(t, int64(len("some output")), result.LogBytes)
}

// The agent's shutdown ends a release's removals within its bound and leaves what is left recorded
// as a leftover, which the next start's RemoveLeftovers removes (B86, B91).
func TestAShutdownEndsARemovalAndTheNextStartTakesTheLeftover(t *testing.T) {
	t.Parallel()
	shutdown, shut := context.WithCancel(t.Context())
	run := unreleased(t, time.Minute, greenScript, func(runtime *fakeRuntime) {
		runtime.options = func(options execute.Options) execute.Options {
			options.Shutdown = shutdown
			return options
		}
	})
	shut()
	began := time.Now()
	require.Error(t, run.result.Release(t.Context()), "the shutdown ended the removal")
	require.Less(t, time.Since(began), 5*time.Second)
	require.Empty(t, run.runtime.removed, "the container is left")

	container := "id-builder-sandbox-" + run.sandbox.String()
	run.runtime.mutex.Lock()
	run.runtime.leftovers = []containers.ContainerSummary{{ID: container, Labels: map[string]string{"builder.sandbox": run.sandbox.String()}}}
	run.runtime.mutex.Unlock()
	next, err := execute.New(execute.Options{
		DataDirectory: run.data, Shutdown: context.Background(), Instance: "instance-1", RunnerBinary: "builder", Runtime: run.runtime, Cgroups: run.runtime.cgroups,
		Logs: logsOf(t, run.data), Checkout: func(context.Context, execute.Assignment, string) error { return nil },
	})
	require.NoError(t, err)
	require.NoError(t, next.RemoveLeftovers(t.Context()))
	require.Contains(t, run.runtime.removed, container, "the next start removed the leftover")
	require.NoDirExists(t, filepath.Join(run.data, "agent", "sandboxes", run.sandbox.String()))
}

// An executor without the agent's shutdown context is refused: production cannot forget the bound
// of its removals (B86).
func TestAnExecutorNeedsTheShutdownContext(t *testing.T) {
	t.Parallel()
	data := shortDirectory(t)
	_, err := execute.New(execute.Options{
		DataDirectory: data, Logs: logsOf(t, data), Instance: "instance-1", RunnerBinary: "builder", Runtime: &fakeRuntime{t: t},
		Cgroups: execute.Cgroups{Root: data}, Checkout: func(context.Context, execute.Assignment, string) error { return nil },
	})
	require.ErrorContains(t, err, "Shutdown")
}

// A stopped execution's runner loses its connection at once, so a live runner ends the job even
// while the runtime fails (B87); its container is killed again while a kill fails, until the
// runtime confirms its end, each failure said on a wide event, before the log's sync, which may
// stall (B85).
func TestAStoppedExecutionsKillIsRetriedUntilConfirmed(t *testing.T) {
	t.Parallel()
	data := shortDirectory(t)
	eof := make(chan struct{}) // the runner saw its connection end: only then may a kill succeed
	runtime := &fakeRuntime{t: t, cgroups: execute.Cgroups{Root: filepath.Join(data, "cgroup")}, failKills: 1, runsUntil: true, killGate: eof}
	started, closed := make(chan struct{}), make(chan bool, 1)
	runtime.script = func(_ *testing.T, runner *fakeRunner) {
		runner.started()
		close(started)
		runner.read(protocol.TypeRelease) // only the connection's end: the agent sends no release before the log's close
		runtime.mutex.Lock()
		closed <- runtime.killed // B87: a runner whose connection ends kills its sandbox's job
		runtime.mutex.Unlock()
		close(eof)
	}
	syncing, stalled := make(chan struct{}), make(chan struct{})
	var killsAtSync int
	var runningAtSync bool
	sync := func(file *os.File) error {
		runtime.mutex.Lock()
		killsAtSync, runningAtSync = runtime.kills, !runtime.killed
		runtime.mutex.Unlock()
		close(syncing)
		<-stalled // a log sync that hangs
		return file.Sync()
	}
	var failures atomic.Int32
	executor, err := execute.New(execute.Options{
		DataDirectory: data, Shutdown: context.Background(), Logs: boundedLogs(t, data, 0, 0, sync), Instance: "instance-1", RunnerBinary: "builder",
		Runtime: runtime, Cgroups: runtime.cgroups, Checkout: func(context.Context, execute.Assignment, string) error { return nil },
		Emitter: wideevent.EmitterFunc(func(event *wideevent.Event) {
			if event.FieldsMap()["name"] == "execute.kill" {
				failures.Add(1)
			}
		}),
	})
	require.NoError(t, err)
	runtime.executor = func() *execute.Executor { return executor }
	ctx, cancel := context.WithCancel(t.Context())
	go func() {
		<-started
		cancel()
	}()
	done := make(chan execute.Result, 1)
	go func() {
		done <- executor.Execute(ctx, execute.Assignment{
			ID: uuid.New(), Fence: 1, Project: uuid.New(), Sandbox: uuid.New(), Image: reference, Command: []string{"sleep", "300"},
			Timeout: time.Hour, Limits: execute.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64},
		})
	}()
	select {
	case <-syncing:
	case <-time.After(10 * time.Second):
		t.Fatal("the log's sync never came")
	}
	require.Equal(t, 2, killsAtSync, "the failed kill was tried again")
	require.False(t, runningAtSync, "the container stopped before the log's sync")
	require.Equal(t, int32(1), failures.Load(), "the failed kill was said")
	select {
	case killed := <-closed:
		require.False(t, killed, "the runner's connection closed before the kill was confirmed")
	case <-time.After(5 * time.Second):
		t.Fatal("the runner's connection stayed open while the kill was retried")
	}
	close(stalled)
	require.Equal(t, execute.SummaryAgentStopped, (<-done).Outcome.Summary)
}

// The start removes every run's log, and an assignment's results, that no kept outcome names and the
// state machine does not hold: an agent that ended between a pair's end and its relay's removal, or
// between its results' and its outcome's writes, left them (B89, B123). A kept outcome's log and
// results, a held run's log and an orphan's release file stay (B84).
func TestTheStartRemovesLogsNoOutcomeNames(t *testing.T) {
	t.Parallel()
	data := shortDirectory(t)
	kept, held, orphan, unsettled := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	for _, run := range []uuid.UUID{kept, held, orphan} {
		directory := execute.RunDirectory(filepath.Join(data, "agent"), run)
		require.NoError(t, os.MkdirAll(directory, 0o750))
		require.NoError(t, os.WriteFile(filepath.Join(directory, "log"), []byte("output\n"), 0o600))
	}
	require.NoError(t, execute.WriteOutcome(execute.RunDirectory(filepath.Join(data, "agent"), kept), agentprotocol.Held{Assignment: kept, Fence: 1}))
	for _, run := range []uuid.UUID{kept, unsettled} { // the kept outcome's results, and results whose outcome was never written
		results, _, err := agentprotocol.NewUnitResults(run, 1, json.RawMessage(`{"units":1}`))
		require.NoError(t, err)
		require.NoError(t, execute.WriteUnitResults(execute.RunDirectory(filepath.Join(data, "agent"), run), results))
	}
	runtime := &fakeRuntime{t: t, cgroups: execute.Cgroups{Root: filepath.Join(data, "cgroup")}}
	executor, err := execute.New(execute.Options{
		DataDirectory: data, Shutdown: context.Background(), Logs: logsOf(t, data), Instance: "instance-1", RunnerBinary: "builder",
		Runtime: runtime, Cgroups: runtime.cgroups, Checkout: func(context.Context, execute.Assignment, string) error { return nil },
	})
	require.NoError(t, err)
	orphanDirectory := execute.RunDirectory(filepath.Join(data, "agent"), orphan)
	require.NoError(t, execute.WriteReleased(orphanDirectory, agentprotocol.Released{Type: agentprotocol.TypeReleased, Assignment: orphan, Fence: 1}))
	require.NoError(t, executor.RemoveOrphanLogs(func(run uuid.UUID) bool { return run == held }))
	require.FileExists(t, filepath.Join(execute.RunDirectory(filepath.Join(data, "agent"), kept), "log"))
	require.FileExists(t, filepath.Join(execute.RunDirectory(filepath.Join(data, "agent"), held), "log"), "a held run's log stays")
	require.NoFileExists(t, filepath.Join(orphanDirectory, "log"))
	require.FileExists(t, filepath.Join(orphanDirectory, "released"), "the orphan's release file stays")
	require.FileExists(t, filepath.Join(execute.RunDirectory(filepath.Join(data, "agent"), kept), "units.json"), "a kept outcome's results stay")
	require.NoDirExists(t, execute.RunDirectory(filepath.Join(data, "agent"), unsettled), "results without an outcome go, and their directory with them")
}

// A preparation past the assignment's PrepareBy is errored: the agent's fetch and preparation share
// one budget before the command (B85, B92).
func TestAPreparationPastItsBudgetIsErrored(t *testing.T) {
	t.Parallel()
	data := shortDirectory(t)
	runtime := &fakeRuntime{t: t, cgroups: execute.Cgroups{Root: filepath.Join(data, "cgroup")}}
	executor, err := execute.New(execute.Options{
		DataDirectory: data, Shutdown: context.Background(), Logs: logsOf(t, data), Instance: "instance-1", RunnerBinary: "builder",
		Runtime: runtime, Cgroups: runtime.cgroups,
		Checkout: func(ctx context.Context, _ execute.Assignment, _ string) error { return ctx.Err() }, // the checkout keeps the deadline
	})
	require.NoError(t, err)
	runtime.executor = func() *execute.Executor { return executor }
	result := executor.Execute(t.Context(), execute.Assignment{
		ID: uuid.New(), Fence: 1, Project: uuid.New(), Sandbox: uuid.New(), Image: reference, Command: []string{"true"},
		Timeout: time.Minute, Limits: execute.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64}, PrepareBy: time.Now(),
	})
	require.Equal(t, model.VerdictErrored, result.Outcome.Verdict)
	require.Contains(t, result.Outcome.Summary, "the sandbox could not be prepared")
	require.NoError(t, result.Release(t.Context()))
}

// So is one whose container started in time and whose budget the line about its slow start used up:
// the command never runs (B90).
func TestAPreparationWhoseSlowStartUsedItsBudgetUpIsErrored(t *testing.T) {
	t.Parallel()
	budget := time.Now().Add(time.Second)
	result, runtime, _ := executesOn(t, time.Minute, greenScript, func(runtime *fakeRuntime) {
		runtime.startTakes = 200 * time.Millisecond // slow on a busy host too
		runtime.options = func(options execute.Options) execute.Options {
			options.Emitter = wideevent.EmitterFunc(func(*wideevent.Event) { time.Sleep(time.Until(budget)) })
			return execute.WithSlowStart(options, time.Millisecond)
		}
		runtime.shapeJob = func(assignment *execute.Assignment) { assignment.PrepareBy = budget }
	})
	require.Equal(t, model.VerdictErrored, result.Outcome.Verdict)
	require.Contains(t, result.Outcome.Summary, "the sandbox could not be prepared")
	require.Nil(t, runtime.started.Load(), "no command")
}

// The budget is judged by the clock: a context says that its deadline passed only once the deadline's
// timer has run, which a loaded host delays, and no command starts in that gap either.
func TestABudgetThatPassedBeforeItsTimerRanIsSpent(t *testing.T) {
	t.Parallel()
	data := shortDirectory(t)
	runtime := &fakeRuntime{t: t, cgroups: execute.Cgroups{Root: filepath.Join(data, "cgroup")}, script: greenScript, startTakes: 200 * time.Millisecond}
	executor, err := execute.New(execute.Options{
		DataDirectory: data, Shutdown: context.Background(), Logs: logsOf(t, data), Instance: "instance-1", RunnerBinary: "builder",
		Runtime: runtime, Cgroups: runtime.cgroups, Checkout: func(context.Context, execute.Assignment, string) error { return nil },
	})
	require.NoError(t, err)
	runtime.executor = func() *execute.Executor { return executor }
	result := executor.Execute(timerNotRun{Context: t.Context(), deadline: time.Now().Add(100 * time.Millisecond)}, execute.Assignment{
		ID: uuid.New(), Fence: 1, Project: uuid.New(), Sandbox: uuid.New(), Image: reference, Command: []string{"true"},
		Timeout: time.Minute, Limits: execute.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64},
	})
	require.Equal(t, model.VerdictErrored, result.Outcome.Verdict)
	require.Contains(t, result.Outcome.Summary, "the sandbox could not be prepared")
	require.Nil(t, runtime.started.Load(), "no command")
	require.NoError(t, result.Release(t.Context()))
}

// timerNotRun is a context with a deadline whose timer never runs: Err stays nil past it.
type timerNotRun struct {
	context.Context //nolint:containedctx // it is a context itself, around the one it wraps
	deadline        time.Time
}

func (c timerNotRun) Deadline() (time.Time, bool) { return c.deadline, true }

// logEvents records the executor's word of each pair's log.
type logEvents struct {
	mutex  sync.Mutex
	events []string
}

func (l *logEvents) Opened(run uuid.UUID, fence int64) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.events = append(l.events, "opened "+strconv.FormatInt(fence, 10))
}

func (l *logEvents) Ended(run uuid.UUID, fence int64, size int64) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.events = append(l.events, "ended "+strconv.FormatInt(fence, 10)+" "+strconv.FormatInt(size, 10))
}

// The executor tells the relay its pair's log: opened fresh, then ended at the length the outcome
// names (B89).
func TestTheExecutorTellsThePairsLog(t *testing.T) {
	t.Parallel()
	logged := &logEvents{}
	result, _, _ := executesOn(t, time.Minute, outputScript, func(runtime *fakeRuntime) {
		runtime.options = func(options execute.Options) execute.Options {
			options.Logged = logged
			return options
		}
	})
	logged.mutex.Lock()
	defer logged.mutex.Unlock()
	require.Equal(t, []string{"opened 1", "ended 1 " + strconv.FormatInt(result.LogBytes, 10)}, logged.events)
	require.Equal(t, int64(len("some output")), result.LogBytes)
}

// The job's directory and its environment travel in the job frame alone: a unit run's frozen Go
// environment never reaches the container's, which keeps B90's fixed list (B120, B130).
func TestTheJobsDirectoryAndEnvironmentAreTheJobFramesAlone(t *testing.T) {
	t.Parallel()
	frozen := []string{"GOENV=off", "GOTOOLCHAIN=local", "GOFLAGS=", "GOWORK=off"}
	_, runtime, _ := executesOn(t, time.Minute, greenScript, func(runtime *fakeRuntime) {
		runtime.shapeJob = func(assignment *execute.Assignment) {
			assignment.Environment, assignment.Directory = frozen, "internal/service"
		}
	})
	runtime.mutex.Lock()
	defer runtime.mutex.Unlock()
	require.Equal(t, frozen, runtime.job.Environment)
	require.Equal(t, "internal/service", runtime.job.Directory)
	for _, variable := range runtime.specs[0].Env {
		require.NotRegexp(t, `^GO(ENV|TOOLCHAIN|FLAGS|WORK)=`, variable, "the container's environment is B90's fixed one")
	}
}

// A sandbox's caches of what its image's tools made are the image's (B70, B90): an image switch on
// the agent starts with fresh ones, the same image keeps its own across runs, and the downloads
// stay the project's whatever the image.
func TestTheCachesOfAnImageAreItsOwn(t *testing.T) {
	t.Parallel()
	data := shortDirectory(t)
	runtime := &fakeRuntime{
		t: t, cgroups: execute.Cgroups{Root: filepath.Join(data, "cgroup")}, script: greenScript,
		digests: map[string]string{"golang:old": "sha256:" + strings.Repeat("a", 64), "golang:new": "sha256:" + strings.Repeat("b", 64)},
	}
	executor, err := execute.New(execute.Options{
		DataDirectory: data, Instance: "instance-1", RunnerBinary: "builder", Runtime: runtime, Cgroups: runtime.cgroups,
		Logs: logsOf(t, data), Checkout: runtime.checkout, Shutdown: t.Context(),
	})
	require.NoError(t, err)
	runtime.executor = func() *execute.Executor { return executor }
	project := uuid.New()
	mounts := func(image string) map[string]string {
		result := executor.Execute(t.Context(), execute.Assignment{
			ID: uuid.New(), Fence: 1, Project: project, Sandbox: uuid.New(), Image: image, Command: []string{"true"},
			Timeout: time.Minute, Limits: execute.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64},
		})
		require.Equal(t, model.VerdictGreen, result.Outcome.Verdict, result.Outcome.Summary)
		require.NoError(t, result.Release(t.Context()))
		runtime.mutex.Lock()
		defer runtime.mutex.Unlock()
		sources := map[string]string{}
		for _, mount := range runtime.specs[len(runtime.specs)-1].Mounts {
			if strings.HasPrefix(mount.Target, "/cache/") {
				sources[mount.Target] = mount.Source
			}
		}
		return sources
	}

	old := mounts("golang:old")
	require.Equal(t, model.CacheDirectory(filepath.Join(data, "cache"), project, "sha256:"+strings.Repeat("a", 64), model.SandboxCaches[0]),
		old["/cache/go-build"], "the server's layout")
	require.NoError(t, os.WriteFile(filepath.Join(old["/cache/go-build"], "result"), []byte("of the old tools"), 0o600))
	imageCaches, longAgo := filepath.Dir(old["/cache/go-build"]), time.Now().Add(-72*time.Hour)
	require.NoError(t, os.Chtimes(imageCaches, longAgo, longAgo))
	again := mounts("golang:old")
	used, err := os.Stat(imageCaches)
	require.NoError(t, err)
	require.WithinDuration(t, time.Now(), used.ModTime(), time.Minute, "each use marks the image's caches, as the server's sweep reads them")
	require.Equal(t, old, again, "the same image keeps its caches")
	require.FileExists(t, filepath.Join(again["/cache/go-build"], "result"))

	switched := mounts("golang:new")
	for _, cache := range model.SandboxCaches {
		target := "/cache/" + cache.Name
		if cache.PerImage {
			require.NotEqual(t, old[target], switched[target], "%s is the image's", cache.Name)
			entries, err := os.ReadDir(switched[target])
			require.NoError(t, err)
			require.Empty(t, entries, "%s starts fresh for another image", cache.Name)
		} else {
			require.Equal(t, old[target], switched[target], "%s stays the project's", cache.Name)
		}
	}
}

// An assignment's Output is told every byte of the command's output in order, also what the log's
// bound cuts (a unit's test2json stream, B123), and the log takes what it answers (its text).
func TestTheOutputIsToldPastTheLogsBound(t *testing.T) {
	t.Parallel()
	var told bytes.Buffer
	var mutex sync.Mutex
	run := unreleased(t, time.Minute, func(_ *testing.T, runner *fakeRunner) {
		runner.started()
		for index := range 50 {
			runner.send(protocol.Output(strings.Repeat(string(rune('a'+index%26)), 100)))
		}
		runner.exited(0)
		runner.echo()
	}, func(runtime *fakeRuntime) {
		runtime.head, runtime.tail = 1000, 500
		runtime.shapeJob = func(assignment *execute.Assignment) {
			assignment.Output = func(data []byte) []byte {
				mutex.Lock()
				defer mutex.Unlock()
				told.Write(data)
				return bytes.ToUpper(data)
			}
		}
	})
	require.NoError(t, run.result.Release(t.Context()))
	var expected strings.Builder
	for index := range 50 {
		expected.WriteString(strings.Repeat(string(rune('a'+index%26)), 100))
	}
	mutex.Lock()
	defer mutex.Unlock()
	require.Equal(t, expected.String(), told.String(), "all of it, in order")
	require.Less(t, len(run.output()), told.Len(), "while the log is cut")
	require.True(t, strings.HasSuffix(string(run.output()), strings.ToUpper(expected.String()[expected.Len()-100:])), "the log takes what Output answers")
}

// unread is the runner's word of a runner that could not read its cgroup.
var unread = protocol.UnreadEvidence()

// A job with a second way to run, whose sandbox the kernel killed for memory by its cgroup's own
// counter, runs that way in a fresh sandbox, and only the second outcome counts (B88, B120).
func TestAKillForMemoryRunsTheJobAgain(t *testing.T) {
	t.Parallel()
	for name, tried := range map[string]struct {
		kills   []int // of each sandbox, its command exiting 0
		verdict model.Verdict
		summary string
	}{
		"the second passes":         {kills: []int{1, 0}, verdict: model.VerdictGreen},
		"killed again, final":       {kills: []int{1, 1}, verdict: model.VerdictErrored, summary: execute.SummaryKilledForMemory},
		"not killed, not run again": {kills: []int{0}, verdict: model.VerdictGreen},
	} {
		var sandboxes atomic.Int32
		run := unreleased(t, time.Minute, func(_ *testing.T, runner *fakeRunner) {
			index := sandboxes.Add(1) - 1
			runner.started()
			runner.setKills(tried.kills[index])
			runner.exited(0)
			runner.echo()
		}, func(runtime *fakeRuntime) {
			runtime.shapeJob = func(assignment *execute.Assignment) {
				assignment.Again = &execute.Again{Command: []string{"just", "check", "--alone"}, Note: "[builder] building again\n"}
			}
		})
		require.EqualValues(t, len(tried.kills), sandboxes.Load(), name)
		require.Equal(t, tried.verdict, run.result.Outcome.Verdict, name)
		if tried.summary != "" {
			require.Equal(t, tried.summary, run.result.Outcome.Summary, name)
		}
		require.NoError(t, run.result.Release(t.Context()), name)
		require.Len(t, run.runtime.removed, len(tried.kills), "%s: every sandbox is removed", name)
		log, err := os.ReadFile(filepath.Join(run.data, "agent", "runs", run.run.String(), "log"))
		require.NoError(t, err, name)
		require.Equal(t, len(tried.kills) > 1, strings.Contains(string(log), "[builder] building again\n"), name)
	}
}

// killedRunner ends as a kill that takes the runner does: no `exited`, the runtime's word on memory.
func killedRunner(runner *fakeRunner) {
	runner.runtime.mutex.Lock()
	runner.runtime.state = containers.ContainerState{OOMKilled: true}
	runner.runtime.mutex.Unlock()
	_ = runner.connection.Close()
	runner.runtime.executor().ContainerDied(runner.id)
}

// twice executes a job that names a second execution, playing first and then second.
func twice(t *testing.T, timeout time.Duration, shape func(*fakeRuntime), first, second script) execution {
	t.Helper()
	var sandboxes atomic.Int32
	run := unreleased(t, timeout, func(t *testing.T, runner *fakeRunner) {
		if sandboxes.Add(1) == 1 {
			first(t, runner)
			return
		}
		runner.runtime.mutex.Lock()
		runner.runtime.state = containers.ContainerState{}
		runner.runtime.mutex.Unlock()
		second(t, runner)
	}, func(runtime *fakeRuntime) {
		runtime.shapeJob = func(assignment *execute.Assignment) {
			assignment.Again = &execute.Again{Command: []string{"just", "check", "--alone"}, Note: "[builder] building again\n"}
		}
		shape(runtime)
	})
	require.NoError(t, run.result.Release(t.Context()))
	return run
}

// The second sandbox is its own: neither the first's late events reach it nor a tag that moved.
func TestASecondExecutionHasItsOwnSandboxAndTheFirstsImage(t *testing.T) {
	t.Parallel()
	var first atomic.Pointer[string]
	run := twice(t, time.Minute, func(*fakeRuntime) {}, func(_ *testing.T, runner *fakeRunner) {
		first.Store(&runner.id)
		runner.started()
		runner.runtime.mutex.Lock()
		runner.runtime.digests = map[string]string{reference: "sha256:m0ved"}
		runner.runtime.mutex.Unlock()
		killedRunner(runner)
	}, func(_ *testing.T, runner *fakeRunner) {
		runner.started()
		runner.runtime.executor().ContainerOOM(*first.Load())
		runner.runtime.executor().ContainerDied(*first.Load())
		runner.exited(0)
		runner.echo()
	})

	require.Equal(t, model.VerdictGreen, run.result.Outcome.Verdict, run.result.Outcome.Summary)
	require.False(t, run.result.Stale)
	require.Equal(t, imageID, run.result.Digest)
	require.Len(t, run.runtime.lookups, 1, "the image is looked up once")
	require.Len(t, run.runtime.specs, 2)
	require.NotEqual(t, run.runtime.specs[0].Name, run.runtime.specs[1].Name)
	require.Equal(t, imageID, run.runtime.specs[1].Image)
	require.NotEqual(t, run.sandbox, run.result.Sandbox)
	require.Equal(t, run.runtime.specs[1].Labels["builder.sandbox"], run.result.Sandbox.String())
	require.Len(t, run.runtime.removed, 2)
}

// One time limit covers both executions, also when the first ended without saying when.
func TestBothExecutionsShareOneTimeLimit(t *testing.T) {
	t.Parallel()
	dies := func(after time.Duration) script {
		return func(_ *testing.T, runner *fakeRunner) {
			runner.started()
			time.Sleep(after)
			killedRunner(runner)
		}
	}
	needs := func(long time.Duration) script {
		return func(_ *testing.T, runner *fakeRunner) {
			runner.started()
			time.Sleep(long)
			runner.exited(0)
			runner.echo()
		}
	}

	// limits with seconds to spare for a busy host
	stopped := twice(t, 8*time.Second, func(*fakeRuntime) {}, dies(4*time.Second), needs(6*time.Second))
	require.Len(t, stopped.runtime.specs, 2, "a second execution, stopped by what is left")
	require.True(t, stopped.result.Outcome.TimedOut)
	require.Equal(t, "timed out after 8 s", stopped.result.Outcome.Summary, "the recipe's limit, not the remainder")

	within := twice(t, 8*time.Second, func(*fakeRuntime) {}, dies(4*time.Second), needs(0))
	require.Equal(t, model.VerdictGreen, within.result.Outcome.Verdict, "what is left is a second execution")

	used := twice(t, time.Second, func(runtime *fakeRuntime) { runtime.removalTakes = 800 * time.Millisecond }, dies(400*time.Millisecond), needs(0))
	require.Len(t, used.runtime.specs, 1, "nothing is left of the limit")
	require.True(t, used.result.Outcome.TimedOut)
	require.Equal(t, "timed out after 1 s", used.result.Outcome.Summary)

	over := twice(t, time.Second, func(*fakeRuntime) {}, func(_ *testing.T, runner *fakeRunner) {
		runner.started()
		runner.read(protocol.TypeStop)
		runner.setKills(1)
		runner.exited(137)
		runner.echo()
	}, needs(0))
	require.Len(t, over.runtime.specs, 1, "a run that reached its limit is not run again")
	require.Equal(t, execute.SummaryKilledForMemory, over.result.Outcome.Summary)
}
