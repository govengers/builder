//go:build docker

// Package docker runs builder's sandboxes on a real Docker daemon (`just test-docker`): the
// verdicts of B63 as the runtime reports them, cancel, and the reconciliation of B66. It needs
// a Docker daemon the user may drive and pulls the small public image alpine. Everything it
// creates carries the label builder.test=1 and is removed after its test.
package docker

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/livewire"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/govengers/builder/internal/client/docker"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/process"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/internal/testdatabase"
	"github.com/govengers/builder/pkg/api"
)

var postgres = testdatabase.NewServer()

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(postgres.Main(m))
}

// image is the small public image every sandbox of the suite runs.
const image = "alpine:3.22"

func newSandboxes(t *testing.T, memoryBytes int64) *docker.Sandboxes {
	t.Helper()
	return newSandboxesWithTmpfs(t, memoryBytes, 0)
}

// newSandboxesWithTmpfs is newSandboxes whose sandboxes mount a tmpfs of tmpfsBytes at /tmp.
func newSandboxesWithTmpfs(t *testing.T, memoryBytes, tmpfsBytes int64) *docker.Sandboxes {
	t.Helper()
	sandboxes, err := docker.New(&docker.Options{
		Runner: process.Exec{}, Program: "docker", Instance: "docker-suite-" + uuid.NewString(), CPUs: 1, MemoryBytes: memoryBytes, Processes: 128,
		TmpfsBytes: tmpfsBytes, Labels: map[string]string{"builder.test": "1"},
	})
	require.NoError(t, err)
	return sandboxes
}

// job is a job of a fresh run whose workspace the sandbox's user 1000 may enter, whatever user
// runs the suite: a directory of its own right under the system's temporary directory.
func job(t *testing.T, timeout time.Duration, command ...string) model.Job {
	t.Helper()
	workspace, err := os.MkdirTemp("", "builder-docker-test-")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(workspace)) })
	require.NoError(t, os.Chmod(workspace, 0o755)) //nolint:gosec // G302: the sandbox's user enters it
	return model.Job{Run: uuid.Must(uuid.NewV7()), Image: image, Command: command, Timeout: timeout, Workspace: workspace}
}

// execute creates and runs the job's sandbox and removes it after the test.
func execute(ctx context.Context, t *testing.T, sandboxes *docker.Sandboxes, job model.Job) (model.Termination, string, error) {
	t.Helper()
	t.Cleanup(func() { require.NoError(t, sandboxes.Remove(context.WithoutCancel(ctx), job.Run)) })
	var log bytes.Buffer
	sandbox, err := sandboxes.Create(ctx, job, &log)
	if err != nil {
		return model.Termination{}, log.String(), err
	}
	termination, err := sandboxes.Run(ctx, sandbox, &log)
	return termination, log.String(), err
}

func TestTheRuntimeReportsHowACommandEnded(t *testing.T) {
	t.Parallel()
	sandboxes := newSandboxes(t, 64<<20)
	cases := []struct {
		name     string
		job      model.Job
		expected model.TerminationKind
		code     int
		output   string
	}{
		{name: "green", job: job(t, time.Minute, "sh", "-c", `echo "$CI $(id -u):$(id -g) $(pwd) $BUILDER_RUN_ID" | cut -c1-25`), expected: model.TerminationExited, output: "true 1000:1000 /workspace\n"},
		{name: "red", job: job(t, time.Minute, "sh", "-c", "echo FAIL >&2; exit 3"), expected: model.TerminationExited, code: 3, output: "FAIL\n"},
		{name: "timeout", job: job(t, 2*time.Second, "sleep", "60"), expected: model.TerminationTimedOut, code: 143},
		{name: "not in the image", job: job(t, time.Minute, "just", "check"), expected: model.TerminationNotStarted, code: 127},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			termination, output, err := execute(t.Context(), t, sandboxes, testCase.job)
			require.NoError(t, err, "the runtime creates the container; its start fails (B63)")
			require.Equal(t, testCase.expected, termination.Kind, termination.Detail)
			if testCase.expected != model.TerminationTimedOut {
				require.Equal(t, testCase.code, termination.ExitCode)
			}
			require.Contains(t, output, testCase.output)
		})
	}
}

// tmpfsJob is the command that shows a sandbox's /tmp: its mount, a program run from it, and a
// file past its size, whose ENOSPC is the command's own failure.
var tmpfsJob = []string{"sh", "-c", `grep ' /tmp ' /proc/mounts; printf '#!/bin/sh\necho ran\n' > /tmp/s && chmod +x /tmp/s && /tmp/s;
dd if=/dev/zero of=/tmp/fill bs=1048576 count=32 2>/dev/null || { echo full; exit 4; }`}

// requireTmpfs checks tmpfsJob's output: /tmp is a tmpfs of size KiB that the sandbox's user writes
// to and runs programs from, and a file past its size fails inside the job.
func requireTmpfs(t *testing.T, output string, sizeKiB int) {
	t.Helper()
	require.Contains(t, output, "tmpfs /tmp tmpfs rw,nosuid,nodev")
	require.Contains(t, output, ",size="+strconv.Itoa(sizeKiB)+"k") // mode 1777 is tmpfs' default, which the mount line omits
	require.NotContains(t, output, "noexec")
	require.Contains(t, output, "ran\n")
	require.Contains(t, output, "full\n")
}

// A server-executed sandbox mounts /tmp as a tmpfs of the configured size (B70): a program built
// there runs, and a job that fills it fails with its own exit status, red, not errored.
func TestASandboxsTmpIsATmpfsOfItsSize(t *testing.T) {
	t.Parallel()
	sandboxes := newSandboxesWithTmpfs(t, 256<<20, 16<<20)
	termination, output, err := execute(t.Context(), t, sandboxes, job(t, time.Minute, tmpfsJob...))
	require.NoError(t, err)
	require.Equal(t, model.TerminationExited, termination.Kind, termination.Detail)
	require.Equal(t, 4, termination.ExitCode, "the full tmpfs is the job's own failure")
	requireTmpfs(t, output, 16<<10)
}

// A kill for memory is out_of_memory (B63), whether the victim is PID 1 or a child, at once or
// later in the sandbox's life. The evidence is the engine's: an engine of at least
// docker.MinimumReliableEngine reports every kill, and the test requires out_of_memory in every
// case there (proven on the deployed host). An older engine (CI's runners) loses some kills
// without a trace: no oom event, State.OOMKilled false, exit 137, which Run reports as an exit
// with 137. There each case must be out_of_memory or exactly that signature, and at least one of
// the four must be out_of_memory, so a broken evidence path still fails: at the measured loss of
// 15 to 27 % all four are lost about once in 200 runs. Each case's reading is logged. This is the
// measured behaviour of such an engine, not a retry and not a longer wait.
func TestAKillForMemoryIsReported(t *testing.T) {
	t.Parallel()
	version, err := newSandboxes(t, 16<<20).EngineVersion(t.Context())
	require.NoError(t, err)
	reliable := docker.ReportsEveryMemoryKill(version)
	childHog := `x=$(head -c 268435456 /dev/zero | tr '\0' a); echo ${#x}`
	shellHog := `x=a; while :; do x="$x$x"; done`
	hogs := map[string]string{
		"pid 1 at once":     shellHog,
		"a child at once":   childHog,
		"pid 1 after 1 s":   "sleep 1; " + shellHog,
		"a child after 1 s": "sleep 1; " + childHog,
	}
	var reported atomic.Int32
	t.Run("kills", func(t *testing.T) {
		for name, hog := range hogs {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				termination, _, err := execute(t.Context(), t, newSandboxes(t, 16<<20), job(t, time.Minute, "sh", "-c", hog))
				require.NoError(t, err)
				t.Logf("engine %s: %s exit %d", version, termination.Kind, termination.ExitCode)
				if termination.Kind == model.TerminationOutOfMemory {
					reported.Add(1)
					return
				}
				require.False(t, reliable, "engine %s reports every kill", version)
				require.Equal(t, model.Termination{Kind: model.TerminationExited, ExitCode: 137}, termination,
					"engine %s below %s: out_of_memory or the lost kill's signature, nothing else", version, docker.MinimumReliableEngine)
			})
		}
	})
	require.Positive(t, reported.Load(), "engine %s reported none of the four kills: the evidence path is broken", version)
}

func TestAMissingImageIsMissing(t *testing.T) {
	t.Parallel()
	missing := job(t, time.Minute, "true")
	missing.Image = "ghcr.io/govengers/builder-test-image-that-does-not-exist:1"
	_, output, err := execute(t.Context(), t, newSandboxes(t, 64<<20), missing)
	require.ErrorIs(t, err, model.ErrImageMissing)
	require.Contains(t, output, "pulling the image")
}

func TestTheLocalDigestIsTheOneARunRecords(t *testing.T) {
	t.Parallel()
	sandboxes := newSandboxes(t, 64<<20)
	held := job(t, time.Minute, "true")
	t.Cleanup(func() { require.NoError(t, sandboxes.Remove(context.WithoutCancel(t.Context()), held.Run)) })
	sandbox, err := sandboxes.Create(t.Context(), held, &bytes.Buffer{})
	require.NoError(t, err)

	digest, present, err := sandboxes.LocalImageDigest(t.Context(), image)
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, sandbox.ImageDigest, digest, "the answer's key and the run's record name one image (B74)")

	_, present, err = sandboxes.LocalImageDigest(t.Context(), "ghcr.io/govengers/builder-test-image-that-does-not-exist:1")
	require.NoError(t, err)
	require.False(t, present, "never pulled")
}

func TestACancelStopsTheSandbox(t *testing.T) {
	t.Parallel()
	sandboxes := newSandboxes(t, 64<<20)
	ctx, cancel := context.WithCancel(t.Context())
	output := &announcingBuffer{announced: make(chan struct{}), marker: "started"}
	running := job(t, time.Minute, "sh", "-c", "echo started; sleep 60")
	t.Cleanup(func() { require.NoError(t, sandboxes.Remove(context.WithoutCancel(ctx), running.Run)) })
	sandbox, err := sandboxes.Create(ctx, running, output)
	require.NoError(t, err)
	go func() {
		<-output.announced
		cancel()
	}()
	started := time.Now()
	termination, err := sandboxes.Run(ctx, sandbox, output)
	require.NoError(t, err)
	require.Equal(t, model.TerminationCancelled, termination.Kind, output.String())
	require.Less(t, time.Since(started), 30*time.Second, "the cancel stopped the command")
	require.NoError(t, sandboxes.Remove(t.Context(), running.Run))
	requireNothingLeft(t, running.Run)
}

// announcingBuffer closes announced once marker was written. It holds its buffer in a field:
// an embedded bytes.Buffer would lend it ReadFrom, which io.Copy prefers to Write.
type announcingBuffer struct {
	mutex     sync.Mutex
	buffer    bytes.Buffer
	marker    string
	announced chan struct{}
	done      bool
}

func (b *announcingBuffer) String() string {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	return b.buffer.String()
}

func (b *announcingBuffer) Write(data []byte) (int, error) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	written, err := b.buffer.Write(data)
	if !b.done && strings.Contains(b.buffer.String(), b.marker) {
		b.done = true
		close(b.announced)
	}
	return written, err
}

func requireNothingLeft(t *testing.T, run uuid.UUID) {
	t.Helper()
	for _, kind := range [][]string{{"ps", "--all"}, {"network", "ls"}} {
		result, err := process.Exec{}.Run(t.Context(), process.Invocation{Program: "docker", Arguments: append(kind, "--quiet", "--filter", "label=builder.run="+run.String())})
		require.NoError(t, err)
		require.Empty(t, strings.TrimSpace(string(result.Stdout)), "%v of run %s", kind, run)
	}
}

// silentFeed reports nothing: the dispatcher's reconciliation alone.
type silentFeed struct{}

func (silentFeed) Run(ctx context.Context, _ func(livewire.Change), _ func()) error {
	<-ctx.Done()
	return ctx.Err()
}

// Not parallel: the reconciliation removes every container of the suite's label, so it runs
// before the parallel tests start (B66).
func TestARestartRemovesTheContainerOfARunningRunAndErrorsIt(t *testing.T) { //nolint:paralleltest // see above
	application := testapplication.New(t, postgres)
	running := runningRun(t, application)
	sandboxes := newSandboxes(t, 64<<20)
	left := job(t, time.Hour, "sleep", "600")
	left.Run = running
	sandbox, err := sandboxes.Create(t.Context(), left, &bytes.Buffer{})
	require.NoError(t, err)
	_, err = process.Exec{}.Run(t.Context(), process.Invocation{Program: "docker", Arguments: []string{"start", sandbox.Container}})
	require.NoError(t, err, "a container the stopped server left running")
	t.Cleanup(func() { require.NoError(t, sandboxes.Remove(context.WithoutCancel(t.Context()), running)) })
	orphan := job(t, time.Hour, "sleep", "600")
	_, err = sandboxes.Create(t.Context(), orphan, &bytes.Buffer{})
	require.NoError(t, err, "a container of a run that ended before its cleanup")
	t.Cleanup(func() { require.NoError(t, sandboxes.Remove(context.WithoutCancel(t.Context()), orphan.Run)) })

	restarted, err := service.NewDispatcher(&service.DispatcherOptions{
		RunService: application.Runs, IntakeService: application.Execution.Intake, ExecutionService: application.Execution.Executions,
		AnswerService: application.Execution.Answers, Sandboxes: sandboxes, Logs: application.Execution.Logs, ChangeFeed: silentFeed{}, Emitter: application.Events,
		Slots: 1, WaitingDeadline: time.Hour, Registerer: prometheus.NewRegistry(),
	})
	require.NoError(t, err)
	ctx, stop := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() { stopped <- restarted.Run(ctx) }()
	application.Events.AwaitFields(t, map[string]string{"name": "startup.reconcile", "reconcile.running_finished": "1", "reconcile.leftover_sandboxes": "2"})
	stop()
	require.NoError(t, <-stopped)
	requireNothingLeft(t, running)
	requireNothingLeft(t, orphan.Run)
	run, err := application.Runs.ByID(t.Context(), running)
	require.NoError(t, err)
	require.Equal(t, model.VerdictErrored, run.Verdict)
	require.Equal(t, model.SummaryServerRestarted, run.Summary)
}

// runningRun is a run the test application's own executor holds running on its fake runtime.
func runningRun(t *testing.T, application *testapplication.Application) uuid.UUID {
	t.Helper()
	admin := application.Client(t, testapplication.AdminKey)
	created, err := admin.CreateProject(t.Context(), api.CreateProjectRequest{
		Name: "builder", Image: image, Recipes: []api.Recipe{{Name: "check", Command: []string{"true"}, TimeoutSeconds: 600, Kind: api.RecipeKindCheck}},
	}, nil)
	require.NoError(t, err)
	require.NoError(t, application.Execution.Remote.Ensure(t.Context(), created.ID))
	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", "package main\n")
	commit := caller.Snapshot()
	caller.Git("push", "--quiet", application.Execution.Remote.Path(created.ID), commit+":refs/bases/seed")
	started := make(chan uuid.UUID, 1)
	application.Execution.Sandboxes.SetScript(testapplication.Blocks("", started))
	requested, err := admin.RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check", Ref: &commit}, nil)
	require.NoError(t, err)
	require.Equal(t, requested.ID, <-started)
	return requested.ID
}

// countingRunner runs the command line and counts its image inspections.
type countingRunner struct {
	process.Exec
	inspections atomic.Int32
}

func (c *countingRunner) Run(ctx context.Context, invocation process.Invocation) (process.Result, error) {
	if len(invocation.Arguments) >= 2 && invocation.Arguments[0] == "image" && invocation.Arguments[1] == "inspect" {
		c.inspections.Add(1)
	}
	return c.Exec.Run(ctx, invocation)
}

// dockerCommand runs the command line for the test and answers its trimmed output.
func dockerCommand(t *testing.T, arguments ...string) string {
	t.Helper()
	output, err := exec.CommandContext(t.Context(), "docker", arguments...).CombinedOutput()
	require.NoError(t, err, "docker %v: %s", arguments, output)
	return strings.TrimSpace(string(output))
}

// The Engine API names the image the command line names, and holds or lacks the same images
// (B74): a multi-architecture image as pulled, an image without repository digests (committed
// here), and a tag moved from one to the other. The engine's side never falls back to the
// command line, so the API answered every time. The log line compares the time of both ways on
// this daemon (B99).
func TestTheEngineAPIAnswersTheDigestTheCommandLineDoes(t *testing.T) {
	t.Parallel()
	socket, err := docker.EngineSocket(os.Environ())
	require.NoError(t, err)
	commandLine := newSandboxes(t, 64<<20)
	counted := &countingRunner{}
	engine, err := docker.New(&docker.Options{
		Runner: counted, Program: "docker", Socket: socket, Instance: "docker-suite-" + uuid.NewString(), CPUs: 1, MemoryBytes: 64 << 20, Processes: 128,
	})
	require.NoError(t, err)
	held := job(t, time.Minute, "true")
	t.Cleanup(func() { require.NoError(t, commandLine.Remove(context.WithoutCancel(t.Context()), held.Run)) })
	_, err = commandLine.Create(t.Context(), held, &bytes.Buffer{}) // pulls the multi-architecture image
	require.NoError(t, err)
	tag := "builder-test/engine-" + uuid.NewString()[:8] + ":1"
	container := dockerCommand(t, "create", "--label", "builder.test=1", image, "true")
	committed := dockerCommand(t, "commit", container, tag+"-committed") // no repository digests
	t.Cleanup(func() {
		ctx := context.WithoutCancel(t.Context())
		_ = exec.CommandContext(ctx, "docker", "rm", "--force", container).Run()
		_ = exec.CommandContext(ctx, "docker", "image", "rm", "--force", tag, tag+"-committed").Run()
	})

	same := func(name string) string {
		t.Helper()
		byCommandLine, held, err := commandLine.LocalImageDigest(t.Context(), name)
		require.NoError(t, err)
		require.True(t, held, name)
		byEngine, held, err := engine.LocalImageDigest(t.Context(), name)
		require.NoError(t, err)
		require.True(t, held, name)
		require.Equal(t, byCommandLine, byEngine, "one image, either way: %s", name)
		return byEngine
	}
	multiArchitecture := same(image)
	require.Equal(t, committed, same(tag+"-committed"), "an image without repository digests")
	dockerCommand(t, "tag", image, tag)
	require.Equal(t, multiArchitecture, same(tag))
	dockerCommand(t, "tag", tag+"-committed", tag) // the tag moves
	require.Equal(t, committed, same(tag), "the moved tag names the other image, at once")

	_, present, err := engine.LocalImageDigest(t.Context(), "ghcr.io/govengers/builder-test-image-that-does-not-exist:1")
	require.NoError(t, err)
	require.False(t, present, "never pulled")
	require.Zero(t, counted.inspections.Load(), "the engine's side asked the Engine API every time, never the command line")

	timed := func(sandboxes *docker.Sandboxes) time.Duration {
		var spent []time.Duration
		for range 20 {
			began := time.Now()
			_, _, err := sandboxes.LocalImageDigest(t.Context(), image)
			spent = append(spent, time.Since(began))
			require.NoError(t, err)
		}
		slices.Sort(spent)
		return spent[len(spent)/2]
	}
	t.Logf("image digest, median of 20: command line %s, Engine API %s", timed(commandLine), timed(engine))
}
