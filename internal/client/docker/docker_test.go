package docker_test

import (
	"bytes"
	"context"
	"io"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/govengers/builder/internal/client/docker"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/process"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

// answer is what the fake runtime answers one command with.
type answer struct {
	stdout string
	exit   int // > 0: an *process.ExitError with stderr
	stderr string
	run    func(ctx context.Context, invocation process.Invocation) // side effect, e.g. writing output
}

// fakeRuntime answers the commands of the runtime's CLI by their leading arguments and records
// every command it got.
type fakeRuntime struct {
	mutex    sync.Mutex
	answers  map[string]answer
	commands [][]string
}

func newFakeRuntime() *fakeRuntime {
	return &fakeRuntime{answers: map[string]answer{
		"image inspect":     {stdout: `[{"Id":"sha256:feed"}]`},
		"network create":    {stdout: "network\n"},
		"create":            {stdout: "container-id\n"},
		"start":             {},
		"container inspect": {stdout: stateOf(`{"Status":"exited","ExitCode":0,"StartedAt":"2026-12-03T01:00:00Z"}`)},
		"stop":              {},
		"ps":                {stdout: "container-id\n"},
		"rm":                {},
		"network ls":        {stdout: "network-id\n"},
		"network rm":        {},
		"pull":              {},
		"events":            {stdout: "create container-id\ndie container-id\n"},
		"version":           {stdout: "29.0.0\n"},
	}}
}

// stateOf is the answer of `docker container inspect` for a container in that state.
func stateOf(state string) string { return `[{"State":` + state + `}]` }

// The runtime's answers for an object it does not know: an empty list, exit 1, and its words for
// the kind.
var (
	missing          = answer{stdout: "[]", exit: 1, stderr: "Error: No such image: example.com/sandbox:1"}
	missingContainer = answer{stdout: "[]", exit: 1, stderr: "Error: No such container: container-id"}
)

func (f *fakeRuntime) set(command string, reply answer) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.answers[command] = reply
}

func (f *fakeRuntime) Run(ctx context.Context, invocation process.Invocation) (process.Result, error) {
	f.mutex.Lock()
	f.commands = append(f.commands, invocation.Arguments)
	reply, found := f.answers[strings.Join(invocation.Arguments[:min(2, len(invocation.Arguments))], " ")]
	if !found {
		reply = f.answers[invocation.Arguments[0]]
	}
	f.mutex.Unlock()
	if reply.run != nil {
		reply.run(ctx, invocation)
	}
	if reply.stdout != "" && invocation.Stdout != nil {
		_, _ = io.WriteString(invocation.Stdout, reply.stdout)
	}
	if reply.exit > 0 {
		return process.Result{Stdout: []byte(reply.stdout), Stderr: []byte(reply.stderr)}, &process.ExitError{Program: "docker", Code: reply.exit, Stderr: reply.stderr, Argument: invocation.Arguments[0]}
	}
	return process.Result{Stdout: []byte(reply.stdout)}, nil
}

func (f *fakeRuntime) commandsStartingWith(prefix ...string) [][]string {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	var found [][]string
	for _, command := range f.commands {
		if len(command) >= len(prefix) && slices.Equal(command[:len(prefix)], prefix) {
			found = append(found, command)
		}
	}
	return found
}

// clock fires the timeout only when the test says so; like time.AfterFunc, its stop reports
// whether it stopped the work before it fired.
type clock struct {
	mutex sync.Mutex
	work  func()
	fired bool
}

func (c *clock) AfterFunc(_ time.Duration, work func()) func() bool {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.work = work
	return func() bool {
		c.mutex.Lock()
		defer c.mutex.Unlock()
		stopped := !c.fired
		c.fired = true
		return stopped
	}
}

func (c *clock) fire() {
	c.mutex.Lock()
	work, fired := c.work, c.fired
	c.fired = true
	c.mutex.Unlock()
	if !fired {
		go work() // on a goroutine of its own, as time.AfterFunc runs it
	}
}

func newSandboxes(t *testing.T, runtime *fakeRuntime, timer *clock) *docker.Sandboxes {
	t.Helper()
	options := &docker.Options{
		Runner: runtime, Program: "docker", Instance: "test", CPUs: 2, MemoryBytes: 1 << 30, Processes: 512, TmpfsBytes: 256 << 20,
		Labels: map[string]string{"builder.test": "1"},
	}
	if timer != nil {
		options.AfterFunc = timer.AfterFunc
	}
	sandboxes, err := docker.New(options)
	require.NoError(t, err)
	return sandboxes
}

func newJob() model.Job {
	return model.Job{
		Run: uuid.New(), Image: "example.com/sandbox:1", Command: []string{"just", "check"}, Timeout: time.Minute,
		Workspace: "/var/lib/builder/runs/x/workspace", Caches: caches(),
	}
}

// caches are the sandbox caches of project p.
func caches() []model.Cache {
	found := make([]model.Cache, 0, len(model.SandboxCaches))
	for _, cache := range model.SandboxCaches {
		cache.Path = "/var/lib/builder/cache/p/" + cache.Name
		found = append(found, cache)
	}
	return found
}

func TestCreateAppliesTheSandboxRules(t *testing.T) {
	t.Parallel()
	runtime := newFakeRuntime()
	job := newJob()
	sandbox, err := newSandboxes(t, runtime, nil).Create(t.Context(), job, io.Discard)
	require.NoError(t, err)
	require.Equal(t, "container-id", sandbox.Container)
	require.Equal(t, "sha256:feed", sandbox.ImageDigest)

	created := runtime.commandsStartingWith("create")
	require.Len(t, created, 1)
	arguments := strings.Join(created[0], " ")
	for _, flag := range []string{
		"--cap-drop ALL", "--security-opt no-new-privileges", "--pids-limit 512", "--cpus 2", "--memory 1073741824",
		"--memory-swap 1073741824", "--user 1000:1000", "--workdir /workspace", "--network builder-run-" + job.Run.String(),
		"--mount type=bind,source=/var/lib/builder/runs/x/workspace,target=/workspace",
		"--mount type=bind,source=/var/lib/builder/cache/p/go-build,target=/cache/go-build",
		"--env HOME=/home/builder", "--env GOCACHE=/cache/go-build", "--env GOMODCACHE=/cache/go-mod",
		"--env BUN_INSTALL_CACHE_DIR=/cache/bun", "--env GOLANGCI_LINT_CACHE=/cache/golangci-lint", "--env CI=true",
		"--mount type=bind,source=/var/lib/builder/cache/p/golangci-lint,target=/cache/golangci-lint", "--env BUILDER_RUN_ID=" + job.Run.String(),
		"--label builder.run=" + job.Run.String(), "--label builder.instance=test", "--label builder.test=1",
		"--tmpfs /tmp:rw,exec,nosuid,nodev,size=268435456,mode=1777",
	} {
		require.Contains(t, arguments, flag)
	}
	require.True(t, strings.HasSuffix(arguments, "--entrypoint just sha256:feed check"), "the image's entry point is replaced by the recipe's command: %s", arguments)
	require.NotContains(t, arguments, "--init", "no init in M1 (B70)")
	require.NotContains(t, arguments, "docker.sock")
	require.NotContains(t, arguments, "--privileged")
	require.Len(t, runtime.commandsStartingWith("network", "create"), 1)
}

// Image answers the image's id, pulling it when missing; a job that names the id runs that image
// and Create asks the runtime nothing more about it, so the image a job's caches were chosen for
// is the image that runs (B70).
func TestAJobWithItsImagesIDRunsThatImage(t *testing.T) {
	t.Parallel()
	runtime := newFakeRuntime()
	sandboxes := newSandboxes(t, runtime, nil)
	digest, err := sandboxes.Image(t.Context(), "example.com/sandbox:1", io.Discard)
	require.NoError(t, err)
	require.Equal(t, "sha256:feed", digest)

	runtime.set("image inspect", answer{stdout: `[{"Id":"sha256:moved"}]`}) // the tag moved since
	job := newJob()
	job.ImageDigest = digest
	sandbox, err := sandboxes.Create(t.Context(), job, io.Discard)
	require.NoError(t, err)
	require.Equal(t, "sha256:feed", sandbox.ImageDigest)
	created := runtime.commandsStartingWith("create")
	require.Len(t, created, 1)
	require.Contains(t, strings.Join(created[0], " "), "--entrypoint just sha256:feed check")
}

func TestCreatePullsAMissingImageAndFailsWhenThereIsNone(t *testing.T) {
	t.Parallel()
	runtime := newFakeRuntime()
	inspections := 0
	notYet := missing
	notYet.run = func(context.Context, process.Invocation) { inspections++ }
	runtime.set("image inspect", notYet)
	runtime.set("pull", answer{run: func(context.Context, process.Invocation) {
		runtime.set("image inspect", answer{stdout: `[{"Id":"sha256:pulled"}]`})
	}})
	var log bytes.Buffer
	sandbox, err := newSandboxes(t, runtime, nil).Create(t.Context(), newJob(), &log)
	require.NoError(t, err)
	require.Equal(t, "sha256:pulled", sandbox.ImageDigest)
	require.Contains(t, log.String(), "pulling the image example.com/sandbox:1")
	require.Equal(t, [][]string{{"pull", "--quiet", "--", "example.com/sandbox:1"}}, runtime.commandsStartingWith("pull"), "an image is never read as a flag")

	none := newFakeRuntime()
	none.set("image inspect", missing)
	none.set("pull", answer{exit: 1, stderr: "pull access denied"})
	_, err = newSandboxes(t, none, nil).Create(t.Context(), newJob(), io.Discard)
	require.ErrorIs(t, err, model.ErrImageMissing)
	require.Empty(t, none.commandsStartingWith("create"))

	down := newFakeRuntime()
	down.set("image inspect", answer{exit: 1, stderr: "Cannot connect to the Docker daemon"})
	_, err = newSandboxes(t, down, nil).Create(t.Context(), newJob(), io.Discard)
	require.Error(t, err)
	require.NotErrorIs(t, err, model.ErrImageMissing, "a runtime that cannot be asked is no missing image")

	gone := newFakeRuntime()
	gone.set("create", answer{exit: 125, stderr: "the image went", run: func(context.Context, process.Invocation) {
		gone.set("image inspect", missing)
	}})
	_, err = newSandboxes(t, gone, nil).Create(t.Context(), newJob(), io.Discard)
	require.ErrorIs(t, err, model.ErrImageMissing, "an image removed between inspect and create is missing")

	refused := newFakeRuntime()
	refused.set("create", answer{exit: 125, stderr: "invalid mount config"})
	_, err = newSandboxes(t, refused, nil).Create(t.Context(), newJob(), io.Discard)
	require.ErrorIs(t, err, model.ErrSandboxNotStarted)
}

func TestRunClassifiesByTheContainersState(t *testing.T) {
	t.Parallel()
	cases := []classification{
		{name: "exit status 0", state: `{"Status":"exited","ExitCode":0,"StartedAt":"2026-12-03T01:00:00Z"}`, expected: model.Termination{Kind: model.TerminationExited}},
		{name: "exit status 3", state: `{"Status":"exited","ExitCode":3,"StartedAt":"2026-12-03T01:00:00Z"}`, start: answer{exit: 3}, expected: model.Termination{Kind: model.TerminationExited, ExitCode: 3}},
		{name: "killed for memory", state: `{"Status":"exited","ExitCode":137,"OOMKilled":true,"StartedAt":"2026-12-03T01:00:00Z"}`, expected: model.Termination{Kind: model.TerminationOutOfMemory, ExitCode: 137}},
		{
			name: "a command that is not in the image", state: `{"Status":"created","ExitCode":127,"Error":"exec: \"just\": executable file not found in $PATH","StartedAt":"0001-01-01T00:00:00Z"}`,
			start:    answer{exit: 1, stderr: "failed to create task"},
			expected: model.Termination{Kind: model.TerminationNotStarted, ExitCode: 127, Detail: "exec: \"just\": executable file not found in $PATH"},
		},
		{
			name: "output that claims the command did not start", state: `{"Status":"exited","ExitCode":127,"StartedAt":"2026-12-03T01:00:00Z"}`,
			start: answer{exit: 127, run: func(_ context.Context, invocation process.Invocation) {
				_, _ = io.WriteString(invocation.Stdout, "[FATAL tini (7)] exec just failed: No such file or directory\n")
			}},
			expected: model.Termination{Kind: model.TerminationExited, ExitCode: 127},
		},
		{
			name: "a child killed for memory", state: `{"Status":"exited","ExitCode":137,"StartedAt":"2026-12-03T01:00:00Z"}`,
			events: "create container-id\noom container-id\ndie container-id\n", expected: model.Termination{Kind: model.TerminationOutOfMemory, ExitCode: 137},
		},
		{
			name: "a kill for memory of a command that exited 0", state: `{"Status":"exited","ExitCode":0,"StartedAt":"2026-12-03T01:00:00Z"}`,
			events: "create container-id\noom container-id\ndie container-id\n", expected: model.Termination{Kind: model.TerminationOutOfMemory},
		},
		{
			name: "a kill for memory of a command over its timeout", state: `{"Status":"exited","ExitCode":137,"StartedAt":"2026-12-03T01:00:00Z"}`,
			timedOut: true, events: "create container-id\noom container-id\ndie container-id\n", expected: model.Termination{Kind: model.TerminationOutOfMemory, ExitCode: 137},
		},
		{
			// B63: the exited state decides; a stream that ends before the die changes nothing
			name: "events that end before the die", state: `{"Status":"exited","ExitCode":1,"StartedAt":"2026-12-03T01:00:00Z"}`,
			events: "create container-id\n", expected: model.Termination{Kind: model.TerminationExited, ExitCode: 1},
		},
		{name: "a container that never ran", state: `{"Status":"created","ExitCode":0,"StartedAt":"0001-01-01T00:00:00Z"}`, expected: model.Termination{Kind: model.TerminationNotStarted, Detail: "the container never ran"}},
		{name: "removed underneath", inspect: missingContainer, expected: model.Termination{Kind: model.TerminationLost, Detail: "the container was removed"}},
		{name: "timed out", state: `{"Status":"exited","ExitCode":143,"StartedAt":"2026-12-03T01:00:00Z"}`, timedOut: true, expected: model.Termination{Kind: model.TerminationTimedOut, ExitCode: 143}},
		{name: "removing", state: `{"Status":"removing","Running":false,"ExitCode":137,"StartedAt":"2026-12-03T01:00:00Z"}`, expected: model.Termination{Kind: model.TerminationLost, Detail: "the container is removing, not exited"}},
		{name: "dead", state: `{"Status":"dead","Running":false,"ExitCode":137,"StartedAt":"2026-12-03T01:00:00Z"}`, expected: model.Termination{Kind: model.TerminationLost, Detail: "the container is dead, not exited"}},
		{name: "still running", state: `{"Status":"running","Running":true,"StartedAt":"2026-12-03T01:00:00Z"}`, expected: model.Termination{Kind: model.TerminationLost, Detail: "the runtime stopped reporting the running container"}},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			runClassification(t, testCase)
		})
	}
}

// classification is one case of TestRunClassifiesByTheContainersState.
type classification struct {
	name     string
	state    string
	inspect  answer
	start    answer
	timedOut bool
	events   string
	expected model.Termination
}

func runClassification(t *testing.T, testCase classification) {
	t.Helper()
	runtime := newFakeRuntime()
	timer := &clock{}
	inspect := testCase.inspect
	if inspect.exit == 0 {
		inspect = answer{stdout: stateOf(testCase.state)}
	}
	runtime.set("container inspect", inspect)
	start := testCase.start
	own := start.run
	start.run = func(ctx context.Context, invocation process.Invocation) {
		if own != nil {
			own(ctx, invocation)
			return
		}
		_, _ = io.WriteString(invocation.Stdout, "output\n")
		if testCase.timedOut {
			timer.fire()
		}
	}
	runtime.set("start", start)
	events := testCase.events
	if events == "" && testCase.name != "events that end before the die" {
		events = "create container-id\ndie container-id\n"
	}
	runtime.set("events", answer{stdout: events})
	sandboxes := newSandboxes(t, runtime, timer)
	var log bytes.Buffer
	termination, err := sandboxes.Run(t.Context(), created(t, sandboxes), &log)
	require.NoError(t, err)
	require.Equal(t, testCase.expected, termination)
	if testCase.start.run == nil {
		require.Equal(t, "output\n", log.String())
	}
	if testCase.timedOut {
		require.Len(t, runtime.commandsStartingWith("stop"), 1, "the server stops a command at its timeout")
	}
}

func TestRunEndsCancelledWhenItsContextEnds(t *testing.T) {
	t.Parallel()
	runtime := newFakeRuntime()
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan struct{})
	runtime.set("start", answer{run: func(context.Context, process.Invocation) {
		cancel()
		<-stopped
	}})
	runtime.set("rm", answer{run: func(context.Context, process.Invocation) { close(stopped) }})
	sandboxes := newSandboxes(t, runtime, nil)
	termination, err := sandboxes.Run(ctx, created(t, sandboxes), io.Discard)
	require.NoError(t, err)
	require.Equal(t, model.TerminationCancelled, termination.Kind)
	require.Equal(t, [][]string{{"rm", "--force", "--volumes", "--", "container-id"}}, runtime.commandsStartingWith("rm"), "a cancel removes the container, started or not")

	cancelled, cancelBefore := context.WithCancel(t.Context())
	cancelBefore()
	before := newFakeRuntime()
	beforeSandboxes := newSandboxes(t, before, nil)
	termination, err = beforeSandboxes.Run(cancelled, created(t, beforeSandboxes), io.Discard)
	require.NoError(t, err)
	require.Equal(t, model.TerminationCancelled, termination.Kind)
	require.Empty(t, before.commandsStartingWith("start"), "a sandbox cancelled before its start never starts")
}

func TestRunFailsWhenTheRuntimeCannotBeAsked(t *testing.T) {
	t.Parallel()
	runtime := newFakeRuntime()
	runtime.set("container inspect", answer{exit: 1, stderr: "Cannot connect to the Docker daemon"})
	sandboxes := newSandboxes(t, runtime, nil)
	_, err := sandboxes.Run(t.Context(), created(t, sandboxes), io.Discard)
	require.ErrorContains(t, err, "Cannot connect")
}

func TestRemoveRemovesTheRunsContainersAndNetworks(t *testing.T) {
	t.Parallel()
	runtime := newFakeRuntime()
	sandboxes := newSandboxes(t, runtime, nil)
	run := uuid.New()
	require.NoError(t, sandboxes.Remove(t.Context(), run))
	require.Equal(t, [][]string{{"ps", "--all", "--quiet", "--filter", "label=builder.run=" + run.String(), "--filter", "label=builder.instance=test"}}, runtime.commandsStartingWith("ps"))
	require.Equal(t, [][]string{{"rm", "--force", "--volumes", "container-id"}}, runtime.commandsStartingWith("rm"))
	require.Equal(t, [][]string{{"network", "rm", "network-id"}}, runtime.commandsStartingWith("network", "rm"))

	empty := newFakeRuntime()
	empty.set("ps", answer{})
	empty.set("network ls", answer{})
	require.NoError(t, newSandboxes(t, empty, nil).Remove(t.Context(), run))
	require.Empty(t, empty.commandsStartingWith("rm"))

	broken := newFakeRuntime()
	broken.set("ps", answer{exit: 1, stderr: "daemon down"})
	require.Error(t, newSandboxes(t, broken, nil).Remove(t.Context(), run))
}

func TestNewNeedsItsOptions(t *testing.T) {
	t.Parallel()
	_, err := docker.New(&docker.Options{Runner: newFakeRuntime(), Program: "docker"})
	require.Error(t, err)
	_, err = docker.New(&docker.Options{Runner: newFakeRuntime(), Program: "docker", Instance: "test", CPUs: 1, MemoryBytes: 1 << 30, Processes: 1, TmpfsBytes: 1<<29 + 1})
	require.ErrorContains(t, err, "tmpfs", "more than half of the sandbox's memory (B70)")
}

func TestLeftoversAreTheIDsOfThisInstancesRunsAndOnlyTheyAreRemoved(t *testing.T) {
	t.Parallel()
	runtime := newFakeRuntime()
	first, second := uuid.New(), uuid.New()
	runtime.set("ps", answer{stdout: "c1 " + first.String() + "\nc2 " + second.String() + "\n"})
	runtime.set("network ls", answer{stdout: "n1 " + first.String() + "\nn2 not-a-run\n"})
	sandboxes := newSandboxes(t, runtime, nil)
	leftovers, err := sandboxes.Leftovers(t.Context())
	require.NoError(t, err)
	require.ElementsMatch(t, []model.Leftover{
		{Run: first, Containers: []string{"c1"}, Networks: []string{"n1"}},
		{Run: second, Containers: []string{"c2"}},
	}, leftovers)
	listed := strings.Join(runtime.commandsStartingWith("ps")[0], " ")
	require.Contains(t, listed, "--filter label=builder.instance=test", "another server's sandboxes are not this server's leftovers")

	byRun := map[uuid.UUID]model.Leftover{}
	for _, leftover := range leftovers {
		byRun[leftover.Run] = leftover
	}
	runtime.set("rm", answer{exit: 1, stderr: "Error response from daemon: No such container: c1"})
	require.NoError(t, sandboxes.RemoveLeftover(t.Context(), byRun[first]), "a leftover already gone is removed")
	require.Equal(t, [][]string{{"rm", "--force", "--volumes", "--", "c1"}}, runtime.commandsStartingWith("rm"), "by its id, never by the run's label")
	require.Equal(t, [][]string{{"network", "rm", "--force", "--", "n1"}}, runtime.commandsStartingWith("network", "rm"))
	runtime.set("rm", answer{exit: 1, stderr: "Error response from daemon: permission denied"})
	require.Error(t, sandboxes.RemoveLeftover(t.Context(), byRun[second]))
}

// The attachment can end a moment before the runtime records the exit: the state that is still
// running is read again after the container's next event, and that state decides (B63).
func TestAnExitRecordedAfterTheAttachmentIsWaitedForByItsEvent(t *testing.T) {
	t.Parallel()
	runtime := newFakeRuntime()
	late := answer{stdout: stateOf(`{"Status":"running","Running":true,"StartedAt":"2026-12-03T01:00:00Z"}`)}
	late.run = func(context.Context, process.Invocation) {
		runtime.set("container inspect", answer{stdout: stateOf(`{"Status":"exited","ExitCode":137,"OOMKilled":true,"StartedAt":"2026-12-03T01:00:00Z"}`)})
	}
	runtime.set("container inspect", late)
	sandboxes := newSandboxes(t, runtime, nil)
	termination, err := sandboxes.Run(t.Context(), created(t, sandboxes), io.Discard)
	require.NoError(t, err)
	require.Equal(t, model.Termination{Kind: model.TerminationOutOfMemory, ExitCode: 137}, termination)
}

// The verdict never waits for the die (B63): with the exit in the state and a stream that has not
// shown the die, Run returns at once.
func TestTheVerdictDoesNotWaitForTheDie(t *testing.T) {
	t.Parallel()
	runtime := newFakeRuntime()
	runtime.set("container inspect", answer{stdout: stateOf(`{"Status":"exited","ExitCode":0,"StartedAt":"2026-12-03T01:00:00Z"}`)})
	runtime.set("events", answer{run: func(ctx context.Context, invocation process.Invocation) {
		_, _ = io.WriteString(invocation.Stdout, "create container-id\n")
		<-ctx.Done() // the die comes late, or never
	}})
	sandboxes := newSandboxes(t, runtime, nil)
	began := time.Now()
	termination, err := sandboxes.Run(t.Context(), created(t, sandboxes), io.Discard)
	require.NoError(t, err)
	require.Equal(t, model.Termination{Kind: model.TerminationExited}, termination)
	require.Less(t, time.Since(began), 5*time.Second, "far below the 30 s bound of an event wait")
}

// created creates the sandbox of a fresh job, which opens its event stream, as Run needs.
func created(t *testing.T, sandboxes *docker.Sandboxes) model.Sandbox {
	t.Helper()
	sandbox, err := sandboxes.Create(t.Context(), newJob(), io.Discard)
	require.NoError(t, err)
	return sandbox
}

func TestAnEventStreamCutMidLineStillCounts(t *testing.T) {
	t.Parallel()
	runtime := newFakeRuntime()
	runtime.set("container inspect", answer{stdout: stateOf(`{"Status":"exited","ExitCode":137,"StartedAt":"2026-12-03T01:00:00Z"}`)})
	runtime.set("events", answer{run: func(_ context.Context, invocation process.Invocation) {
		for _, part := range []string{"cre", "ate container-id\noo", "m container-id\ndi", "e container-id\n"} {
			_, _ = io.WriteString(invocation.Stdout, part)
		}
	}})
	sandboxes := newSandboxes(t, runtime, nil)
	termination, err := sandboxes.Run(t.Context(), created(t, sandboxes), io.Discard)
	require.NoError(t, err)
	require.Equal(t, model.TerminationOutOfMemory, termination.Kind, "an oom split over two writes is an oom")
}

func TestACreateWhoseEventNeverComesDidNotStart(t *testing.T) {
	t.Parallel()
	runtime := newFakeRuntime()
	runtime.set("events", answer{stdout: "create an-earlier-container\noom container-id\n"})
	_, err := newSandboxes(t, runtime, nil).Create(t.Context(), newJob(), io.Discard)
	require.ErrorIs(t, err, model.ErrSandboxNotStarted, "a stream that never showed this container's create covers nothing")
}

func TestOnlyInspectsOwnAnswerTellsAnAbsence(t *testing.T) {
	t.Parallel()
	runtime := newFakeRuntime()
	// the CLI prints an empty list here too, and the daemon may answer other calls
	runtime.set("image inspect", answer{stdout: "[]", exit: 1, stderr: "Error response from daemon: permission denied"})
	_, err := newSandboxes(t, runtime, nil).Create(t.Context(), newJob(), io.Discard)
	require.Error(t, err)
	require.NotErrorIs(t, err, model.ErrImageMissing)
	require.Empty(t, runtime.commandsStartingWith("pull"), "nothing is pulled for an image the daemon never denied")
}

func TestTheEventsOfAnEarlierContainerOfTheSameNameDoNotCount(t *testing.T) {
	t.Parallel()
	runtime := newFakeRuntime()
	runtime.set("events", answer{stdout: "create earlier\noom earlier\ndie earlier\ncreate container-id\ndie container-id\n"})
	sandboxes := newSandboxes(t, runtime, nil)
	termination, err := sandboxes.Run(t.Context(), created(t, sandboxes), io.Discard)
	require.NoError(t, err)
	require.Equal(t, model.TerminationExited, termination.Kind, "an oom of another container with that name is not this one's")
}

// A removal whose answer was lost succeeds when tried again: the runtime then says the object is
// gone (F3 of the review, B66).
func TestALeftoverRemovalWhoseAnswerWasLostSucceedsWhenTriedAgain(t *testing.T) {
	t.Parallel()
	runtime := newFakeRuntime()
	leftover := model.Leftover{Run: uuid.New(), Containers: []string{"c1"}, Networks: []string{"n1"}}
	runtime.set("rm", answer{exit: 1, stderr: "error during connect: connection reset by peer"})
	runtime.set("network rm", answer{exit: 1, stderr: "error during connect: connection reset by peer"})
	sandboxes := newSandboxes(t, runtime, nil)
	require.Error(t, sandboxes.RemoveLeftover(t.Context(), leftover), "the lost answer")
	runtime.set("rm", answer{exit: 1, stderr: "Error response from daemon: No such container: c1"})
	runtime.set("network rm", answer{exit: 1, stderr: "Error response from daemon: network n1 not found"})
	require.NoError(t, sandboxes.RemoveLeftover(t.Context(), leftover), "gone is removed")
}

func TestAFailedCreateAnswersTheStepsItMeasured(t *testing.T) {
	t.Parallel()
	runtime := newFakeRuntime()
	runtime.set("network create", answer{exit: 1, stderr: "Error: network create failed"})
	measured, err := newSandboxes(t, runtime, nil).Create(t.Context(), newJob(), io.Discard)
	require.Error(t, err)
	require.False(t, measured.ImageReady.IsZero(), "the image was ready before the network failed (B8)")
	require.False(t, measured.NetworkCreated.IsZero(), "the failed network step's return is its boundary")
	require.True(t, measured.ContainerCreated.IsZero(), "a step never attempted has none")

	runtime = newFakeRuntime()
	runtime.set("image inspect", missing)
	runtime.set("pull", answer{exit: 1, stderr: "Error: pull access denied"})
	measured, err = newSandboxes(t, runtime, nil).Create(t.Context(), newJob(), io.Discard)
	require.Error(t, err)
	require.False(t, measured.ImageReady.IsZero(), "the failed image step's return is its boundary")
	require.True(t, measured.NetworkCreated.IsZero())

	runtime = newFakeRuntime()
	runtime.set("events", answer{stdout: "create an-earlier-container\n"})
	measured, err = newSandboxes(t, runtime, nil).Create(t.Context(), newJob(), io.Discard)
	require.ErrorIs(t, err, model.ErrSandboxNotStarted)
	require.False(t, measured.NetworkCreated.IsZero())
	require.False(t, measured.ContainerCreated.IsZero(), "the create's return is a boundary, failed or not")
}

func TestAnEngineReportsEveryMemoryKillFromTheMeasuredVersionOn(t *testing.T) {
	t.Parallel()
	for version, reports := range map[string]bool{
		"29.6.1": true, "29.6.2": true, "29.10.0": true, "30.0.0": true,
		"29.6.1+dfsg1": true, "29.6.1-0ubuntu3~24.04.2": true, "29.6.1-1": true, "29.6.2-rc1": true, "30.0.0-beta.1": true,
		"29.6.1-rc1": false, "29.6.1-beta.2": false, "29.6.0": false, "28.0.4": false, "29.5.9": false,
		"": false, "29.6": false, "abc.def.ghi": false, "29.6.x": false, "29.6.1garbage": false, "29.6.1\n": false, "v29.6.1": false, "29.6.1-": false,
	} {
		require.Equal(t, reports, docker.ReportsEveryMemoryKill(version), version)
	}
}

func TestTheEngineVersionIsTheServers(t *testing.T) {
	t.Parallel()
	runtime := newFakeRuntime()
	runtime.set("version", answer{stdout: "29.6.1\n"})
	version, err := newSandboxes(t, runtime, nil).EngineVersion(t.Context())
	require.NoError(t, err)
	require.Equal(t, "29.6.1", version)
	require.Equal(t, []string{"version", "--format", "{{.Server.Version}}"}, runtime.commandsStartingWith("version")[0])
}

// An attachment that fails before the recipe's deadline leaves the deadline armed while the
// executor waits for the exit: a container still running at the deadline is stopped and timed
// out, whatever it exits with afterwards (B63).
func TestTheDeadlineHoldsWhileTheExitIsAwaited(t *testing.T) {
	t.Parallel()
	runtime := newFakeRuntime()
	stopped := make(chan struct{})
	runtime.set("start", answer{exit: 1, stderr: "the attachment broke"})
	runtime.set("container inspect", answer{stdout: stateOf(`{"Status":"running","Running":true,"StartedAt":"2026-12-03T01:00:00Z"}`)})
	runtime.set("stop", answer{run: func(context.Context, process.Invocation) {
		runtime.set("container inspect", answer{stdout: stateOf(`{"Status":"exited","ExitCode":0,"StartedAt":"2026-12-03T01:00:00Z"}`)})
		close(stopped)
	}})
	runtime.set("events", answer{run: func(ctx context.Context, invocation process.Invocation) {
		_, _ = io.WriteString(invocation.Stdout, "create container-id\n")
		select {
		case <-stopped:
			_, _ = io.WriteString(invocation.Stdout, "die container-id\n")
		case <-ctx.Done():
		}
	}})
	sandboxes := newSandboxes(t, runtime, &clock{}) // the attachment's own timer never fires
	job := newJob()
	job.Timeout = 200 * time.Millisecond
	sandbox, err := sandboxes.Create(t.Context(), job, io.Discard)
	require.NoError(t, err)

	termination, err := sandboxes.Run(t.Context(), sandbox, io.Discard)

	require.NoError(t, err)
	require.Equal(t, model.Termination{Kind: model.TerminationTimedOut}, termination, "not green: it exited 0 only after its deadline")
	require.Len(t, runtime.commandsStartingWith("stop"), 1, "the container was stopped at the deadline")
}

// awaitedRun runs a sandbox whose attachment fails at once while the runtime first reports the
// container running and then each of later, one per inspect (the last one repeated); its event
// stream shows the create and then stays open without a die until ctx ends, unless closeAfter.
// awaited is how awaitedRun's job runs: its timeout, when the events stream closes without a die
// (zero: never), and, when set, what is called at the verdict's first state read, once the run saw
// the container running and waits for its exit.
type awaited struct {
	timeout, closeAfter time.Duration
	waiting             func()
}

// awaitedRun runs a job whose start's attachment breaks and waits for its exit.
func awaitedRun(ctx context.Context, t *testing.T, how awaited, later ...string) (model.Termination, *fakeRuntime) {
	timeout, closeAfter, waiting := how.timeout, how.closeAfter, how.waiting
	t.Helper()
	runtime := newFakeRuntime()
	runtime.set("start", answer{exit: 1, stderr: "the attachment broke"})
	states := append([]string{`{"Status":"running","Running":true,"StartedAt":"2026-12-03T01:00:00Z"}`}, later...)
	var next func(context.Context, process.Invocation)
	next = func(context.Context, process.Invocation) {
		if waiting != nil {
			// The verdict's first state read: the run saw the container running and waits for
			// its exit from here on.
			waiting()
			waiting = nil
		}
		if len(states) > 1 {
			states = states[1:]
		}
		runtime.set("container inspect", answer{stdout: stateOf(states[0]), run: next})
	}
	runtime.set("container inspect", answer{stdout: stateOf(states[0]), run: next})
	runtime.set("events", answer{run: func(streamContext context.Context, invocation process.Invocation) {
		_, _ = io.WriteString(invocation.Stdout, "create container-id\n")
		if closeAfter > 0 {
			time.Sleep(closeAfter) // the runtime closes the stream without a die
			return
		}
		<-streamContext.Done()
	}})
	sandboxes := newSandboxes(t, runtime, &clock{}) // the attachment's own timer never fires
	job := newJob()
	job.Timeout = timeout
	sandbox, err := sandboxes.Create(t.Context(), job, io.Discard)
	require.NoError(t, err)
	termination, err := sandboxes.Run(ctx, sandbox, io.Discard)
	require.NoError(t, err)
	return termination, runtime
}

// A stream that closes before the deadline without a die, and an exit the runtime stamped after
// the deadline: timed out by the runtime's own time, not green (B63).
func TestAnExitAfterTheDeadlineIsTimedOutByItsOwnTime(t *testing.T) {
	t.Parallel()
	termination, runtime := awaitedRun(t.Context(), t, awaited{timeout: 300 * time.Millisecond, closeAfter: 50 * time.Millisecond},
		`{"Status":"running","Running":true,"StartedAt":"2026-12-03T01:00:00Z"}`,
		`{"Status":"exited","ExitCode":0,"StartedAt":"2026-12-03T01:00:00Z","FinishedAt":"2999-01-01T00:00:00Z"}`)
	require.Equal(t, model.Termination{Kind: model.TerminationTimedOut}, termination)
	require.Empty(t, runtime.commandsStartingWith("stop"), "it had exited when the deadline came: nothing to stop")
}

// A container that exits before its deadline whose die never comes: at the deadline the state
// shows the exit, stamped before it, and the exit decides: green, nothing stopped (B63).
func TestAnExitBeforeTheDeadlineWithoutItsDieIsTheVerdict(t *testing.T) {
	t.Parallel()
	termination, runtime := awaitedRun(t.Context(), t, awaited{timeout: 200 * time.Millisecond},
		`{"Status":"exited","ExitCode":0,"StartedAt":"2026-12-03T01:00:00Z","FinishedAt":"2000-01-01T00:00:00Z"}`)
	require.Equal(t, model.Termination{Kind: model.TerminationExited}, termination)
	require.Empty(t, runtime.commandsStartingWith("stop"))
}

// The run's cancel or the server's stop ends the wait for the exit at once and removes the
// container, as every other cancel does.
func TestACancelEndsTheWaitForTheExit(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	began := time.Now()
	// The cancel comes with the verdict's first state read, so the run is inside the wait for the
	// exit when it sees it, not after a fixed 100 ms: a creation slower than that on a loaded host
	// cancelled the run before its start, with nothing to remove.
	termination, runtime := awaitedRun(ctx, t, awaited{timeout: time.Minute, waiting: cancel})
	require.Equal(t, model.Termination{Kind: model.TerminationCancelled}, termination)
	require.Less(t, time.Since(began), 5*time.Second, "not the 30 s bound")
	require.NotEmpty(t, runtime.commandsStartingWith("rm"), "the container is removed")
}

// The verdict's one bound covers every runtime call in it (B63): an inspect that never returns
// after the stream closed ends the run errored at the bound, and the run's cleanup goes on.
func TestARuntimeThatStopsAnsweringEndsTheRunAtTheBound(t *testing.T) {
	t.Parallel()
	runtime := newFakeRuntime()
	runtime.set("start", answer{exit: 1, stderr: "the attachment broke"})
	hanging := answer{exit: 1, stderr: "signal: killed", run: func(ctx context.Context, _ process.Invocation) { <-ctx.Done() }}
	runtime.set("container inspect", answer{
		stdout: stateOf(`{"Status":"running","Running":true,"StartedAt":"2026-12-03T01:00:00Z"}`),
		run:    func(context.Context, process.Invocation) { runtime.set("container inspect", hanging) },
	})
	runtime.set("events", answer{run: func(_ context.Context, invocation process.Invocation) {
		_, _ = io.WriteString(invocation.Stdout, "create container-id\n")
		time.Sleep(50 * time.Millisecond) // the runtime closes the stream without a die
	}})
	sandboxes, err := docker.New(&docker.Options{
		Runner: runtime, Program: "docker", Instance: "test", CPUs: 2, MemoryBytes: 1 << 30, Processes: 512,
		AfterFunc: (&clock{}).AfterFunc, ExitBound: 300 * time.Millisecond,
	})
	require.NoError(t, err)
	sandbox := created(t, sandboxes)
	began := time.Now()

	termination, err := sandboxes.Run(t.Context(), sandbox, io.Discard)

	require.NoError(t, err)
	require.Equal(t, model.Termination{Kind: model.TerminationLost, Detail: "the runtime stopped answering"}, termination)
	require.Less(t, time.Since(began), 10*time.Second, "the bound and the final read's 5 s, not the hanging inspect, ended it")
	require.NoError(t, sandboxes.Remove(t.Context(), sandbox.Job.Run), "the cleanup that follows still runs")
}

// An exit without its die inside the bound and before the deadline: the state read at the bound's
// end shows it, and the exit decides, green, not errored (B63).
func TestTheStateIsReadOnceMoreAtTheBound(t *testing.T) {
	t.Parallel()
	runtime := newFakeRuntime()
	runtime.set("start", answer{exit: 1, stderr: "the attachment broke"})
	runtime.set("container inspect", answer{
		stdout: stateOf(`{"Status":"running","Running":true,"StartedAt":"2026-12-03T01:00:00Z"}`),
		run: func(context.Context, process.Invocation) {
			runtime.set("container inspect", answer{stdout: stateOf(`{"Status":"exited","ExitCode":0,"StartedAt":"2026-12-03T01:00:00Z","FinishedAt":"2000-01-01T00:00:00Z"}`)})
		},
	})
	runtime.set("events", answer{run: func(ctx context.Context, invocation process.Invocation) {
		_, _ = io.WriteString(invocation.Stdout, "create container-id\n")
		<-ctx.Done() // the die never comes
	}})
	sandboxes, err := docker.New(&docker.Options{
		Runner: runtime, Program: "docker", Instance: "test", CPUs: 2, MemoryBytes: 1 << 30, Processes: 512,
		AfterFunc: (&clock{}).AfterFunc, ExitBound: 200 * time.Millisecond,
	})
	require.NoError(t, err)

	termination, err := sandboxes.Run(t.Context(), created(t, sandboxes), io.Discard) // the job's deadline is a minute away

	require.NoError(t, err)
	require.Equal(t, model.Termination{Kind: model.TerminationExited}, termination)
	require.Empty(t, runtime.commandsStartingWith("stop"))
}

// A deadline in the bound's last instants: the stop it orders is cut by the bound, the container
// still shows running, and the run is timed out (red), not errored (B63).
func TestADeadlineWhoseStopTheBoundCutsIsTimedOut(t *testing.T) {
	t.Parallel()
	runtime := newFakeRuntime()
	runtime.set("start", answer{exit: 1, stderr: "the attachment broke"})
	runtime.set("container inspect", answer{stdout: stateOf(`{"Status":"running","Running":true,"StartedAt":"2026-12-03T01:00:00Z"}`)})
	runtime.set("stop", answer{exit: 1, stderr: "signal: killed", run: func(ctx context.Context, _ process.Invocation) { <-ctx.Done() }})
	runtime.set("events", answer{run: func(ctx context.Context, invocation process.Invocation) {
		_, _ = io.WriteString(invocation.Stdout, "create container-id\n")
		<-ctx.Done()
	}})
	sandboxes, err := docker.New(&docker.Options{
		Runner: runtime, Program: "docker", Instance: "test", CPUs: 2, MemoryBytes: 1 << 30, Processes: 512,
		AfterFunc: (&clock{}).AfterFunc, ExitBound: 300 * time.Millisecond,
	})
	require.NoError(t, err)
	job := newJob()
	job.Timeout = 250 * time.Millisecond
	sandbox, err := sandboxes.Create(t.Context(), job, io.Discard)
	require.NoError(t, err)

	termination, err := sandboxes.Run(t.Context(), sandbox, io.Discard)

	require.NoError(t, err)
	require.Equal(t, model.Termination{Kind: model.TerminationTimedOut}, termination)
	require.Len(t, runtime.commandsStartingWith("stop"), 1)
}

// A kill for memory the stream showed, then the deadline's stop cut by the bound and the
// container still reported running: out_of_memory (errored), which comes before timed out (B63).
func TestAKillForMemoryComesBeforeTheDeadlinesStop(t *testing.T) {
	t.Parallel()
	runtime := newFakeRuntime()
	runtime.set("start", answer{exit: 1, stderr: "the attachment broke"})
	runtime.set("container inspect", answer{stdout: stateOf(`{"Status":"running","Running":true,"StartedAt":"2026-12-03T01:00:00Z"}`)})
	runtime.set("stop", answer{exit: 1, stderr: "signal: killed", run: func(ctx context.Context, _ process.Invocation) { <-ctx.Done() }})
	runtime.set("events", answer{run: func(ctx context.Context, invocation process.Invocation) {
		_, _ = io.WriteString(invocation.Stdout, "create container-id\noom container-id\n") // a child killed for memory
		<-ctx.Done()
	}})
	sandboxes, err := docker.New(&docker.Options{
		Runner: runtime, Program: "docker", Instance: "test", CPUs: 2, MemoryBytes: 1 << 30, Processes: 512,
		AfterFunc: (&clock{}).AfterFunc, ExitBound: 300 * time.Millisecond,
	})
	require.NoError(t, err)
	job := newJob()
	job.Timeout = 250 * time.Millisecond
	sandbox, err := sandboxes.Create(t.Context(), job, io.Discard)
	require.NoError(t, err)

	termination, err := sandboxes.Run(t.Context(), sandbox, io.Discard)

	require.NoError(t, err)
	require.Equal(t, model.Termination{Kind: model.TerminationOutOfMemory}, termination)
}

// M1's execution policy at the server's defaults (4 CPUs, 8 GiB, 4096 processes, a 4 GiB tmpfs,
// the workspace's and the log's default bounds, the caches) keeps its fingerprint byte for byte: a
// change here makes every stored green of M1 no answer (B74), so it must be one made on purpose.
func TestM1sDefaultPolicyKeepsItsFingerprint(t *testing.T) {
	t.Parallel()
	sandboxes, err := docker.New(&docker.Options{
		Runner: process.Exec{}, Program: "docker", Instance: "pinned", CPUs: 4, MemoryBytes: 8192 << 20, Processes: 4096, TmpfsBytes: 4096 << 20,
	})
	require.NoError(t, err)
	policy := model.ExecutionPolicy{
		Sandbox: sandboxes.Policy(), WorkspaceBytes: 2048 << 20, WorkspaceFiles: 200000, LogHead: 15 << 20, LogTail: 1 << 20, Caches: model.SandboxCaches,
	}
	require.Equal(t, "sha256:014b3a84285f5b13734c0a9e4f52dd933b3f89ed283766ec2ff87df5d8ce5327", policy.Fingerprint())
}
