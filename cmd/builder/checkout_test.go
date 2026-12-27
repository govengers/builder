package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent"
	"github.com/govengers/builder/internal/agent/checkout"
	"github.com/govengers/builder/internal/agent/containers"
	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/agent/hostshare"
	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/agent/runs"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/runlog"
)

// objectsAtHand is an object store that has every run's objects already.
type objectsAtHand struct{}

func (objectsAtHand) Fetch(context.Context, uuid.UUID, string, ...string) (string, error) {
	return "/nowhere", nil
}

func (objectsAtHand) Unpin(uuid.UUID, string) {}

func (objectsAtHand) Idle() ([]*hostshare.IdleStore, error) { return nil, nil }

func (objectsAtHand) RemoveReplaced(context.Context) error { return nil }

func (objectsAtHand) RemoveUnread(context.Context) error { return nil }

func (objectsAtHand) UnpinAllBut(context.Context, func(string) bool) error { return nil }

func (objectsAtHand) Load() error { return nil }

func (objectsAtHand) Repair(context.Context, uuid.UUID, string, string) error { return nil }

// runtimeBeforeTheContainer is a runtime whose image, network and container exist, and no more: a
// run ends at its workspace's checkout, which the container is made beside.
type runtimeBeforeTheContainer struct{}

func (runtimeBeforeTheContainer) Digest(context.Context, string) (string, error) {
	return "sha256:0000000000000000000000000000000000000000000000000000000000000000", nil
}

func (runtimeBeforeTheContainer) CreateNetwork(context.Context, string, map[string]string) error {
	return nil
}

func (runtimeBeforeTheContainer) RemoveNetwork(context.Context, string) error { return nil }

func (runtimeBeforeTheContainer) CreateContainer(context.Context, containers.ContainerSpec) (string, error) {
	return "container", nil
}
func (runtimeBeforeTheContainer) StartContainer(context.Context, string) error  { return nil }
func (runtimeBeforeTheContainer) KillContainer(context.Context, string) error   { return nil }
func (runtimeBeforeTheContainer) RemoveContainer(context.Context, string) error { return nil }
func (runtimeBeforeTheContainer) InspectContainer(context.Context, string) (containers.ContainerState, error) {
	return containers.ContainerState{}, containers.ErrNotFound
}

func (runtimeBeforeTheContainer) ListOwnContainers(context.Context) ([]containers.ContainerSummary, error) {
	return nil, nil
}

func (runtimeBeforeTheContainer) ListOwnNetworks(context.Context) ([]containers.NetworkSummary, error) {
	return nil, nil
}

func (runtimeBeforeTheContainer) CgroupDriver(context.Context) (string, string, error) {
	return "systemd", "2", nil
}

// A run on an agent that no welcome named the bounds of a workspace to ends errored at its
// checkout (B82, B92), and its sandbox is released (B88, B90).
func TestARunBeforeTheWorkspaceBoundsEndsErroredAtItsCheckout(t *testing.T) {
	t.Parallel()
	data, err := os.MkdirTemp("/tmp", "builder-") // short: a sandbox's runner socket lives below it
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(data) })
	logs, err := runlog.New(&runlog.Options{DataDirectory: filepath.Join(data, "agent")})
	require.NoError(t, err)
	store, err := hostshare.New(&hostshare.Options{DataDirectory: data, Home: t.TempDir(), Registerer: prometheus.NewRegistry()})
	require.NoError(t, err)
	workspaces, err := checkout.New(&checkout.Options{Store: store, Home: t.TempDir(), Bounds: &checkout.Bounds{}})
	require.NoError(t, err)
	executor, err := execute.New(execute.Options{
		DataDirectory: data, Shutdown: context.Background(), Instance: "instance-1", RunnerBinary: filepath.Join(data, "builder"), Runtime: runtimeBeforeTheContainer{},
		Cgroups: execute.Cgroups{Root: "/sys/fs/cgroup"}, Logs: logs, Checkout: workspaces,
	})
	require.NoError(t, err)
	executions := agent.ExecutionsOf(agent.ExecutionsOptions{Executor: executor, Runtime: runtimeBeforeTheContainer{}, Objects: objectsAtHand{}, Limits: protocol.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64}, ProbeImage: "example.com/agent:1"})
	execution := executions.Execute(t.Context(), protocol.Assign{
		Type: protocol.TypeAssign, Kind: protocol.KindCommand, Assignment: uuid.New(), Fence: 1, Project: uuid.New(), Image: "example.com/sandbox:1", Command: []string{"true"}, Timeout: 60,
	}, func(time.Time) {})
	require.Equal(t, "errored", execution.Outcome.Verdict)
	require.Equal(t, "the sandbox could not be prepared: the leader named no workspace bounds; upgrade the server before its agents", execution.Outcome.Summary)
	var stages map[string]int64
	require.NoError(t, json.Unmarshal(execution.Stages, &stages))
	require.Contains(t, stages, "fetch", "the objects were fetched before the claim")
	release, err := execution.Release(t.Context())
	require.NoError(t, err)
	require.NotEmpty(t, release.Sandbox)
}

// TestMain lets this test binary be the fetch's supervisor, as the agent's own binary is.
func TestMain(m *testing.M) {
	if len(os.Args) > 2 && os.Args[1] == "agent" && os.Args[2] == hostshare.SupervisorCommand {
		os.Exit(runAgent(os.Args[2:], os.Stderr))
	}
	os.Exit(m.Run())
}

// git runs git in gitDirectory (none: no repository) with input and answers its trimmed output.
func git(t *testing.T, gitDirectory, input string, arguments ...string) string {
	t.Helper()
	if gitDirectory != "" {
		arguments = append([]string{"--git-dir=" + gitDirectory}, arguments...)
	}
	command := exec.CommandContext(t.Context(), "git", arguments...)
	command.Stdin = strings.NewReader(input)
	command.Env = append(os.Environ(), "GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@example.com", "GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@example.com")
	output, err := command.CombinedOutput()
	require.NoError(t, err, "git %v: %s", arguments, output)
	return strings.TrimSpace(string(output))
}

// stored is the store that takes the project's fetches: where a pin nobody holds reads.
func stored(t *testing.T, objects hostshare.Objects, project uuid.UUID) string {
	t.Helper()
	store, ok := objects.(*hostshare.Store)
	require.True(t, ok)
	directory, err := store.Source(t.Context(), project, "none")
	require.NoError(t, err)
	return directory
}

// unpinsSeen says each pin that was unpinned.
type unpinsSeen struct {
	hostshare.Objects
	seen chan string
}

func (u *unpinsSeen) Unpin(project uuid.UUID, pin string) {
	u.Objects.Unpin(project, pin)
	u.seen <- pin
}

// A run's commit is fetched from the server's repository into the agent's real store before its
// checkout starts, which finds the commit's tree there; the pin is gone once the run ended and the
// objects stay (B80, B92, B99).
func TestARunsCommitIsInTheStoreBeforeItsCheckout(t *testing.T) {
	t.Parallel()
	data, err := os.MkdirTemp("/tmp", "builder-")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(data) })
	project := uuid.New()
	repository := filepath.Join(data, "git", project.String()+".git")
	git(t, "", "", "init", "--quiet", "--bare", repository)
	for _, name := range []string{"builder-collection.gate", "builder-collection.lock"} { // the server's, as it makes them (B117)
		require.NoError(t, os.WriteFile(filepath.Join(repository, name), nil, 0o644)) //nolint:gosec // G306: the agent reads them
	}
	blob := git(t, repository, "the tree's file\n", "hash-object", "-w", "--stdin")
	tree := git(t, repository, "100644 blob "+blob+"\tfile.txt\n", "mktree")
	commit := git(t, repository, "", "commit-tree", tree, "-m", "the run's commit")

	objects, err := objectStore(filepath.Join(data, "agent", "home"), &agentSettings{dataDirectory: data}, prometheus.NewRegistry())
	require.NoError(t, err)
	logs, err := runlog.New(&runlog.Options{DataDirectory: filepath.Join(data, "agent")})
	require.NoError(t, err)
	foundTree, event := "", (*wideevent.Event)(nil)
	said := make(chan map[string]any, 8)
	end := context.CancelFunc(func() {}) // what the checkout does to its own execution
	executor, err := execute.New(execute.Options{
		DataDirectory: data, Shutdown: context.Background(), Instance: "instance-1", RunnerBinary: filepath.Join(data, "builder"),
		Runtime: runtimeBeforeTheContainer{}, Cgroups: execute.Cgroups{Root: "/sys/fs/cgroup"}, Logs: logs,
		Checkout: func(ctx context.Context, assignment execute.Assignment, _ string) error {
			event = wideevent.FromContext(ctx)
			end()
			event.Err("checkout.error", errors.New(strings.Repeat("x", 1<<20)))
			foundTree = git(t, stored(t, objects, assignment.Project), "", "rev-parse", assignment.Commit+"^{tree}")
			return &execute.SummaryError{Summary: "the test's checkout ends here", Err: errors.New("enough")}
		},
	})
	require.NoError(t, err)
	run := uuid.New()
	unpinned := &unpinsSeen{Objects: objects, seen: make(chan string, 1)}
	unpins := agent.NewUnpinner(unpinned, nil)
	unpinning, stop := context.WithCancel(t.Context())
	defer stop()
	go func() { _ = unpins.Run(unpinning) }()
	executions := agent.ExecutionsOf(agent.ExecutionsOptions{
		Executor: executor, Runtime: runtimeBeforeTheContainer{}, Objects: objects, Unpins: unpins,
		Limits: protocol.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64}, ProbeImage: "example.com/agent:1",
		Emitter: wideevent.EmitterFunc(func(emitted *wideevent.Event) { said <- emitted.FieldsMap() }),
	})
	execution := executions.Execute(t.Context(), protocol.Assign{
		Type: protocol.TypeAssign, Kind: protocol.KindCommand, Assignment: run, Fence: 1, Project: project, Commit: commit, Tree: tree, Image: "example.com/sandbox:1",
		Command: []string{"true"}, Timeout: 60,
	}, func(time.Time) {})

	require.Equal(t, "the test's checkout ends here", execution.Outcome.Summary)
	require.Equal(t, tree, foundTree, "the checkout found the commit's tree in the store")
	require.NotNil(t, event, "the checkout says what it has to on the execution's event")
	fields := <-said
	require.Equal(t, "agent.execution", fields["name"])
	require.Equal(t, wideevent.OutcomeFailure, fields["outcome"])
	require.Len(t, fields["checkout"].(map[string]any)["error"], 4<<10, "a long error is cut")
	var stages map[string]int64
	require.NoError(t, json.Unmarshal(execution.Stages, &stages))
	require.Contains(t, stages, "fetch")
	pins := "refs/pins/" + run.String() + "-1/" // the pair's pin (B92)
	require.NotEmpty(t, git(t, stored(t, objects, project), "", "for-each-ref", pins), "the fetch pinned the pair")
	_, err = execution.Release(t.Context())
	require.NoError(t, err)
	select {
	case pin := <-unpinned.seen:
		require.Equal(t, run.String()+"-1", pin)
	case <-time.After(10 * time.Second):
		require.Fail(t, "the release had no background unpin of a run whose checkout failed")
	}
	require.Equal(t, "the tree's file", git(t, stored(t, objects, project), "", "cat-file", "blob", blob), "the objects stay until a prune")

	// A fetch that fails says why on the event, of which the run's summary names only the kind.
	executions.Execute(t.Context(), protocol.Assign{
		Type: protocol.TypeAssign, Kind: protocol.KindCommand, Assignment: uuid.New(), Fence: 1, Project: uuid.New(), Commit: commit, Tree: tree, Image: "example.com/sandbox:1",
		Command: []string{"true"}, Timeout: 60,
	}, func(time.Time) {})
	fields = <-said
	require.Contains(t, fields["fetch"].(map[string]any)["error"], "hostshare: ", "the cause, not the summary")

	// An execution its caller ended errors too, and is no failure.
	ended, cancel := context.WithCancel(t.Context())
	defer cancel()
	end = cancel
	cancelled := executions.Execute(ended, protocol.Assign{
		Type: protocol.TypeAssign, Kind: protocol.KindCommand, Assignment: uuid.New(), Fence: 1, Project: project, Commit: commit, Tree: tree, Image: "example.com/sandbox:1",
		Command: []string{"true"}, Timeout: 60,
	}, func(time.Time) {})
	require.Equal(t, string(model.VerdictErrored), cancelled.Outcome.Verdict)
	fields = <-said
	require.Equal(t, wideevent.OutcomeSuccess, fields["outcome"])
	require.Equal(t, true, fields["execution"].(map[string]any)["ended_by_caller"])
}

// removalsThatWait is a runtime whose network removals wait for their context, and record the
// ones that ended.
type removalsThatWait struct {
	runtimeBeforeTheContainer
	removed chan string
}

func (r removalsThatWait) RemoveNetwork(ctx context.Context, name string) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(100 * time.Millisecond): // a slow removal that ends
		r.removed <- name
		return nil
	}
}

// summaryRefused is refusedCheckout's summary.
const summaryRefused = "the tree cannot be written"

// refusedCheckout is a checkout that writes nothing and refuses.
func refusedCheckout(context.Context, execute.Assignment, string) error {
	return &execute.SummaryError{Summary: summaryRefused, Err: errors.New("refused")}
}

// executedUntilItsCheckout is one run on an agent whose shutdown context is shutdown, ended by a
// refused checkout with its sandbox's network made: its execution, to release.
func executedUntilItsCheckout(shutdown context.Context, t *testing.T, runtime execute.Runtime) runs.Execution {
	t.Helper()
	data, err := os.MkdirTemp("/tmp", "builder-")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(data) })
	logs, err := runlog.New(&runlog.Options{DataDirectory: filepath.Join(data, "agent")})
	require.NoError(t, err)
	executor, err := execute.New(execute.Options{
		DataDirectory: data, Instance: "instance-1", RunnerBinary: filepath.Join(data, "builder"), Runtime: runtime,
		Cgroups: execute.Cgroups{Root: "/sys/fs/cgroup"}, Logs: logs, Checkout: refusedCheckout, Shutdown: shutdown,
	})
	require.NoError(t, err)
	return agent.ExecutionsOf(agent.ExecutionsOptions{Executor: executor, Runtime: runtime, Objects: objectsAtHand{}, Limits: protocol.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64}, ProbeImage: "example.com/agent:1"}).Execute(
		t.Context(), protocol.Assign{Type: protocol.TypeAssign, Kind: protocol.KindCommand, Assignment: uuid.New(), Fence: 1, Project: uuid.New(), Image: "example.com/sandbox:1", Timeout: 60},
		func(time.Time) {})
}

// A sandbox's removal runs on the agent's shutdown context, through the adapter and the executor:
// a cancelled caller (a run settled, the self-fence) does not cut it, and the release answers
// only once it is done; the agent's shutdown ends it within its bound, what is left stays for
// the next start (B86).
func TestARemovalEndsWithTheShutdownAlone(t *testing.T) {
	t.Parallel()
	t.Run("a cancelled caller", func(t *testing.T) {
		t.Parallel()
		runtime := removalsThatWait{removed: make(chan string, 4)}
		execution := executedUntilItsCheckout(t.Context(), t, runtime)
		cancelled, cancel := context.WithCancel(t.Context())
		cancel()
		_, err := execution.Release(cancelled)
		require.NoError(t, err, "the removal went on and ended")
		require.Len(t, runtime.removed, 1)
	})
	t.Run("the shutdown", func(t *testing.T) {
		t.Parallel()
		runtime := removalsThatWait{removed: make(chan string, 4)}
		shutdown, shut := context.WithCancel(t.Context())
		execution := executedUntilItsCheckout(shutdown, t, runtime)
		shut()
		began := time.Now()
		_, err := execution.Release(t.Context())
		require.Error(t, err, "the network is left for the next start")
		require.Less(t, time.Since(began), 2*time.Second, "the release kept the shutdown's bound")
		require.Empty(t, runtime.removed)
	})
}

// objectsWithASlowRemoval fetch at once and remove only when their context ends, as the removal of
// a large store takes its time; asked says each removal begun, unpinned each pin let go.
type objectsWithASlowRemoval struct {
	objectsAtHand
	asked    chan struct{}
	unpinned chan string
}

func (o objectsWithASlowRemoval) Unpin(_ uuid.UUID, pin string) { o.unpinned <- pin }

func (o objectsWithASlowRemoval) RemoveUnread(ctx context.Context) error {
	o.asked <- struct{}{}
	<-ctx.Done()
	return ctx.Err()
}

// No run waits for a removal, neither its verdict nor its release, which lets the pin go and frees
// the slot at once (B92, B146).
func TestAVerdictDoesNotWaitForItsUnpin(t *testing.T) {
	t.Parallel()
	data, err := os.MkdirTemp("/tmp", "builder-")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(data) })
	logs, err := runlog.New(&runlog.Options{DataDirectory: filepath.Join(data, "agent")})
	require.NoError(t, err)
	objects := objectsWithASlowRemoval{asked: make(chan struct{}, 4), unpinned: make(chan string, 4)}
	unpins := agent.NewUnpinner(objects, nil)
	unpinning, stop := context.WithCancel(t.Context())
	defer stop()
	go func() { _ = unpins.Run(unpinning) }()
	executor, err := execute.New(execute.Options{
		DataDirectory: data, Shutdown: context.Background(), Instance: "instance-1", RunnerBinary: filepath.Join(data, "builder"),
		Runtime: runtimeBeforeTheContainer{}, Cgroups: execute.Cgroups{Root: "/sys/fs/cgroup"}, Logs: logs,
		Checkout: agent.UnpinningCheckout(unpins, refusedCheckout),
	})
	require.NoError(t, err)
	began := time.Now()
	run := uuid.New()
	execution := agent.ExecutionsOf(agent.ExecutionsOptions{
		Executor: executor, Runtime: runtimeBeforeTheContainer{}, Objects: objects, Unpins: unpins,
		Limits: protocol.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64}, ProbeImage: "example.com/agent:1",
	}).Execute(t.Context(), protocol.Assign{Type: protocol.TypeAssign, Kind: protocol.KindCommand, Assignment: run, Fence: 1, Project: uuid.New(), Image: "example.com/sandbox:1", Timeout: 60},
		func(time.Time) {})
	require.Less(t, time.Since(began), time.Minute, "the verdict came without the removal, which never ends by itself")
	require.Equal(t, summaryRefused, execution.Outcome.Summary)
	began = time.Now()
	_, err = execution.Release(t.Context())
	require.NoError(t, err)
	require.Less(t, time.Since(began), time.Minute, "the release frees the slot without the removal, which never ends by itself")
	require.Equal(t, run.String()+"-1", <-objects.unpinned, "the release let the pair's pin go")
	select {
	case <-objects.asked:
	case <-time.After(5 * time.Second):
		require.Fail(t, "the release had no removal in the background")
	}
}

// A run assigned while a collection holds the project's repository waits for the window and runs;
// a fetch cut while it waits names the maintenance, never a path of the agent's host (B117).
func TestAFetchWaitsOutACollectionsWindow(t *testing.T) {
	t.Parallel()
	data, err := os.MkdirTemp("/tmp", "builder-")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(data) })
	project := uuid.New()
	repository := filepath.Join(data, "git", project.String()+".git")
	git(t, "", "", "init", "--quiet", "--bare", repository)
	for _, name := range []string{"builder-collection.gate", "builder-collection.lock"} {
		require.NoError(t, os.WriteFile(filepath.Join(repository, name), nil, 0o644)) //nolint:gosec // G306: the agent reads them
	}
	blob := git(t, repository, "x\n", "hash-object", "-w", "--stdin")
	tree := git(t, repository, "100644 blob "+blob+"\tx.txt\n", "mktree")
	commit := git(t, repository, "", "commit-tree", tree, "-m", "c")
	gate, err := os.OpenFile(filepath.Join(repository, "builder-collection.gate"), os.O_RDWR, 0) //nolint:gosec // G304: the test's own lock file
	require.NoError(t, err)
	require.NoError(t, syscall.Flock(int(gate.Fd()), syscall.LOCK_EX)) // a collection's window
	go func() {
		time.Sleep(1500 * time.Millisecond) //nolint:forbidigo // the window's length
		_ = gate.Close()
	}()
	objects, err := objectStore(filepath.Join(data, "agent", "home"), &agentSettings{dataDirectory: data}, prometheus.NewRegistry())
	require.NoError(t, err)
	logs, err := runlog.New(&runlog.Options{DataDirectory: filepath.Join(data, "agent")})
	require.NoError(t, err)
	executor, err := execute.New(execute.Options{
		DataDirectory: data, Shutdown: context.Background(), Instance: "instance-1", RunnerBinary: filepath.Join(data, "builder"),
		Runtime: runtimeBeforeTheContainer{}, Cgroups: execute.Cgroups{Root: "/sys/fs/cgroup"}, Logs: logs, Checkout: refusedCheckout,
	})
	require.NoError(t, err)
	execution := agent.ExecutionsOf(agent.ExecutionsOptions{Executor: executor, Runtime: runtimeBeforeTheContainer{}, Objects: objects, Limits: protocol.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64}, ProbeImage: "example.com/agent:1"}).Execute(
		t.Context(), protocol.Assign{Type: protocol.TypeAssign, Kind: protocol.KindCommand, Assignment: uuid.New(), Fence: 1, Project: project, Commit: commit, Tree: tree, Image: "example.com/sandbox:1", Timeout: 60},
		func(time.Time) {})
	require.Equal(t, summaryRefused, execution.Outcome.Summary, "fetched after the window, on to the checkout")
	_, err = execution.Release(t.Context())
	require.NoError(t, err)
}
