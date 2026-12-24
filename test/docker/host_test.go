//go:build docker

package docker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/govengers/telemetry"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent"
	"github.com/govengers/builder/internal/agent/checkout"
	"github.com/govengers/builder/internal/agent/containers"
	agentexecute "github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/agent/hostshare"
	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/agent/socket"
	"github.com/govengers/builder/internal/client/docker"
	"github.com/govengers/builder/internal/runlog"
)

// leaderOfOneRun is a leader of one connection: it welcomes the agent, assigns it one run,
// settles its finished and keeps what the agent reported.
type leaderOfOneRun struct {
	server   *httptest.Server
	started  chan struct{}
	finished chan protocol.Finished
}

func newLeaderOfOneRun(t *testing.T, assign protocol.Assign) *leaderOfOneRun {
	t.Helper()
	leader := &leaderOfOneRun{started: make(chan struct{}, 1), finished: make(chan protocol.Finished, 1)}
	var once sync.Once
	upgrader := websocket.Upgrader{Subprotocols: []string{protocol.Subprotocol}}
	leader.server = httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		conn, err := upgrader.Upgrade(writer, request, nil)
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		first := false
		once.Do(func() { first = true })
		if !first {
			return
		}
		if _, _, err := conn.ReadMessage(); err != nil { // the hello
			return
		}
		_ = conn.WriteJSON(protocol.Welcome{Type: protocol.TypeWelcome, Epoch: 1, Generation: 1, GraceSeconds: 75})
		_ = conn.WriteJSON(assign)
		for {
			_, data, err := conn.ReadMessage()
			if err != nil {
				return
			}
			frameType, _ := protocol.TypeOf(data)
			var event protocol.AssignmentEvent
			switch {
			case frameType == protocol.TypeStarted && json.Unmarshal(data, &event) == nil && event.Assignment == assign.Assignment:
				leader.started <- struct{}{}
			case frameType == protocol.TypeFinished:
				var finished protocol.Finished
				if json.Unmarshal(data, &finished) == nil {
					leader.finished <- finished
					_ = conn.WriteJSON(protocol.Settled{Type: protocol.TypeSettled, Assignment: finished.Assignment, Fence: finished.Fence, State: "finished"})
				}
			}
		}
	}))
	t.Cleanup(leader.server.Close)
	return leader
}

// filesAtHand is the server's files on this host: a put file is copied aside by its hash.
type filesAtHand struct{ directory string }

func (f filesAtHand) Put(_ context.Context, _ uuid.UUID, _, path string, _ bool) (string, error) {
	content, err := os.ReadFile(path) //nolint:gosec // G304: the test's own build
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(content)
	hash := hex.EncodeToString(sum[:])
	return hash, os.WriteFile(filepath.Join(f.directory, hash), content, 0o600) //nolint:gosec // G703: the test's directory and a hex hash
}

func (f filesAtHand) Get(_ context.Context, _ uuid.UUID, hash, destination string, _ bool) error {
	content, err := os.ReadFile(filepath.Join(f.directory, hash)) //nolint:gosec // G304: the test's own files
	if err != nil {
		return hostshare.ErrNoFile
	}
	return os.WriteFile(destination, content, 0o700) //nolint:gosec // G306: executable
}

// objectsAtHand is an object store that has every run's objects already: the checkout writes an
// empty workspace and reads none.
type objectsAtHand struct{}

func (objectsAtHand) Fetch(context.Context, uuid.UUID, string, ...string) (string, error) {
	return "", nil
}
func (objectsAtHand) Unpin(uuid.UUID, string) {}

func (objectsAtHand) Idle() ([]*hostshare.IdleStore, error) { return nil, nil }

func (objectsAtHand) RemoveReplaced(context.Context) error { return nil }

func (objectsAtHand) RemoveUnread(context.Context) error { return nil }

func (objectsAtHand) UnpinAllBut(context.Context, func(string) bool) error { return nil }

func (objectsAtHand) Load() error { return nil }

func (objectsAtHand) Repair(context.Context, uuid.UUID, string, string) error { return nil }

// eventsSeen are the Executions the Host builds, with the die and oom events the Host routed to
// them recorded.
type eventsSeen struct {
	agent.Executions
	mutex sync.Mutex
	died  []string
	oom   []string
}

func (e *eventsSeen) ContainerDied(containerID string) {
	e.mutex.Lock()
	e.died = append(e.died, containerID)
	e.mutex.Unlock()
	e.Executions.ContainerDied(containerID)
}

func (e *eventsSeen) ContainerOOM(containerID string) {
	e.mutex.Lock()
	e.oom = append(e.oom, containerID)
	e.mutex.Unlock()
	e.Executions.ContainerOOM(containerID)
}

func (e *eventsSeen) seen() (died, oom []string) {
	e.mutex.Lock()
	defer e.mutex.Unlock()
	return slices.Clone(e.died), slices.Clone(e.oom)
}

// hostedRun runs one assignment through the agent's Host as it is wired (W8e): the leader's
// socket, the state machine, W8f's executor on the Host's own runtime client, whose event stream
// the Host routes. The checkout writes an empty workspace, so the command runs. during is called
// once the runner acknowledged the command's start, with the agent's instance.
func hostedRun(t *testing.T, limits protocol.Limits, command string, during func(instance string)) (protocol.Finished, *eventsSeen) {
	t.Helper()
	binaries := buildRunnerBinaries(t)
	data := sharedDirectory(t)
	dockerSocket, err := docker.EngineSocket(os.Environ())
	require.NoError(t, err)
	dockerCommand(t, "pull", "--quiet", image)
	logs, err := runlog.New(&runlog.Options{DataDirectory: filepath.Join(data, "agent")})
	require.NoError(t, err)
	run := uuid.New()
	leader := newLeaderOfOneRun(t, protocol.Assign{
		Type: protocol.TypeAssign, Kind: protocol.KindCommand, Assignment: run, Fence: 1, Seq: 1, Project: uuid.New(), Image: image,
		Command: []string{"sh", "-c", command}, Timeout: 60,
	})
	seen := &eventsSeen{}
	instance := uuid.New()
	emitter := wideevent.EmitterFunc(func(*wideevent.Event) {})
	host, err := agent.NewHost(&agent.HostOptions{
		Architecture:    architecture,
		WorkspaceBounds: &checkout.Bounds{},
		ServerURL:       leader.server.URL, Key: "a key", Runtime: dockerAt(dockerSocket), Runs: 1, Limits: limits, Version: "test",
		Emitter: emitter, Registerer: telemetry.NewRegistry(), Namespace: "builder", StopBound: 5 * time.Second,
		Store: agent.NewFileStore(filepath.Join(data, "agent"), emitter),
		Executions: func(shutdown context.Context, identity agent.Identity, sandboxes containers.Runtime) (agent.Executions, error) {
			executor, err := agentexecute.New(agentexecute.Options{
				DataDirectory: data, Instance: identity.Instance.String(), RunnerBinary: binaries.builder, Runtime: sandboxes,
				Cgroups: agentexecute.Cgroups{Root: "/sys/fs/cgroup"}, Logs: logs, Labels: map[string]string{"builder.test": "1"}, Shutdown: shutdown,
				Checkout: func(_ context.Context, _ agentexecute.Assignment, workspace string) error {
					return os.Chmod(workspace, 0o777) //nolint:gosec // G302: the sandbox's user writes it
				},
			})
			if err != nil {
				return nil, err
			}
			seen.Executions = agent.ExecutionsOf(agent.ExecutionsOptions{Executor: executor, Runtime: sandboxes, Objects: objectsAtHand{}, Limits: limits, ProbeImage: image}) // the probe of B88 on this daemon
			return seen, nil
		},
		Rhythm: socket.Rhythm{PingInterval: 200 * time.Millisecond, IdleTimeout: 2 * time.Second, BackoffFirst: 50 * time.Millisecond, BackoffCap: 400 * time.Millisecond},
	})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	ended := make(chan error, 1)
	go func() { ended <- host.Start(ctx, agent.Identity{Instance: instance, Session: uuid.New()}) }()
	t.Cleanup(func() {
		cancel()
		require.NoError(t, <-ended)
		filter := "label=builder.agent=" + instance.String()
		left := dockerAfterTheTest(t, "ps", "--all", "--quiet", "--filter", filter) + dockerAfterTheTest(t, "network", "ls", "--quiet", "--filter", filter)
		require.Empty(t, strings.TrimSpace(left), "the release removes the sandbox's container and network")
	})
	select {
	case <-leader.started:
	case <-time.After(2 * time.Minute):
		t.Fatal("the run did not start")
	}
	if during != nil {
		during(instance.String())
	}
	select {
	case finished := <-leader.finished:
		return finished, seen
	case <-time.After(2 * time.Minute):
		t.Fatal("no verdict came")
		return protocol.Finished{}, nil
	}
}

// dockerAfterTheTest runs a command line in a test's cleanup, whose context ended already.
func dockerAfterTheTest(t *testing.T, arguments ...string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	output, err := exec.CommandContext(ctx, "docker", arguments...).CombinedOutput()
	require.NoError(t, err, "docker %v: %s", arguments, output)
	return strings.TrimSpace(string(output))
}

// sandboxOf is the container of the agent's one sandbox of a project (the start check's probe
// carries no project), running or not.
func sandboxOf(t *testing.T, instance string) string {
	t.Helper()
	container := dockerCommand(t, "ps", "--all", "--quiet", "--no-trunc", "--filter", "label=builder.agent="+instance, "--filter", "label=builder.project")
	require.NotEmpty(t, container)
	return container
}

// awaitDied waits for the container's die event to reach the executor through the Host: a killed
// sandbox ends through its runner's connection first, its die comes up to 21 s later (B88).
func awaitDied(t *testing.T, seen *eventsSeen, container string) {
	t.Helper()
	require.Eventually(t, func() bool {
		died, _ := seen.seen()
		return slices.Contains(died, container)
	}, 30*time.Second, 50*time.Millisecond, "the Host routed the die event to the executor")
}

// A sandbox killed from the host ends its run errored, and the runtime's die event reaches the
// executor through the Host's event stream (B88).
func TestAContainerKilledFromTheHostEndsItsRunThroughTheHostsEvents(t *testing.T) {
	t.Parallel()
	var container string
	finished, seen := hostedRun(t, protocol.Limits{CPUs: 1, Memory: 256 << 20, Processes: 128}, "sleep 300", func(instance string) {
		container = sandboxOf(t, instance)
		dockerCommand(t, "kill", "--signal", "KILL", container)
	})
	require.Equal(t, "errored", finished.Outcome.Verdict, finished.Outcome.Summary)
	awaitDied(t, seen, container)
}

// A job past its memory limit is errored "killed for memory" through the Host, and every die and
// oom event the daemon sent for its container reached the executor through the Host's routing.
// The daemon sends an oom event on most kills but not all (B88: 3 of 20 on Docker 28 came
// without), so the test asks the daemon which events it sent rather than expecting one.
func TestAJobPastItsMemoryEndsThroughTheHostsEvents(t *testing.T) {
	t.Parallel()
	began := time.Now()
	var container string
	finished, seen := hostedRun(t, protocol.Limits{CPUs: 1, Memory: 32 << 20, Processes: 128}, "tail /dev/zero; exit 0", func(instance string) {
		container = sandboxOf(t, instance)
	})
	require.Equal(t, "errored", finished.Outcome.Verdict, finished.Outcome.Summary)
	require.Equal(t, agentexecute.SummaryKilledForMemory, finished.Outcome.Summary)
	awaitDied(t, seen, container)
	sent := dockerCommand(t, "events", "--since", began.Format(time.RFC3339Nano), "--until", time.Now().Format(time.RFC3339Nano),
		"--filter", "container="+container, "--filter", "event=oom", "--format", "{{.Actor.ID}}")
	if sent == "" {
		t.Log("daemon sent no oom (B88)")
		return
	}
	require.Eventually(t, func() bool {
		_, oom := seen.seen()
		return slices.Contains(oom, container)
	}, 10*time.Second, 50*time.Millisecond, "the daemon's oom event reached the executor through the Host")
	t.Log("daemon sent oom: routed")
}

// architecture is what the agent's hello names (B130): this host's own, at its baseline.
var architecture = func() protocol.Architecture {
	architecture, err := agent.HostArchitecture("v1", "v8.0")
	if err != nil {
		panic(err)
	}
	return architecture
}()
