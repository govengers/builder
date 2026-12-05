//go:build docker

package docker

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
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
	"github.com/govengers/builder/internal/agent/engine"
	agentexecute "github.com/govengers/builder/internal/agent/execute"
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
			var event protocol.RunEvent
			switch {
			case frameType == protocol.TypeStarted && json.Unmarshal(data, &event) == nil && event.Run == assign.Run:
				leader.started <- struct{}{}
			case frameType == protocol.TypeFinished:
				var finished protocol.Finished
				if json.Unmarshal(data, &finished) == nil {
					leader.finished <- finished
					_ = conn.WriteJSON(protocol.Settled{Type: protocol.TypeSettled, Run: finished.Run, Fence: finished.Fence, State: "finished"})
				}
			}
		}
	}))
	t.Cleanup(leader.server.Close)
	return leader
}

// objectsAtHand is an object store that has every run's objects already: the checkout writes an
// empty workspace and reads none.
type objectsAtHand struct{}

func (objectsAtHand) Fetch(context.Context, uuid.UUID, string, ...string) (string, error) {
	return "", nil
}
func (objectsAtHand) Unpin(context.Context, uuid.UUID, string) error { return nil }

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
		Type: protocol.TypeAssign, Run: run, Fence: 1, Seq: 1, Project: uuid.New(), Image: image,
		Command: []string{"sh", "-c", command}, Timeout: 60,
	})
	seen := &eventsSeen{}
	instance := uuid.New()
	emitter := wideevent.EmitterFunc(func(*wideevent.Event) {})
	host, err := agent.NewHost(&agent.HostOptions{
		ServerURL: leader.server.URL, Key: "a key", DockerSocket: dockerSocket, Runs: 1, Limits: limits, Version: "test",
		Emitter: emitter, Registerer: telemetry.NewRegistry(), Namespace: "builder", StopBound: 5 * time.Second,
		Store: agent.NewFileStore(filepath.Join(data, "agent"), emitter),
		Executions: func(identity agent.Identity, runtime *engine.Engine) (agent.Executions, error) {
			executor, err := agentexecute.New(agentexecute.Options{
				DataDirectory: data, Instance: identity.Instance.String(), RunnerBinary: binaries.builder, Runtime: runtime,
				Cgroups: agentexecute.Cgroups{Root: "/sys/fs/cgroup"}, Logs: logs, Labels: map[string]string{"builder.test": "1"},
				Checkout: func(_ context.Context, _ agentexecute.Assignment, workspace string) error {
					return os.Chmod(workspace, 0o777) //nolint:gosec // G302: the sandbox's user writes it
				},
			})
			if err != nil {
				return nil, err
			}
			seen.Executions = agent.ExecutionsOf(executor, objectsAtHand{}, limits)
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
		left := dockerCommand(t, "ps", "--all", "--quiet", "--filter", filter) + dockerCommand(t, "network", "ls", "--quiet", "--filter", filter)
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

// A sandbox killed from the host ends its run by the runtime's die event, which the Host routes
// from its event stream to the executor: the verdict comes well before the slow path's 30 s
// bound (B88).
func TestAContainerKilledFromTheHostEndsItsRunThroughTheHostsEvents(t *testing.T) {
	t.Parallel()
	var container string
	var killed time.Time
	finished, seen := hostedRun(t, protocol.Limits{CPUs: 1, Memory: 256 << 20, Processes: 128}, "sleep 300", func(instance string) {
		container = dockerCommand(t, "ps", "--quiet", "--no-trunc", "--filter", "label=builder.agent="+instance)
		require.NotEmpty(t, container)
		killed = time.Now()
		dockerCommand(t, "kill", "--signal", "KILL", container)
	})
	require.Equal(t, "errored", finished.Outcome.Verdict, finished.Outcome.Summary)
	require.Less(t, time.Since(killed), 25*time.Second, "the die event ended the wait, not its 30 s bound")
	died, _ := seen.seen()
	require.Contains(t, died, container, "the Host routed the die event to the executor")
}

// A job past its memory limit is errored "killed for memory" through the Host, and every die and
// oom event the daemon sent for its container reached the executor through the Host's routing.
// The daemon sends an oom event on most kills but not all (B88: 3 of 20 on Docker 28 came
// without), so the test asks the daemon which events it sent rather than expecting one.
func TestAJobPastItsMemoryEndsThroughTheHostsEvents(t *testing.T) {
	t.Parallel()
	began := time.Now()
	finished, seen := hostedRun(t, protocol.Limits{CPUs: 1, Memory: 32 << 20, Processes: 128}, "tail /dev/zero; exit 0", nil)
	require.Equal(t, "errored", finished.Outcome.Verdict, finished.Outcome.Summary)
	require.Equal(t, agentexecute.SummaryKilledForMemory, finished.Outcome.Summary)
	died, oom := seen.seen()
	require.Len(t, died, 1, "the Host routed the die event to the executor")
	sent := dockerCommand(t, "events", "--since", began.Format(time.RFC3339Nano), "--until", time.Now().Format(time.RFC3339Nano),
		"--filter", "container="+died[0], "--filter", "event=oom", "--format", "{{.Actor.ID}}")
	if sent == "" {
		t.Log("daemon sent no oom (B88)")
		return
	}
	require.Contains(t, oom, died[0], "the daemon's oom event reached the executor through the Host")
	t.Log("daemon sent oom: routed")
}
