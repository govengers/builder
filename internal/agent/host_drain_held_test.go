package agent_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/govengers/telemetry"
	"github.com/govengers/telemetry/health"
	"github.com/stretchr/testify/require"

	"github.com/google/uuid"
	"github.com/govengers/builder/internal/agent"
	"github.com/govengers/builder/internal/agent/checkout"
	"github.com/govengers/builder/internal/agent/containers"
	"github.com/govengers/builder/internal/agent/pods"
	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/agent/runs"
	"github.com/govengers/builder/internal/testapplication"
)

// sayingRuntime is a runtime under which a drained agent stays, as the pods' one: it keeps what
// the agent said, and fails the first time it is asked to say each thing.
type sayingRuntime struct {
	containers.Runtime

	mutex  sync.Mutex
	asked  []bool
	saying []bool
	// marked is whether its pod was marked before the agent started; reads counts the looks.
	marked bool
	reads  int
	// denied answers every write but the awayFirst ones, unreadable every look.
	denied, unreadable error
	awayFirst          int
	// panics makes every write panic.
	panics bool
}

func (r *sayingRuntime) DrainAsked(context.Context) (bool, error) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.reads++
	if r.unreadable != nil {
		return false, r.unreadable
	}
	if r.reads == 1 {
		return false, errors.New("the API server is away")
	}
	return r.marked, nil
}

func (r *sayingRuntime) SayDrained(_ context.Context, drained bool) error {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	first := !slices.Contains(r.asked, drained)
	r.asked = append(r.asked, drained)
	if r.panics {
		panic("the mark's client is broken")
	}
	if len(r.asked) <= r.awayFirst {
		return errors.New("the API server is away")
	}
	if r.denied != nil {
		return r.denied
	}
	if first {
		return errors.New("the API server is away")
	}
	r.saying = append(r.saying, drained)
	return nil
}

func (r *sayingRuntime) said() []bool {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	return slices.Clone(r.saying)
}

// Under a runtime that would start it again a drained agent does not end: it says that it drains
// and then that it is drained, stays without a slot and ends at its stop as a drained one (B153).
func TestADrainedAgentStaysWhereItWouldBeStartedAgain(t *testing.T) {
	t.Parallel()
	drain := make(chan struct{})
	sandboxes := &sayingRuntime{}
	staying := startStaying(t, sandboxes, drain)
	require.Empty(t, sandboxes.said(), "nothing is said of an agent nobody drains")

	close(drain)
	require.Eventually(t, func() bool { return slices.Equal(sandboxes.said(), []bool{false, true}) }, liveness, 50*time.Millisecond)
	select {
	case err := <-staying.ended:
		t.Fatal("the drained agent ended without its stop", err)
	case <-time.After(time.Second):
	}
	require.True(t, staying.host.Drained())
	status, _ := staying.started.get(t, health.ReadinessRoute)
	require.Equal(t, http.StatusOK, status, "it stays ready: an unready pod would hold the StatefulSet's update back")
	require.Eventually(t, staying.slots(t), liveness, 50*time.Millisecond)

	staying.stop()
	require.NoError(t, <-staying.ended)
	require.True(t, staying.host.Drained(), "its stop ends it with a drained agent's exit code")
}

// An agent whose pod is marked, its container started again in the same pod, drains from its
// hello on: it takes no run although nobody signalled it (B153).
func TestARestartedAgentOfAMarkedPodStaysDrained(t *testing.T) {
	t.Parallel()
	sandboxes := &sayingRuntime{marked: true}
	staying := startStaying(t, sandboxes, nil)

	require.Eventually(t, func() bool { return slices.Equal(sandboxes.said(), []bool{false, true}) }, liveness, 50*time.Millisecond)
	require.True(t, staying.host.Drained())
	require.Eventually(t, staying.slots(t), liveness, 50*time.Millisecond)
	staying.stop()
	require.NoError(t, <-staying.ended)
}

// staying is a host under a sayingRuntime that serves, and its stop.
type staying struct {
	host        *agent.Host
	application *testapplication.Application
	started     *started
	ended       chan error
	stop        context.CancelFunc
}

func startStaying(t *testing.T, sandboxes *sayingRuntime, drain <-chan struct{}) staying {
	t.Helper()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true})
	_, key := application.IssueAgentKey(t, "agent-held")
	started := runStaying(t, sandboxes, drain, application.Server.URL, key)
	require.Eventually(t, func() bool {
		status, _ := started.started.get(t, health.ReadinessRoute)
		return status == http.StatusOK
	},
		liveness, 50*time.Millisecond)
	started.application = application
	return started
}

// runStaying runs a host under sandboxes against serverURL until its stop.
func runStaying(t *testing.T, sandboxes *sayingRuntime, drain <-chan struct{}, serverURL, key string) staying {
	t.Helper()
	runtimeSocket, _ := runtimeAnswering(t)
	recorded := newEvents()
	registry := telemetry.NewRegistry()
	host, err := agent.NewHost(&agent.HostOptions{
		Architecture: architecture, WorkspaceBounds: &checkout.Bounds{}, Drain: drain,
		ServerURL: serverURL, Key: key, Runs: 2,
		Runtime: func(instance string) (containers.Runtime, error) {
			client, err := dockerAt(runtimeSocket)(instance)
			sandboxes.Runtime = client
			return sandboxes, err
		},
		Limits: protocol.Limits{CPUs: 2, Memory: 1 << 30, Processes: 512}, Version: "test", Emitter: recorded.emitter(),
		Registerer: registry, Namespace: "builder", Executions: fakeExecutionsOf(greenRuns{}, nil), Store: newMemoryStore(),
	})
	require.NoError(t, err)
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	running, err := agent.New(&agent.Options{
		DataDirectory: t.TempDir(), MetricsListener: listener, Registry: registry, Emitter: recorded.emitter(), Version: "test",
		Checks: host.Checks(), Start: host.Start,
	})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	t.Cleanup(cancel)
	ended := make(chan error, 1)
	go func() { ended <- running.Run(ctx) }()
	started := &started{address: listener.Addr().String(), events: recorded}
	return staying{host: host, started: started, ended: ended, stop: cancel}
}

func (s staying) slots(t *testing.T) func() bool {
	client := s.application.Client(t, testapplication.AdminKey)
	return func() bool {
		list, err := client.GetAgents(t.Context())
		return err == nil && len(list.Items) == 1 && list.Items[0].Capacity == 0
	}
}

// A mark that may never be written does not hold the drain: the agent gives its slots up, is
// drained, and says at the first refusal what is wrong (B153).
func TestADeniedMarkDoesNotHoldTheDrain(t *testing.T) {
	t.Parallel()
	drain := make(chan struct{})
	sandboxes := &sayingRuntime{denied: fmt.Errorf("%w: it needs patch on pods", pods.ErrForbidden)}
	staying := startStaying(t, sandboxes, drain)

	close(drain)

	require.Eventually(t, staying.host.Drained, liveness, 50*time.Millisecond)
	require.Eventually(t, staying.slots(t), liveness, 50*time.Millisecond)
	staying.started.events.await(t, "agent.drain_mark_failing")
	staying.stop()
	require.NoError(t, <-staying.ended)
}

// A missing right that shows only after another failure is said too (B153).
func TestARightMissedAfterAnotherFailureIsSaid(t *testing.T) {
	t.Parallel()
	drain := make(chan struct{})
	sandboxes := &sayingRuntime{awayFirst: 1, denied: fmt.Errorf("%w: it needs patch on pods", pods.ErrForbidden)}
	staying := startStaying(t, sandboxes, drain)

	close(drain)

	require.Eventually(t, func() bool {
		return slices.ContainsFunc(staying.started.events.named("agent.drain_mark_failing"), func(fields map[string]any) bool {
			return strings.Contains(fmt.Sprint(fields), "needs patch on pods")
		})
	}, liveness, 50*time.Millisecond)
	staying.stop()
	require.NoError(t, <-staying.ended)
}

// named answers every event named name so far.
func (e *events) named(name string) []map[string]any {
	e.mutex.Lock()
	defer e.mutex.Unlock()
	var found []map[string]any
	for _, fields := range e.fields {
		if fields["name"] == name {
			found = append(found, fields)
		}
	}
	return found
}

// A panic while the mark is written is reported and ends neither the drain nor the agent
// (CON-001).
func TestAPanickingMarkDoesNotEndTheAgent(t *testing.T) {
	t.Parallel()
	drain := make(chan struct{})
	sandboxes := &sayingRuntime{panics: true}
	staying := startStaying(t, sandboxes, drain)

	close(drain)

	require.Eventually(t, staying.host.Drained, liveness, 50*time.Millisecond)
	staying.started.events.await(t, "agent.drain_mark_panicked")
	require.Eventually(t, staying.slots(t), liveness, 50*time.Millisecond)
	staying.stop()
	require.NoError(t, <-staying.ended)
}

// The first hello of a restarted agent of a marked pod offers no slot and says that it drains:
// the leader gives it nothing, not for a moment (B153).
func TestTheFirstHelloOfAMarkedPodsAgentSaysDraining(t *testing.T) {
	t.Parallel()
	hellos := make(chan protocol.Hello, 1)
	upgrader := websocket.Upgrader{Subprotocols: []string{protocol.Subprotocol}}
	leader := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		conn, err := upgrader.Upgrade(writer, request, nil)
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		var hello protocol.Hello
		if conn.ReadJSON(&hello) != nil {
			return
		}
		select {
		case hellos <- hello:
		default:
		}
		_ = conn.WriteJSON(protocol.Welcome{Type: protocol.TypeWelcome, Epoch: 1, Generation: 1, GraceSeconds: 75})
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}))
	t.Cleanup(leader.Close)

	alone := runStaying(t, &sayingRuntime{marked: true}, nil, leader.URL, "bld_key")

	hello := testapplication.Receive(t, hellos, testapplication.AwaitDeadline, "the first hello")
	require.Zero(t, hello.Capacity.Free)
	require.True(t, hello.Capacity.Draining)
	alone.stop()
	require.NoError(t, testapplication.Receive(t, alone.ended, testapplication.AwaitDeadline, "the agent ended"))
}

// A read of the mark that is forbidden ends the start: waiting grants no right.
func TestAForbiddenReadOfTheMarkEndsTheStart(t *testing.T) {
	t.Parallel()
	sandboxes := &sayingRuntime{unreadable: fmt.Errorf("%w: it needs get on pods", pods.ErrForbidden)}

	alone := runStaying(t, sandboxes, nil, "http://127.0.0.1:1", "bld_key")

	require.ErrorIs(t, testapplication.Receive(t, alone.ended, testapplication.AwaitDeadline, "the start ended"), pods.ErrForbidden)
}

// While the API server is away the agent waits, says so, and its stop ends it as a stop does.
func TestAStopEndsTheWaitForTheMarkAsAStop(t *testing.T) {
	t.Parallel()
	sandboxes := &sayingRuntime{unreadable: errors.New("the API server is away")}
	alone := runStaying(t, sandboxes, nil, "http://127.0.0.1:1", "bld_key")
	alone.started.events.await(t, "agent.drain_read_failing")

	alone.stop()

	require.NoError(t, testapplication.Receive(t, alone.ended, testapplication.AwaitDeadline, "the start ended"))
}

// What the machine says in its first hello is set before the socket starts: a restarted agent of a
// marked pod is draining by the end of its restore (B153).
func TestARestoreOfAMarkedPodsAgentDrainsItsMachine(t *testing.T) {
	t.Parallel()
	recorded := newEvents()
	machine, err := runs.New(runs.Options{
		Runs: 2, Executor: struct{ runs.Executor }{}, Store: newMemoryStore(), Emitter: recorded.emitter(),
		Send: func(int64, any) error { return nil },
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		machine.Close()
		machine.Wait()
	})

	_, err = agent.RestoreUnder(t.Context(), recorded.emitter(), &sayingRuntime{marked: true}, machine)

	require.NoError(t, err)
	require.True(t, machine.Hello(uuid.New(), "test", protocol.Limits{}).Capacity.Draining)
}
