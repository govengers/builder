package agent_test

import (
	"context"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/govengers/telemetry"
	"github.com/govengers/telemetry/health"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent"
	"github.com/govengers/builder/internal/agent/checkout"
	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/testapplication"
)

// A drained agent that holds nothing ends by itself, without an error, and the fleet's record has
// no slot of it.
func TestADrainedAgentEnds(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true}) // the dispatch answers a drain
	_, key := application.IssueAgentKey(t, "agent-drained")
	runtimeSocket, _ := runtimeAnswering(t)
	recorded := newEvents()
	registry := telemetry.NewRegistry()
	drain := make(chan struct{})
	host, err := agent.NewHost(&agent.HostOptions{
		Architecture: architecture, WorkspaceBounds: &checkout.Bounds{}, Drain: drain,
		ServerURL: application.Server.URL, Key: key, Runtime: dockerAt(runtimeSocket), Runs: 2,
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
	defer cancel()
	ended := make(chan error, 1)
	go func() { ended <- running.Run(ctx) }()
	started := &started{address: listener.Addr().String(), events: recorded}
	require.Eventually(t, func() bool { status, _ := started.get(t, health.ReadinessRoute); return status == http.StatusOK },
		liveness, 50*time.Millisecond)

	close(drain)
	select {
	case err := <-ended:
		require.NoError(t, err)
	case <-time.After(liveness):
		t.Fatal("the drained agent did not end")
	}
	require.True(t, host.Drained())
	recorded.await(t, "agent.drain")
	client := application.Client(t, testapplication.AdminKey)
	require.Eventually(t, func() bool { // written after the agent's answer, so maybe after its end
		list, err := client.GetAgents(t.Context())
		return err == nil && len(list.Items) == 1 && list.Items[0].Capacity == 0
	}, liveness, 50*time.Millisecond)
}

// A drain cut short by the agent's stop is none: the agent does not say it drained (B153).
func TestADrainCutShortIsNotDrained(t *testing.T) {
	t.Parallel()
	// an idle dispatch never answers a drain
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true, OnAgents: true})
	_, key := application.IssueAgentKey(t, "agent-drained")
	runtimeSocket, _ := runtimeAnswering(t)
	recorded := newEvents()
	registry := telemetry.NewRegistry()
	drain := make(chan struct{})
	host, err := agent.NewHost(&agent.HostOptions{
		Architecture: architecture, WorkspaceBounds: &checkout.Bounds{}, Drain: drain,
		ServerURL: application.Server.URL, Key: key, Runtime: dockerAt(runtimeSocket), Runs: 2,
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
	defer cancel()
	ended := make(chan error, 1)
	go func() { ended <- running.Run(ctx) }()
	started := &started{address: listener.Addr().String(), events: recorded}
	require.Eventually(t, func() bool { status, _ := started.get(t, health.ReadinessRoute); return status == http.StatusOK },
		liveness, 50*time.Millisecond)

	close(drain)
	select {
	case err := <-ended:
		t.Fatal("the agent ended without an answer to its drain", err)
	case <-time.After(time.Second):
	}
	cancel()
	require.NoError(t, <-ended)
	require.False(t, host.Drained())
}
