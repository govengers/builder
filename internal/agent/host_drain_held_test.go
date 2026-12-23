package agent_test

import (
	"context"
	"errors"
	"net"
	"net/http"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/govengers/telemetry"
	"github.com/govengers/telemetry/health"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent"
	"github.com/govengers/builder/internal/agent/checkout"
	"github.com/govengers/builder/internal/agent/containers"
	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/testapplication"
)

// sayingRuntime is a runtime under which a drained agent stays, as the pods' one: it keeps what
// the agent said, and fails the first time it is asked to say each thing.
type sayingRuntime struct {
	containers.Runtime

	mutex  sync.Mutex
	asked  []bool
	saying []bool
}

func (r *sayingRuntime) SayDrained(_ context.Context, drained bool) error {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	first := !slices.Contains(r.asked, drained)
	r.asked = append(r.asked, drained)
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

// Under a runtime that would start it again a drained agent does not end: it takes back the mark
// of an earlier drain, and once drained says so, stays without a slot and ends at its stop as a
// drained one (B153).
func TestADrainedAgentStaysWhereItWouldBeStartedAgain(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true})
	_, key := application.IssueAgentKey(t, "agent-held")
	runtimeSocket, _ := runtimeAnswering(t)
	recorded := newEvents()
	registry := telemetry.NewRegistry()
	drain := make(chan struct{})
	sandboxes := &sayingRuntime{}
	host, err := agent.NewHost(&agent.HostOptions{
		Architecture: architecture, WorkspaceBounds: &checkout.Bounds{}, Drain: drain,
		ServerURL: application.Server.URL, Key: key, Runs: 2,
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
	defer cancel()
	ended := make(chan error, 1)
	go func() { ended <- running.Run(ctx) }()
	started := &started{address: listener.Addr().String(), events: recorded}
	require.Eventually(t, func() bool { status, _ := started.get(t, health.ReadinessRoute); return status == http.StatusOK },
		liveness, 50*time.Millisecond)
	require.Eventually(t, func() bool { return slices.Equal(sandboxes.said(), []bool{false}) }, liveness, 50*time.Millisecond)

	close(drain)
	require.Eventually(t, func() bool { return slices.Equal(sandboxes.said(), []bool{false, true}) }, liveness, 50*time.Millisecond)
	select {
	case err := <-ended:
		t.Fatal("the drained agent ended without its stop", err)
	case <-time.After(time.Second):
	}
	require.True(t, host.Drained())
	status, _ := started.get(t, health.ReadinessRoute)
	require.Equal(t, http.StatusOK, status, "it stays ready: an unready pod would hold the StatefulSet's update back")
	client := application.Client(t, testapplication.AdminKey)
	require.Eventually(t, func() bool {
		list, err := client.GetAgents(t.Context())
		return err == nil && len(list.Items) == 1 && list.Items[0].Capacity == 0
	}, liveness, 50*time.Millisecond)

	cancel()
	require.NoError(t, <-ended)
	require.True(t, host.Drained(), "its stop ends it with a drained agent's exit code")
}
