package agent_test

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/govengers/telemetry"
	"github.com/govengers/telemetry/health"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent"
	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/agent/socket"
	"github.com/govengers/builder/internal/controller"
	"github.com/govengers/builder/internal/testapplication"
)

// runtimeAnswering is an Engine API on a unix socket that answers pings and holds an event stream
// open; its stop makes the runtime silent.
func runtimeAnswering(t *testing.T) (string, func()) {
	t.Helper()
	directory, err := os.MkdirTemp("/tmp", "runtime") // a unix socket's path is short
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(directory) })
	path := filepath.Join(directory, "engine.sock")
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", path)
	require.NoError(t, err)
	server := &http.Server{ReadHeaderTimeout: time.Second, Handler: http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Api-Version", "1.47")
		switch {
		case strings.HasSuffix(request.URL.Path, "/_ping"):
			_, _ = writer.Write([]byte("OK"))
		case strings.HasSuffix(request.URL.Path, "/events"):
			writer.Header().Set("Content-Type", "application/json")
			writer.WriteHeader(http.StatusOK)
			writer.(http.Flusher).Flush()
			<-request.Context().Done()
		default:
			http.NotFound(writer, request)
		}
	})}
	go func() { _ = server.Serve(listener) }()
	stop := func() { _ = server.Close() }
	t.Cleanup(stop)
	return path, stop
}

// The agent connects to the leading server with its key, says hello as its session with its
// limits and slots, and is ready once its socket is up and its runtime answers (B82, B101).
func TestTheAgentConnectsAndIsReadyWithItsRuntime(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		Idle: true, AgentRhythm: controller.AgentRhythm{HelloTimeout: 2 * time.Second, IdleTimeout: 2 * time.Second, PingInterval: 200 * time.Millisecond},
	})
	_, key := application.IssueAgentKey(t, "agent-1")
	runtimeSocket, silence := runtimeAnswering(t)
	recorded := newEvents()
	registry := telemetry.NewRegistry()
	host, err := agent.NewHost(&agent.HostOptions{
		ServerURL: application.Server.URL, Key: key, DockerSocket: runtimeSocket, Runs: 2,
		Limits: protocol.Limits{CPUs: 2, Memory: 1 << 30, Processes: 512}, Version: "test", Emitter: recorded.emitter(),
		Registerer: registry, Namespace: "builder",
		Rhythm: socket.Rhythm{PingInterval: 200 * time.Millisecond, IdleTimeout: time.Second, BackoffFirst: 50 * time.Millisecond, BackoffCap: 400 * time.Millisecond},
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
	ended := make(chan error, 1)
	go func() { ended <- running.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		require.NoError(t, <-ended, "the agent stops without an error")
	})
	started := &started{address: listener.Addr().String(), events: recorded}

	require.Eventually(t, func() bool { status, _ := started.get(t, health.ReadinessRoute); return status == http.StatusOK },
		10*time.Second, 50*time.Millisecond, "ready: its socket up, its runtime answering")
	session := fmt.Sprint(field(recorded.await(t, "startup.agent"), "agent", "session"))
	list, err := application.Client(t, testapplication.AdminKey).GetAgents(t.Context())
	require.NoError(t, err)
	require.Len(t, list.Items, 1)
	require.Equal(t, session, list.Items[0].Session.String(), "the hello carries the process's session")
	require.Positive(t, list.Items[0].Generation)

	silence()
	require.Eventually(t, func() bool {
		status, body := started.get(t, health.ReadinessRoute)
		return status == http.StatusServiceUnavailable && strings.Contains(body, `"runtime":"failed"`)
	}, 10*time.Second, 50*time.Millisecond, "not ready once the runtime is silent")
}
