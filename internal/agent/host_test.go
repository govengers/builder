package agent_test

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/telemetry"
	"github.com/govengers/telemetry/health"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent"
	"github.com/govengers/builder/internal/agent/checkout"
	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/agent/socket"
	"github.com/govengers/builder/internal/controller"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
)

// runtimeAnswering is an Engine API on a unix socket that answers pings and holds an event stream
// open; its stop makes the runtime silent.
func runtimeAnswering(t *testing.T) (string, func()) {
	t.Helper()
	path, stop, _ := runtimeCounting(t)
	return path, stop
}

// runtimeCounting is runtimeAnswering that also counts the event streams opened.
func runtimeCounting(t *testing.T) (string, func(), *atomic.Int32) {
	t.Helper()
	return runtimeStreaming(t, true)
}

// runtimeWithoutEvents is a runtime that answers but never opens an event stream.
func runtimeWithoutEvents(t *testing.T) string {
	t.Helper()
	path, _, _ := runtimeStreaming(t, false)
	return path
}

// runtimeStreaming is a runtime that answers its ping and opens event streams if streams says so,
// else refuses them; it counts the streams asked for.
func runtimeStreaming(t *testing.T, streams bool) (string, func(), *atomic.Int32) {
	t.Helper()
	id := &atomic.Pointer[string]{}
	id.Store(new(runtimeImageID))
	return runtimeOfImage(t, streams, id)
}

// runtimeOfImage is runtimeStreaming whose every image is the id id holds when it is asked.
func runtimeOfImage(t *testing.T, streams bool, id *atomic.Pointer[string]) (string, func(), *atomic.Int32) {
	t.Helper()
	var asked atomic.Int32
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
			asked.Add(1)
			if !streams {
				http.Error(writer, "the daemon is busy", http.StatusInternalServerError)
				return
			}
			writer.Header().Set("Content-Type", "application/json")
			writer.WriteHeader(http.StatusOK)
			writer.(http.Flusher).Flush()
			<-request.Context().Done()
		case strings.Contains(request.URL.Path, "/images/") && strings.HasSuffix(request.URL.Path, "/json"):
			writer.Header().Set("Content-Type", "application/json")
			_, _ = writer.Write([]byte(`{"Id":"` + *id.Load() + `"}`)) // every image is the same one
		default:
			http.NotFound(writer, request)
		}
	})}
	go func() { _ = server.Serve(listener) }()
	stop := func() { _ = server.Close() }
	t.Cleanup(stop)
	return path, stop, &asked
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
		Architecture:    architecture,
		WorkspaceBounds: &checkout.Bounds{},
		ServerURL:       application.Server.URL, Key: key, Runtime: dockerAt(runtimeSocket), Runs: 2,
		Limits: protocol.Limits{CPUs: 2, Memory: 1 << 30, Processes: 512}, Version: "test", Emitter: recorded.emitter(),
		Registerer: registry, Namespace: "builder", Executions: fakeExecutionsOf(greenRuns{}, nil), Store: newMemoryStore(),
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
		liveness, 50*time.Millisecond, "ready: its socket up, its runtime answering")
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
	}, liveness, 50*time.Millisecond, "not ready once the runtime is silent")
}

// An agent whose sandboxes are pods says so in its hello, so that the server's policy of its runs
// never takes a Docker agent's green for its own nor the reverse (B150, B156).
func TestTheHelloNamesAKubernetesRuntime(t *testing.T) {
	t.Parallel()
	for name, named := range map[string]string{model.RuntimeKubernetes: model.RuntimeKubernetes, "": model.RuntimeDocker, model.RuntimeDocker: model.RuntimeDocker} {
		application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
		_, key := application.IssueAgentKey(t, "agent-1")
		runtimeSocket, _ := runtimeAnswering(t)
		host, err := agent.NewHost(&agent.HostOptions{
			Architecture: architecture, WorkspaceBounds: &checkout.Bounds{}, ServerURL: application.Server.URL, Key: key,
			Runtime: dockerAt(runtimeSocket), RuntimeName: name, Runs: 1, Limits: protocol.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64},
			Version: "test", Emitter: newEvents().emitter(), Registerer: telemetry.NewRegistry(), Namespace: "builder",
			Executions: fakeExecutionsOf(greenRuns{}, nil), Store: newMemoryStore(),
		})
		require.NoError(t, err)
		ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
		ended := make(chan error, 1)
		go func() { ended <- host.Start(ctx, agent.Identity{Instance: uuid.New(), Session: uuid.New()}) }()
		require.Eventually(t, func() bool {
			list, err := application.Client(t, testapplication.AdminKey).GetAgents(t.Context())
			return err == nil && len(list.Items) == 1 && list.Items[0].Runtime == named
		}, liveness, 50*time.Millisecond, "a hello naming %q", name)
		cancel()
		require.NoError(t, <-ended)
	}
}

// The runtime's event stream, whose hooks are where W8f cleans up, opens only once the first hello
// went out: an agent refused by every dial opens none (B86's start order).
func TestTheEventStreamWaitsForTheFirstHello(t *testing.T) {
	t.Parallel()
	refusing := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(refusing.Close)
	runtimeSocket, _, streams := runtimeCounting(t)
	host, err := agent.NewHost(&agent.HostOptions{
		Architecture:    architecture,
		WorkspaceBounds: &checkout.Bounds{},
		ServerURL:       refusing.URL, Key: "bld_key", Runtime: dockerAt(runtimeSocket), Runs: 1, Limits: protocol.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64},
		Version: "test", Emitter: newEvents().emitter(), Registerer: telemetry.NewRegistry(), Namespace: "builder",
		Executions: fakeExecutionsOf(greenRuns{}, nil), Store: newMemoryStore(),
		Rhythm: socket.Rhythm{BackoffFirst: 50 * time.Millisecond, BackoffCap: 100 * time.Millisecond},
	})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	time.AfterFunc(time.Second, cancel) // a stop after a second of refusals
	require.NoError(t, host.Start(ctx, agent.Identity{Instance: uuid.New(), Session: uuid.New()}), "a stop ends it without an error")
	require.Zero(t, streams.Load(), "no hello went out: no event stream")
}

// BUILDER_URL must be an absolute http or https URL with a host, refused before the agent takes
// its directory.
func TestAHostRefusesAServerURLWithoutAHost(t *testing.T) {
	t.Parallel()
	for _, serverURL := range []string{"http://", "builder.example.com", "ftp://builder.example.com", "https://user:secret@builder.example.com", "/relative"} {
		_, err := agent.NewHost(&agent.HostOptions{
			Architecture:    architecture,
			WorkspaceBounds: &checkout.Bounds{},
			ServerURL:       serverURL, Key: "bld_key", Runtime: dockerAt("/var/run/docker.sock"), Runs: 1,
			Limits: protocol.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64}, Version: "test", Emitter: newEvents().emitter(),
			Registerer: telemetry.NewRegistry(), Executions: fakeExecutionsOf(greenRuns{}, nil), Store: newMemoryStore(),
		})
		require.ErrorContains(t, err, "no absolute http or https URL", serverURL)
	}
	url, err := socket.URL("https://builder.example.com/base/")
	require.NoError(t, err)
	require.Equal(t, "wss://builder.example.com/base/api/v1/agents/socket", url)
	url, err = socket.URL("https://builder.example.com/team%2Fbuild/")
	require.NoError(t, err)
	require.Equal(t, "wss://builder.example.com/team%2Fbuild/api/v1/agents/socket", url, "an escaped base keeps its encoding")
}

// A host refuses an architecture its hello could not name, before the agent takes its directory
// (B130).
func TestAHostRefusesAnArchitectureItsHelloCannotName(t *testing.T) {
	t.Parallel()
	for _, refused := range []protocol.Architecture{{GoArch: "riscv64"}, {GoArch: "amd64"}, {}} {
		_, err := agent.NewHost(&agent.HostOptions{
			Architecture:    refused,
			WorkspaceBounds: &checkout.Bounds{},
			ServerURL:       "https://builder.example.com", Key: "bld_key", Runtime: dockerAt("/var/run/docker.sock"), Runs: 1,
			Limits: protocol.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64}, Version: "test", Emitter: newEvents().emitter(),
			Registerer: telemetry.NewRegistry(), Executions: fakeExecutionsOf(greenRuns{}, nil), Store: newMemoryStore(),
		})
		require.ErrorContains(t, err, "the Architecture", "%+v", refused)
	}
}

// architecture is what the test agents' hellos name (B130).
var architecture = protocol.Architecture{GoArch: "amd64", GoAMD64: "v1"}
