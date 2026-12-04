package agent_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/telemetry"
	"github.com/govengers/telemetry/health"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent"
)

// events keeps the wide events of an agent by name.
type events struct {
	mutex  sync.Mutex
	fields []map[string]any
	added  chan struct{}
}

func newEvents() *events { return &events{added: make(chan struct{}, 64)} }

func (e *events) emitter() wideevent.Emitter {
	return wideevent.EmitterFunc(func(event *wideevent.Event) {
		e.mutex.Lock()
		e.fields = append(e.fields, event.FieldsMap())
		e.mutex.Unlock()
		e.added <- struct{}{}
	})
}

// await answers the first event named name, waiting for it.
func (e *events) await(t *testing.T, name string) map[string]any {
	t.Helper()
	deadline := time.After(10 * time.Second)
	for {
		e.mutex.Lock()
		for _, fields := range e.fields {
			if fields["name"] == name {
				e.mutex.Unlock()
				return fields
			}
		}
		e.mutex.Unlock()
		select {
		case <-e.added:
		case <-deadline:
			require.FailNow(t, "no event "+name)
		}
	}
}

// started is an agent running on data, with its internal listener's address and its stop.
type started struct {
	address string
	events  *events
	stop    func() error
}

// start runs an agent on data whose readiness is ready's answer.
func start(t *testing.T, data string, ready func() error) *started {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	recorded := newEvents()
	running, err := agent.New(&agent.Options{
		DataDirectory: data, MetricsListener: listener, Registry: telemetry.NewRegistry(), Emitter: recorded.emitter(), Version: "test",
		Checks: map[string]health.Check{"server": func(context.Context) error { return ready() }},
	})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	ended := make(chan error, 1)
	go func() { ended <- running.Run(ctx) }()
	once := sync.OnceValue(func() error { cancel(); return <-ended })
	t.Cleanup(func() { _ = once() })
	return &started{address: listener.Addr().String(), events: recorded, stop: once}
}

// get answers the status and body of GET route on the agent's internal listener.
func (s *started) get(t *testing.T, route string) (int, string) {
	t.Helper()
	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+s.address+route, http.NoBody)
	require.NoError(t, err)
	response, err := http.DefaultClient.Do(request)
	require.NoError(t, err)
	defer func() { require.NoError(t, response.Body.Close()) }()
	body, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	return response.StatusCode, string(body)
}

// The agent serves /metrics and /health from its start, and /ready as its checks say (B101).
func TestTheAgentServesItsMetricsHealthAndReadiness(t *testing.T) {
	t.Parallel()
	var mutex sync.Mutex
	readiness := errors.New("no connection to the server")
	ready := func() error {
		mutex.Lock()
		defer mutex.Unlock()
		return readiness
	}
	running := start(t, t.TempDir(), ready)
	running.events.await(t, "startup.agent")

	status, body := running.get(t, agent.MetricsRoute)
	require.Equal(t, http.StatusOK, status)
	require.Contains(t, body, "go_goroutines")
	status, _ = running.get(t, agent.HealthRoute)
	require.Equal(t, http.StatusOK, status)
	status, body = running.get(t, agent.ReadyRoute)
	require.Equal(t, http.StatusServiceUnavailable, status)
	require.Contains(t, body, `"server":"failed"`)

	mutex.Lock()
	readiness = nil
	mutex.Unlock()
	require.Eventually(t, func() bool { status, _ := running.get(t, agent.ReadyRoute); return status == http.StatusOK },
		5*time.Second, 50*time.Millisecond, "ready once its checks pass (a result is kept for a second)")
	require.NoError(t, running.stop())
}

// The agent's instance is written once into `<data>/agent/instance-id` and kept across starts;
// its session is new at every start (B82).
func TestTheInstanceIsKeptAndTheSessionIsNewAtEveryStart(t *testing.T) {
	t.Parallel()
	data := t.TempDir()
	first := start(t, data, func() error { return nil })
	started := first.events.await(t, "startup.agent")
	require.Equal(t, "success", started["outcome"])
	require.NoError(t, first.stop())
	content, err := os.ReadFile(filepath.Join(data, "agent", "instance-id")) //nolint:gosec // G304: the test's own directory
	require.NoError(t, err)
	instance, err := uuid.Parse(strings.TrimSpace(string(content)))
	require.NoError(t, err)

	second := start(t, data, func() error { return nil })
	restarted := second.events.await(t, "startup.agent")
	require.NoError(t, second.stop())
	require.Equal(t, instance.String(), fmt.Sprint(field(started, "agent", "instance")))
	require.Equal(t, instance.String(), fmt.Sprint(field(restarted, "agent", "instance")), "the same instance")
	require.NotEqual(t, field(started, "agent", "session"), field(restarted, "agent", "session"), "a new session")
}

// A second agent on the same data directory waits as a standby, its liveness answering, until the
// first one ends (B82).
func TestASecondAgentWaitsForTheFirst(t *testing.T) {
	t.Parallel()
	data := t.TempDir()
	first := start(t, data, func() error { return nil })
	first.events.await(t, "startup.agent")
	second := start(t, data, func() error { return nil })
	second.events.await(t, "startup.agent_lock")
	status, _ := second.get(t, agent.HealthRoute)
	require.Equal(t, http.StatusOK, status, "a standby is alive")
	require.NoError(t, first.stop())
	require.Equal(t, "success", second.events.await(t, "startup.agent")["outcome"], "it takes over once the first ended")
}

// field reads a nested field of a wide event's fields.
func field(fields map[string]any, path ...string) any {
	var value any = fields
	for _, name := range path {
		nested, ok := value.(map[string]any)
		if !ok {
			return nil
		}
		value = nested[name]
	}
	return value
}
