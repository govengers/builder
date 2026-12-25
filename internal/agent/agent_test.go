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
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/telemetry"
	"github.com/govengers/telemetry/health"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/govengers/builder/internal/agent"
	"github.com/govengers/builder/internal/testdatabase"
)

var postgres = testdatabase.NewServer()

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(postgres.Main(m))
}

// liveness bounds a wait for what must come, not how soon: an agent's start publishes its
// instance id with an fsync of the file and of its directory, which took 30 s and more on a CI
// runner whose disk the other packages' PostgreSQL servers loaded (the server's same id took 40 s
// in that run).
const liveness = 2 * time.Minute

// events keeps the wide events of an agent by name. An emit never blocks: added is closed and
// replaced at each one, however many come (a readiness polled for minutes emits one per poll).
type events struct {
	mutex  sync.Mutex
	fields []map[string]any
	added  chan struct{}
}

func newEvents() *events { return &events{added: make(chan struct{})} }

func (e *events) emitter() wideevent.Emitter {
	return wideevent.EmitterFunc(func(event *wideevent.Event) {
		e.mutex.Lock()
		defer e.mutex.Unlock()
		e.fields = append(e.fields, event.FieldsMap())
		close(e.added)
		e.added = make(chan struct{})
	})
}

// await answers the first event named name, waiting for it.
func (e *events) await(t *testing.T, name string) map[string]any {
	t.Helper()
	deadline := time.After(liveness)
	for {
		e.mutex.Lock()
		for _, fields := range e.fields {
			if fields["name"] == name {
				e.mutex.Unlock()
				return fields
			}
		}
		added := e.added
		e.mutex.Unlock()
		select {
		case <-added:
		case <-deadline:
			require.FailNow(t, "no event "+name)
		}
	}
}

// started is an agent running on data, with its internal listener, its events, its end and its
// stop.
type started struct {
	address  string
	listener net.Listener
	events   *events
	done     <-chan struct{} // closed when Run returned, with err
	err      *error
	stop     func() error
}

// start runs an agent on data whose readiness is ready's answer.
func start(t *testing.T, data string, ready func() error) *started {
	t.Helper()
	return startPrepared(t, data, ready, func(*agent.Agent) {})
}

// startPrepared is start with prepare applied to the agent before it runs.
func startPrepared(t *testing.T, data string, ready func() error, prepare func(*agent.Agent)) *started {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	recorded := newEvents()
	running, err := agent.New(&agent.Options{
		DataDirectory: data, MetricsListener: listener, Registry: telemetry.NewRegistry(), Emitter: recorded.emitter(), Version: "test",
		Checks: map[string]health.Check{"server": func(context.Context) error { return ready() }},
	})
	require.NoError(t, err)
	prepare(running)
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	done := make(chan struct{})
	var ended error
	go func() {
		defer close(done)
		ended = running.Run(ctx)
	}()
	once := sync.OnceValue(func() error { cancel(); <-done; return ended })
	t.Cleanup(func() { _ = once() })
	return &started{address: listener.Addr().String(), listener: listener, events: recorded, done: done, err: &ended, stop: once}
}

// get answers the status and body of GET route on the agent's internal listener.
func (s *started) get(t *testing.T, route string) (int, string) {
	t.Helper()
	// Bounded below the shortest Eventually that looks with it (liveness): a look cut by its bound
	// answers (0, ""), a look again, and never outlives the wait.
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+s.address+route, http.NoBody)
	require.NoError(t, err)
	response, err := http.DefaultClient.Do(request)
	if ctx.Err() != nil {
		return 0, ""
	}
	require.NoError(t, err)
	defer func() { require.NoError(t, response.Body.Close()) }()
	body, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	return response.StatusCode, string(body)
}

// The agent serves /metrics and /api/health from its start, and /api/ready as its checks say (B101).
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
	status, _ = running.get(t, health.LivenessRoute)
	require.Equal(t, http.StatusOK, status)
	status, body = running.get(t, health.ReadinessRoute)
	require.Equal(t, http.StatusServiceUnavailable, status)
	require.Contains(t, body, `"server":"failed"`)

	mutex.Lock()
	readiness = nil
	mutex.Unlock()
	require.Eventually(t, func() bool { status, _ := running.get(t, health.ReadinessRoute); return status == http.StatusOK },
		liveness, 50*time.Millisecond, "ready once its checks pass (a result is kept for a second)")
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
	status, _ := second.get(t, health.LivenessRoute)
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

// An agent whose internal listener fails ends with that error and releases its directory's lock,
// so a standby takes over (LAY-003).
func TestAnAgentWithoutItsListenerEndsAndReleasesTheLock(t *testing.T) {
	t.Parallel()
	data := t.TempDir()
	running := start(t, data, func() error { return nil })
	running.events.await(t, "startup.agent")
	require.NoError(t, running.listener.Close())
	select {
	case <-running.done:
		require.ErrorContains(t, *running.err, "the internal listener")
	case <-time.After(liveness):
		require.FailNow(t, "an agent without its listener kept running")
	}
	lock, err := os.OpenFile(filepath.Join(data, "agent", "lock"), os.O_RDWR, 0) //nolint:gosec // G304: the test's own directory
	require.NoError(t, err)
	defer func() { require.NoError(t, lock.Close()) }()
	require.NoError(t, syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB), "the lock is free for a standby")
}

// A standby whose internal listener fails while it waits for the lock ends with that error at
// once, not when the lock comes (LAY-003).
func TestAStandbyWithoutItsListenerEnds(t *testing.T) {
	t.Parallel()
	data := t.TempDir()
	first := start(t, data, func() error { return nil })
	first.events.await(t, "startup.agent")
	standby := start(t, data, func() error { return nil })
	standby.events.await(t, "startup.agent_lock")
	require.NoError(t, standby.listener.Close())
	select {
	case <-standby.done:
		require.ErrorContains(t, *standby.err, "the internal listener")
	case <-time.After(liveness):
		require.FailNow(t, "a standby without its listener kept waiting")
	}
	failed := standby.events.await(t, "startup.agent")
	require.Equal(t, "failure", failed["outcome"], "a listener's failure is no stop")
}

// A standby stopped while it waits for the lock ends without an error: a rollout or a stop of a
// standby is no failure (B82).
func TestAStandbyStoppedWhileItWaitsEndsWithoutAnError(t *testing.T) {
	t.Parallel()
	data := t.TempDir()
	first := start(t, data, func() error { return nil })
	first.events.await(t, "startup.agent")
	standby := start(t, data, func() error { return nil })
	standby.events.await(t, "startup.agent_lock")
	require.NoError(t, standby.stop())
	stopped := standby.events.await(t, "startup.agent")
	require.Equal(t, "success", stopped["outcome"])
	require.Equal(t, "stopped while it waited for the data directory", field(stopped, "agent", "state"))
}

// An unready agent says why on the wide event health.check, as the server does; /api/ready's body names only the check
// (LAY-004).
func TestAnUnreadyAgentSaysWhy(t *testing.T) {
	t.Parallel()
	running := start(t, t.TempDir(), func() error { return errors.New("no connection to the server") })
	status, _ := running.get(t, health.ReadinessRoute)
	require.Equal(t, http.StatusServiceUnavailable, status)
	unready := running.events.await(t, "health.check")
	require.Equal(t, "server", field(unready, "health", "check"))
	require.Contains(t, fmt.Sprint(unready["error"]), "no connection to the server")
}

// An instance-id that holds no id is replaced with a new one, said on startup.agent (B82).
func TestABrokenInstanceIDIsReplacedLoudly(t *testing.T) {
	t.Parallel()
	data := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(data, "agent"), 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(data, "agent", "instance-id"), []byte("not an id\n"), 0o600))
	running := start(t, data, func() error { return nil })
	started := running.events.await(t, "startup.agent")
	require.Equal(t, "success", started["outcome"])
	require.Equal(t, true, started["degraded"])
	require.Contains(t, fmt.Sprint(field(started, "agent", "instance_error")), "holds no id")
	_, err := uuid.Parse(fmt.Sprint(field(started, "agent", "instance")))
	require.NoError(t, err, "a new instance")
}

// A stop is no failure, also when the agent's work returns as the stop comes: Run answers nil;
// work that ends before any stop ends the agent with an error.
func TestAStopIsNoFailureAndWorkThatEndsIsOne(t *testing.T) {
	t.Parallel()
	for range 50 {
		listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
		require.NoError(t, err)
		recorded := newEvents()
		running, err := agent.New(&agent.Options{
			DataDirectory: t.TempDir(), MetricsListener: listener, Registry: telemetry.NewRegistry(), Emitter: recorded.emitter(), Version: "test",
			Start: func(ctx context.Context, _ agent.Identity) error { <-ctx.Done(); return nil },
		})
		require.NoError(t, err)
		ctx, cancel := context.WithCancel(t.Context())
		ended := make(chan error, 1)
		go func() { ended <- running.Run(ctx) }()
		recorded.await(t, "startup.agent")
		cancel()
		require.NoError(t, <-ended, "a SIGTERM exits 0")
	}

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	running, err := agent.New(&agent.Options{
		DataDirectory: t.TempDir(), MetricsListener: listener, Registry: telemetry.NewRegistry(), Emitter: newEvents().emitter(), Version: "test",
		Start: func(context.Context, agent.Identity) error { return nil },
	})
	require.NoError(t, err)
	require.ErrorContains(t, running.Run(t.Context()), "its work ended before its stop")
}

// A release of the data directory's lock that failed at the agent's end is told, degraded, with
// what comes of the lock instead (LOG-002).
func TestAFailedReleaseOfTheLockIsTold(t *testing.T) {
	t.Parallel()
	running := startPrepared(t, t.TempDir(), func() error { return nil }, func(created *agent.Agent) {
		agent.FailUnlocks(created, errors.New("flock: an injected failure"))
	})
	running.events.await(t, "startup.agent")
	require.NoError(t, running.stop())

	released := running.events.await(t, "agent.unlock")
	require.Equal(t, true, released["degraded"])
	require.Contains(t, field(released, "agent", "unlock_error"), "an injected failure")
	require.Equal(t, "the lock goes with the process's end", field(released, "agent", "unlock_fallback"))
}

// A start whose instance id cannot be read releases the lock before it fails; a release that
// failed there is on the start's event beside the failure, not degraded: the event is a failure.
func TestAFailedReleaseAtAFailedStartIsOnTheStartsEvent(t *testing.T) {
	t.Parallel()
	data := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(data, "agent", "instance-id"), 0o750)) // no file to read the id from
	running := startPrepared(t, data, func() error { return nil }, func(created *agent.Agent) {
		agent.FailUnlocks(created, errors.New("flock: an injected failure"))
	})

	failed := running.events.await(t, "startup.agent")
	require.Equal(t, "failure", failed["outcome"])
	require.NotContains(t, failed, "degraded", "a failed start is no degraded one")
	require.Contains(t, field(failed, "agent", "unlock_error"), "an injected failure")
	require.Equal(t, "the lock goes with the process's end", field(failed, "agent", "unlock_fallback"))
}
