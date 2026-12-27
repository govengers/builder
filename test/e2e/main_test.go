//go:build e2e

// Package e2e runs the built server binary (E2E_BINARY) against a PostgreSQL of the test run
// and drives it through the generated Go client, its WebSocket, git and the log stream, as a
// caller would (TST-011). Sandboxes run on the fake runtime E2E_FAKEDOCKER (test/fakedocker):
// CI has no Docker for the suite; `just test-docker` runs the real one.
package e2e

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/govengers/livewire/client"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/govengers/builder/internal/testdatabase"
	"github.com/govengers/builder/pkg/apiclient"
)

// adminKey is the bootstrap admin key every server of the suite starts with.
const adminKey = "e2e-admin-key-0123456789abcdefghijklmnopq"

// postgres gives every test a database of its own, copied from a template that is migrated once;
// emptyDatabases are for the cases whose server migrates from nothing, maintained for the others,
// whose server finds the facts' days there as one that restarts does (testdatabase.Maintained).
var (
	postgres       = testdatabase.NewServer()
	emptyDatabases = postgres.WithTemplate(nil)
	maintained     = testdatabase.Maintained(postgres)
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(postgres.Main(m))
}

// builder is one started server.
type builder struct {
	serverURL string
	baseURL   string
	events    *serverEvents
	data      string          // the server's DATA_DIRECTORY
	exited    <-chan struct{} // closed once the process ended
	exit      *error          // how it ended, set before exited closes
	process   *exec.Cmd
	// metricsURL is the server's /metrics, known with its address.
	metricsURL string
	// replicas is the address of the replicas' port, "" without STANDBYS.
	replicas string
	// blackHoled says that the test cut the server's database off: a call that goes nowhere may
	// hold its stop up until it ends itself.
	blackHoled bool
}

// serverEvents are the wide events a server wrote, as JSON lines.
type serverEvents struct {
	mutex   sync.Mutex
	lines   [][]byte
	at      []time.Time   // when the suite read each line
	changed chan struct{} // closed and replaced by every add; nil until someone waits
}

func (e *serverEvents) add(line []byte) {
	e.mutex.Lock()
	defer e.mutex.Unlock()
	e.lines = append(e.lines, append([]byte(nil), line...))
	e.at = append(e.at, time.Now())
	if e.changed != nil {
		close(e.changed)
		e.changed = nil
	}
}

// await waits until the server wrote an event that matches, woken by every new event, never
// polling; it fails the test after the deadline.
func (e *serverEvents) await(t *testing.T, deadline time.Duration, matches func(event map[string]any) bool) map[string]any {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), deadline)
	defer cancel()
	for {
		for _, event := range e.all() {
			if matches(event) {
				return event
			}
		}
		e.mutex.Lock()
		if e.changed == nil {
			e.changed = make(chan struct{})
		}
		changed := e.changed
		e.mutex.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
			t.Fatal("no matching event from the server")
		}
	}
}

// readAt answers when the first event that matches was read from the server, which says nothing
// of when it happened: a server writes an event as its work ends, and the suite reads at once.
// Unlike a look at the clock after await it does not move with a busy test.
func (e *serverEvents) readAt(t *testing.T, matches func(event map[string]any) bool) time.Time {
	t.Helper()
	e.mutex.Lock()
	defer e.mutex.Unlock()
	for index, line := range e.lines {
		var event map[string]any
		if json.Unmarshal(line, &event) == nil && matches(event) {
			return e.at[index]
		}
	}
	t.Fatal("no matching event from the server")
	return time.Time{}
}

// all answers every event so far, decoded.
func (e *serverEvents) all() []map[string]any {
	e.mutex.Lock()
	defer e.mutex.Unlock()
	var decoded []map[string]any
	for _, line := range e.lines {
		var event map[string]any
		if json.Unmarshal(line, &event) == nil {
			decoded = append(decoded, event)
		}
	}
	return decoded
}

// text is everything the server wrote, events and plain lines.
func (e *serverEvents) text() string {
	e.mutex.Lock()
	defer e.mutex.Unlock()
	return string(bytes.Join(e.lines, []byte("\n")))
}

// startupEvent is a wide event of the server's start: the bound listeners (startup.listen), the
// wait for the data directory's lock (startup.data_lock), the leadership (startup.lead).
type startupEvent struct {
	Name   string `json:"name"`
	Listen struct {
		API      string `json:"api"`
		Metrics  string `json:"metrics"`
		Replicas string `json:"replicas"` // "" without STANDBYS
	} `json:"listen"`
}

// launch is how a test starts a server: on which database and data directory, and until which
// event of its start it waits.
type launch struct {
	environment []string // variables (KEY=value) added to the suite\'s own
	without     []string // variables the server starts without, the suite's own among them
	database    string
	data        string
	until       string // startup.listen, startup.data_lock or startup.lead
}

// start runs the server binary on the test's own database with free ports and answers once it
// leads: no sleep, no polling. SIGTERM stops it after the test, so a coverage build writes its
// profile; environment adds variables (KEY=value) to the suite's own.
func start(t *testing.T, environment ...string) *builder {
	t.Helper()
	return startWith(t, launch{database: maintained.Database(t), data: t.TempDir(), until: "startup.lead", environment: environment})
}

// startWith runs the server binary as launch says and answers once it wrote the event launch
// names, its address known.
func startWith(t *testing.T, options launch) *builder {
	t.Helper()
	return spawn(t, options)()
}

// spawn starts the server binary as launch says, so that several start at once; reached answers as
// startWith does, on the test's goroutine.
func spawn(t *testing.T, options launch) (reached func() *builder) {
	t.Helper()
	command := serverCommand(t, options)
	events, err := command.StderrPipe()
	require.NoError(t, err)
	require.NoError(t, command.Start())
	exited := make(chan struct{})
	address := make(chan string, 1)
	started := &builder{events: &serverEvents{}, data: options.data, exited: exited, exit: new(error), process: command}
	go started.readEvents(events, options.until, address, exited)
	t.Cleanup(func() {
		started.stop(t)
		if t.Failed() { // the server's side of a failure: its events, the leadership's among them
			t.Logf("the server's events:\n%s", started.events.text())
		}
	})
	return func() *builder {
		t.Helper()
		select {
		case api := <-address:
			started.serverURL = "http://" + api
			started.baseURL = started.serverURL + "/api/v1"
			return started
		case <-exited:
			t.Fatalf("the server stopped before %s: %v\n%s", options.until, *started.exit, started.events.text())
			return nil
		}
	}
}

// serverCommand is the server binary's command as launch says, not started.
func serverCommand(t *testing.T, options launch) *exec.Cmd {
	t.Helper()
	binary := os.Getenv("E2E_BINARY")
	require.NotEmpty(t, binary, "E2E_BINARY names the server binary: just test-e2e")
	command := exec.CommandContext(context.WithoutCancel(t.Context()), binary) //nolint:gosec // G702: the suite runs the binary the recipe built
	fakeDocker := os.Getenv("E2E_FAKEDOCKER")
	require.NotEmpty(t, fakeDocker, "E2E_FAKEDOCKER names the fake container runtime: just test-e2e")
	command.Env = append(os.Environ(),
		"DATABASE_URL="+options.database, "BOOTSTRAP_ADMIN_KEY="+adminKey,
		"LISTEN_ADDRESS=127.0.0.1:0", "METRICS_ADDRESS=127.0.0.1:0", "REPLICA_ADDRESS=127.0.0.1:0", "READINESS_DELAY_SECONDS=0",
		// The fake runtime runs a sandbox's command as a process on this host (test/fakedocker), under
		// M1's executor, which the default no longer is (W8g); a test's environment may name the agents.
		"DATA_DIRECTORY="+options.data, "DOCKER_BINARY="+fakeDocker, "FAKEDOCKER_STATE="+t.TempDir(), "EXECUTION=server",
	)
	command.Env = append(command.Env, options.environment...)
	command.Env = slices.DeleteFunc(command.Env, func(variable string) bool {
		name, _, _ := strings.Cut(variable, "=")
		return slices.Contains(options.without, name)
	})
	dieWithTest(command)
	return command
}

// stop sends SIGTERM unless the server ended already and requires a clean end (LAY-003).
func (b *builder) stop(t *testing.T) {
	t.Helper()
	select {
	case <-b.exited:
		return
	default:
	}
	require.NoError(t, b.process.Process.Signal(syscall.SIGTERM))
	select {
	case <-b.exited:
	case <-time.After(stopTimeout):
		// A server that does not end: its goroutines (Go's dump on SIGQUIT goes to stderr, which
		// the events keep) and its events tell where it waits.
		_ = b.process.Process.Signal(syscall.SIGQUIT)
		select {
		case <-b.exited:
		case <-time.After(10 * time.Second):
			_ = b.process.Process.Kill()
			<-b.exited
		}
		t.Fatalf("the server did not stop within %s of SIGTERM; its events and goroutines:\n%s", stopTimeout, b.events.text())
	}
	if b.blackHoled && *b.exit != nil && strings.Contains(b.events.text(), `"shutdown.forced"`) {
		return // exit 1, by design (B160)
	}
	require.NoError(t, *b.exit, "the server stops cleanly on SIGTERM (LAY-003); its events:\n%s", b.events.text())
}

// stopTimeout bounds a server's stop on SIGTERM: its drain's own bound (30 s) and some margin.
const stopTimeout = 60 * time.Second

// readEvents reads the server's wide events, keeps them, sends the API's address once the server
// wrote the event until names (and its listeners were bound), and records the server's end.
func (b *builder) readEvents(events io.Reader, until string, reached chan<- string, exited chan<- struct{}) {
	lines := bufio.NewScanner(events)
	lines.Buffer(make([]byte, 0, 1<<16), 1<<20)
	address := ""
	for lines.Scan() {
		b.events.add(lines.Bytes())
		var event startupEvent
		if json.Unmarshal(lines.Bytes(), &event) != nil {
			continue
		}
		if event.Name == "startup.listen" && event.Listen.API != "" {
			address = event.Listen.API
			b.metricsURL = "http://" + event.Listen.Metrics + "/metrics"
			b.replicas = event.Listen.Replicas
		}
		if event.Name == until && address != "" {
			reached <- address
			until = "" // once
		}
	}
	*b.exit = b.process.Wait()
	close(exited)
}

// client is the generated Go client of the server with the key.
func (b *builder) client(t *testing.T, key string) *apiclient.Client {
	t.Helper()
	created, err := apiclient.New(&client.Options{BaseURL: b.baseURL, APIKey: key})
	require.NoError(t, err)
	return created
}
