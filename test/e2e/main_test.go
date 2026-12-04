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
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/govengers/livewire/client"
	"github.com/govengers/postgrestest"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/govengers/builder/pkg/apiclient"
)

// adminKey is the bootstrap admin key every server of the suite starts with.
const adminKey = "e2e-admin-key-0123456789abcdefghijklmnopq"

// postgres gives every test an empty database of its own; the server migrates it.
var postgres = postgrestest.New(&postgrestest.Options{})

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(postgres.Main(m))
}

// builder is one started server.
type builder struct {
	serverURL string
	baseURL   string
	events    *serverEvents
	data      string // the server's DATA_DIRECTORY
}

// serverEvents are the wide events a server wrote, as JSON lines.
type serverEvents struct {
	mutex   sync.Mutex
	lines   [][]byte
	changed chan struct{} // closed and replaced by every add; nil until someone waits
}

func (e *serverEvents) add(line []byte) {
	e.mutex.Lock()
	defer e.mutex.Unlock()
	e.lines = append(e.lines, append([]byte(nil), line...))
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

// text answers every event so far, one JSON line each.
func (e *serverEvents) text() string {
	e.mutex.Lock()
	defer e.mutex.Unlock()
	return string(bytes.Join(e.lines, []byte("\n")))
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

// listenEvent is the wide event the server records once its listeners are bound.
type listenEvent struct {
	Name   string `json:"name"`
	Listen struct {
		API string `json:"api"`
	} `json:"listen"`
}

// start runs the server binary on the test's own database with free ports and answers once it
// reported its address: no sleep, no polling. SIGTERM stops it after the test, so a coverage
// build writes its profile.
// start starts the server; environment adds variables (KEY=value) to the suite's own.
func start(t *testing.T, environment ...string) *builder {
	t.Helper()
	binary := os.Getenv("E2E_BINARY")
	require.NotEmpty(t, binary, "E2E_BINARY names the server binary: just test-e2e")
	command := exec.CommandContext(context.WithoutCancel(t.Context()), binary) //nolint:gosec // G702: the suite runs the binary the recipe built
	fakeDocker := os.Getenv("E2E_FAKEDOCKER")
	require.NotEmpty(t, fakeDocker, "E2E_FAKEDOCKER names the fake container runtime: just test-e2e")
	data := t.TempDir()
	command.Env = append(os.Environ(),
		"DATABASE_URL="+postgres.Database(t), "BOOTSTRAP_ADMIN_KEY="+adminKey,
		"LISTEN_ADDRESS=127.0.0.1:0", "METRICS_ADDRESS=127.0.0.1:0", "READINESS_DELAY_SECONDS=0",
		// The fake runtime runs a sandbox's command as a process on this host (test/fakedocker).
		"DATA_DIRECTORY="+data, "DOCKER_BINARY="+fakeDocker, "FAKEDOCKER_STATE="+t.TempDir(),
	)
	command.Env = append(command.Env, environment...)
	events, err := command.StderrPipe()
	require.NoError(t, err)
	require.NoError(t, command.Start())
	stopped := make(chan error, 1)
	address := make(chan string, 1)
	recorded := &serverEvents{}
	go readEvents(events, address, stopped, command, recorded)
	// Registered first, so it runs after the stop below, also when the stop fails: a failure on a
	// CI runner is diagnosed from the server's side too, every wide event it wrote.
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("the server's events:\n%s", recorded.text())
		}
	})
	t.Cleanup(func() {
		require.NoError(t, command.Process.Signal(syscall.SIGTERM))
		require.NoError(t, <-stopped, "the server stops cleanly on SIGTERM (LAY-003)")
	})
	select {
	case api := <-address:
		return &builder{serverURL: "http://" + api, baseURL: "http://" + api + "/api/v1", events: recorded, data: data}
	case err := <-stopped:
		t.Fatalf("the server stopped before it listened: %v", err)
		return nil
	}
}

// readEvents reads the server's wide events, keeps them, sends the API's address once it is bound
// and the server's exit once it ended.
func readEvents(events io.Reader, address chan<- string, stopped chan<- error, command *exec.Cmd, recorded *serverEvents) {
	lines := bufio.NewScanner(events)
	lines.Buffer(make([]byte, 0, 1<<16), 1<<20)
	for lines.Scan() {
		recorded.add(lines.Bytes())
		var event listenEvent
		if json.Unmarshal(lines.Bytes(), &event) == nil && event.Name == "startup.listen" && event.Listen.API != "" {
			address <- event.Listen.API
		}
	}
	stopped <- command.Wait()
}

// client is the generated Go client of the server with the key.
func (b *builder) client(t *testing.T, key string) *apiclient.Client {
	t.Helper()
	created, err := apiclient.New(&client.Options{BaseURL: b.baseURL, APIKey: key})
	require.NoError(t, err)
	return created
}
