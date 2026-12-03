//go:build e2e

// Package e2e runs the built server binary (E2E_BINARY) against a PostgreSQL of the test run
// and drives it through the generated Go client, its WebSocket, git and the log stream, as a
// caller would (TST-011). Sandboxes run on the fake runtime E2E_FAKEDOCKER (test/fakedocker):
// CI has no Docker for the suite; `just test-docker` runs the real one.
package e2e

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"syscall"
	"testing"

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
func start(t *testing.T) *builder {
	t.Helper()
	binary := os.Getenv("E2E_BINARY")
	require.NotEmpty(t, binary, "E2E_BINARY names the server binary: just test-e2e")
	command := exec.CommandContext(context.WithoutCancel(t.Context()), binary) //nolint:gosec // G702: the suite runs the binary the recipe built
	fakeDocker := os.Getenv("E2E_FAKEDOCKER")
	require.NotEmpty(t, fakeDocker, "E2E_FAKEDOCKER names the fake container runtime: just test-e2e")
	command.Env = append(os.Environ(),
		"DATABASE_URL="+postgres.Database(t), "BOOTSTRAP_ADMIN_KEY="+adminKey,
		"LISTEN_ADDRESS=127.0.0.1:0", "METRICS_ADDRESS=127.0.0.1:0", "READINESS_DELAY_SECONDS=0",
		// The fake runtime runs a sandbox's command as a process on this host (test/fakedocker).
		"DATA_DIRECTORY="+t.TempDir(), "DOCKER_BINARY="+fakeDocker, "FAKEDOCKER_STATE="+t.TempDir(),
	)
	events, err := command.StderrPipe()
	require.NoError(t, err)
	require.NoError(t, command.Start())
	stopped := make(chan error, 1)
	address := make(chan string, 1)
	go readEvents(events, address, stopped, command)
	t.Cleanup(func() {
		require.NoError(t, command.Process.Signal(syscall.SIGTERM))
		require.NoError(t, <-stopped, "the server stops cleanly on SIGTERM (LAY-003)")
	})
	select {
	case api := <-address:
		return &builder{serverURL: "http://" + api, baseURL: "http://" + api + "/api/v1"}
	case err := <-stopped:
		t.Fatalf("the server stopped before it listened: %v", err)
		return nil
	}
}

// readEvents reads the server's wide events, sends the API's address once it is bound and the
// server's exit once it ended.
func readEvents(events io.Reader, address chan<- string, stopped chan<- error, command *exec.Cmd) {
	lines := bufio.NewScanner(events)
	lines.Buffer(make([]byte, 0, 1<<16), 1<<20)
	for lines.Scan() {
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
