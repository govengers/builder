package testdatabase

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	embeddedpostgres "github.com/fergusstrange/embedded-postgres"
	"github.com/stretchr/testify/require"
)

// Restartable is a PostgreSQL of one test that the test stops and starts again, as a database
// restart does: every session ends, the data stays. postgrestest has no such server
// (docs/dependencies.md), so it runs on embedded-postgres, with the binaries postgrestest
// unpacked, on a TCP port of its own. embedded-postgres creates the cluster and starts it once;
// the helper then restarts it through its own pg_ctl at once, so every incarnation a test uses
// writes its log into serverLog, and every later stop and start is that pg_ctl too.
//
// Why: a stop of the first incarnation failed on a loaded CI runner with "exit status 1" after
// 137 s, its log discarded. A likely cause, not a proven one: embedded-postgres's `pg_ctl stop -w`
// waits pg_ctl's default 60 s, and a shutdown checkpoint on a busy disk may take longer. The
// helper's pg_ctl waits longer, within what the test has left (operationBound), and a failed stop
// or start reports what pg_ctl and the server said.
type Restartable struct {
	url       string
	port      uint32
	binaries  string
	data      string
	serverLog string        // the server's own log (pg_ctl start -l) from the helper's restart on
	output    *lockedBuffer // what embedded-postgres and every pg_ctl printed
}

const (
	// maximumOperation caps one stop or start: twice the 60 s embedded-postgres's stop waited.
	maximumOperation = 120 * time.Second
	// cleanupReserve is kept back from the test's deadline for the cleanup's stop, so a slow
	// operation never runs into go test's -timeout, which panics without running any cleanup.
	cleanupReserve = 40 * time.Second
)

// NewRestartable starts the server; it stops after the test.
func NewRestartable(t *testing.T) *Restartable {
	t.Helper()
	port := freePort(t)
	directory := t.TempDir()
	restartable := &Restartable{
		url:       fmt.Sprintf("postgres://postgres:postgres@127.0.0.1:%d/builder?sslmode=disable", port),
		port:      port,
		binaries:  binaries(directory),
		data:      filepath.Join(directory, "data"),
		serverLog: filepath.Join(directory, "postgres.log"),
		output:    &lockedBuffer{},
	}
	// Registered before the first start: a start that gives up while the server still comes up
	// leaves no server behind.
	t.Cleanup(restartable.stopForGood)
	configuration := embeddedpostgres.DefaultConfig().Version(embeddedpostgres.V18).Port(port).Database("builder").
		RuntimePath(filepath.Join(directory, "runtime")).BinariesPath(restartable.binaries).
		DataPath(restartable.data).Logger(restartable.output)
	require.NoError(t, embeddedpostgres.NewDatabase(configuration).Start(), "start PostgreSQL:\n%s", restartable.output.String())
	// The first incarnation logs into embedded-postgres's own temporary file; restarted at once,
	// every incarnation the test sees logs into serverLog.
	restartable.Stop(t)
	restartable.Start(t)
	return restartable
}

// URL is the database's connection URL.
func (r *Restartable) URL() string { return r.url }

// Stop stops the server: PostgreSQL ends every session (a fast shutdown) and writes its data.
func (r *Restartable) Stop(t *testing.T) {
	t.Helper()
	require.NoError(t, r.pgctl(t.Context(), operationBound(t), "stop", "-m", "fast"))
}

// Start starts the server on its data and answers once it accepts connections.
func (r *Restartable) Start(t *testing.T) {
	t.Helper()
	require.NoError(t, r.pgctl(t.Context(), operationBound(t), "start", "-l", r.serverLog, "-o", "-p "+strconv.FormatUint(uint64(r.port), 10)))
}

// operationBound is how long one stop or start may wait: maximumOperation, or less when the
// test's deadline (go test -timeout) leaves less than that beside the cleanup's reserve.
func operationBound(t *testing.T) time.Duration {
	bound := maximumOperation
	if deadline, bounded := t.Deadline(); bounded {
		bound = min(bound, time.Until(deadline)-cleanupReserve)
	}
	return max(bound, time.Second)
}

// pgctl runs pg_ctl's action and waits for it within bound; a failure says what pg_ctl and the
// server said.
func (r *Restartable) pgctl(ctx context.Context, bound time.Duration, action string, arguments ...string) error {
	ctx, cancel := context.WithTimeout(ctx, bound+5*time.Second) // pg_ctl's own -t gives up first
	defer cancel()
	seconds := strconv.Itoa(max(1, int(bound.Seconds())))
	command := exec.CommandContext(ctx, filepath.Join(r.binaries, "bin", "pg_ctl"), append([]string{action, "-w", "-t", seconds, "-D", r.data}, arguments...)...) //nolint:gosec // G204: the test's own pg_ctl
	command.Stdout, command.Stderr = r.output, r.output
	if err := command.Run(); err != nil {
		serverLog, _ := os.ReadFile(r.serverLog) // absent before the helper's first start
		return fmt.Errorf("pg_ctl %s within %s: %w\npg_ctl and embedded-postgres said:\n%s\nthe server's log:\n%s", action, bound, err, r.output.String(), serverLog)
	}
	return nil
}

// stopForGood is the cleanup: a fast stop, then an immediate one, then a kill of the postmaster,
// each bounded, so no server outlives the test and the cleanup never hangs. A server that does not
// run answers errors that change nothing.
func (r *Restartable) stopForGood() {
	ctx := context.Background() // the test's context has ended
	if r.pgctl(ctx, 20*time.Second, "stop", "-m", "fast") == nil {
		return
	}
	if r.pgctl(ctx, 10*time.Second, "stop", "-m", "immediate") == nil {
		return
	}
	if pid, err := r.postmaster(); err == nil {
		_ = syscall.Kill(pid, syscall.SIGKILL) // gone already: nothing to do
	}
}

// postmaster answers the pid in the data directory's postmaster.pid.
func (r *Restartable) postmaster() (int, error) {
	content, err := os.ReadFile(filepath.Join(r.data, "postmaster.pid"))
	if err != nil {
		return 0, err
	}
	first, _, _ := strings.Cut(string(content), "\n")
	pid, err := strconv.Atoi(strings.TrimSpace(first))
	if err != nil || pid <= 0 {
		return 0, errors.Join(errors.New("postmaster.pid names no pid"), err)
	}
	return pid, nil
}

// lockedBuffer collects what embedded-postgres and pg_ctl print, from any goroutine.
type lockedBuffer struct {
	mutex  sync.Mutex
	buffer bytes.Buffer
}

func (b *lockedBuffer) Write(data []byte) (int, error) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	return b.buffer.Write(data)
}

func (b *lockedBuffer) String() string {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	return b.buffer.String()
}

// binaries is the directory of the PostgreSQL programs: the copy postgrestest unpacked once per
// machine when it is complete (an unpack takes seconds, half a minute under the race detector),
// else a copy of the test's own below directory.
func binaries(directory string) string {
	home, err := os.UserHomeDir()
	if err == nil {
		unpacked := filepath.Join(home, ".embedded-postgres-go", "postgrestest", "postgres-"+string(embeddedpostgres.V18))
		complete := true
		for _, program := range []string{"initdb", "pg_ctl", "postgres"} {
			if _, err := os.Stat(filepath.Join(unpacked, "bin", program)); err != nil {
				complete = false
			}
		}
		if complete {
			return unpacked
		}
	}
	return filepath.Join(directory, "binaries")
}

// freePort is a TCP port of the loopback interface nobody listens on now.
func freePort(t *testing.T) uint32 {
	t.Helper()
	var configuration net.ListenConfig
	listener, err := configuration.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := listener.Addr().(*net.TCPAddr).Port
	require.NoError(t, listener.Close())
	return uint32(port) //nolint:gosec // G115: a TCP port fits 32 bits
}
