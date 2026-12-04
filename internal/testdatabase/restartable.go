package testdatabase

import (
	"bytes"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync"
	"testing"

	embeddedpostgres "github.com/fergusstrange/embedded-postgres"
	"github.com/stretchr/testify/require"
)

// Restartable is a PostgreSQL of one test that the test stops and starts again, as a database
// restart does: every session ends, the data stays. postgrestest has no such server
// (docs/dependencies.md), so it runs on embedded-postgres, with the binaries postgrestest
// unpacked, on a TCP port of its own. embedded-postgres creates the cluster and starts it once;
// every stop and start after that is the helper's own pg_ctl, whose wait is pg_ctl's for a busy
// host (embedded-postgres waits 60 s for a stop and 15 s for a start, which a loaded CI runner
// overran: "exit status 1" with the server's log discarded). A failed stop or start reports the
// server's log.
type Restartable struct {
	server   *embeddedpostgres.EmbeddedPostgres
	url      string
	port     uint32
	binaries string
	data     string
	// serverLog is the server's own log from the helper's first stop on (pg_ctl start -l);
	// output is what embedded-postgres and every pg_ctl printed.
	serverLog string
	output    *lockedBuffer
}

// pgctlWait is how long a stop or a start may take: the test's own timeout bounds it anyway.
const pgctlWait = "300"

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
	configuration := embeddedpostgres.DefaultConfig().Version(embeddedpostgres.V18).Port(port).Database("builder").
		RuntimePath(filepath.Join(directory, "runtime")).BinariesPath(restartable.binaries).
		DataPath(restartable.data).Logger(restartable.output)
	restartable.server = embeddedpostgres.NewDatabase(configuration)
	require.NoError(t, restartable.server.Start(), "start PostgreSQL:\n%s", restartable.output.String())
	t.Cleanup(func() {
		// Stops a server that runs, whoever started it last; a stopped one answers an error that
		// changes nothing.
		_ = exec.Command(restartable.pgctl(), "stop", "-w", "-t", pgctlWait, "-m", "fast", "-D", restartable.data).Run() //nolint:gosec,noctx // G204: the test's own pg_ctl; the cleanup outlives the test's context
	})
	return restartable
}

// URL is the database's connection URL.
func (r *Restartable) URL() string { return r.url }

// Stop stops the server: PostgreSQL ends every session (a fast shutdown) and writes its data.
func (r *Restartable) Stop(t *testing.T) {
	t.Helper()
	r.run(t, "stop", "-m", "fast")
}

// Start starts the server on its data and answers once it accepts connections.
func (r *Restartable) Start(t *testing.T) {
	t.Helper()
	r.run(t, "start", "-l", r.serverLog, "-o", "-p "+strconv.FormatUint(uint64(r.port), 10))
}

// run runs pg_ctl's action and waits for it; a failure reports what pg_ctl and the server said.
func (r *Restartable) run(t *testing.T, action string, arguments ...string) {
	t.Helper()
	command := exec.CommandContext(t.Context(), r.pgctl(), append([]string{action, "-w", "-t", pgctlWait, "-D", r.data}, arguments...)...) //nolint:gosec // G204: the test's own pg_ctl
	command.Stdout, command.Stderr = r.output, r.output
	if err := command.Run(); err != nil {
		serverLog, _ := os.ReadFile(r.serverLog) // absent before the helper's first start
		require.NoError(t, err, "pg_ctl %s:\n%s\nthe server's log:\n%s", action, r.output.String(), serverLog)
	}
}

func (r *Restartable) pgctl() string { return filepath.Join(r.binaries, "bin", "pg_ctl") }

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
