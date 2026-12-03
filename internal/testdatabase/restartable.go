package testdatabase

import (
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"

	embeddedpostgres "github.com/fergusstrange/embedded-postgres"
	"github.com/stretchr/testify/require"
)

// Restartable is a PostgreSQL of one test that the test stops and starts again, as a database
// restart does: every session ends, the data stays. postgrestest has no such server
// (docs/dependencies.md), so it runs on embedded-postgres, with the binaries postgrestest
// unpacked, on a TCP port of its own.
type Restartable struct {
	server *embeddedpostgres.EmbeddedPostgres
	url    string
}

// NewRestartable starts the server; it stops after the test.
func NewRestartable(t *testing.T) *Restartable {
	t.Helper()
	port := freePort(t)
	directory := t.TempDir()
	configuration := embeddedpostgres.DefaultConfig().Version(embeddedpostgres.V18).Port(port).Database("builder").
		RuntimePath(filepath.Join(directory, "runtime")).BinariesPath(binaries(directory)).
		DataPath(filepath.Join(directory, "data")).Logger(io.Discard)
	restartable := &Restartable{
		server: embeddedpostgres.NewDatabase(configuration),
		url:    fmt.Sprintf("postgres://postgres:postgres@127.0.0.1:%d/builder?sslmode=disable", port),
	}
	restartable.Start(t)
	t.Cleanup(func() { _ = restartable.server.Stop() }) // a stopped server answers an error, which changes nothing
	return restartable
}

// URL is the database's connection URL.
func (r *Restartable) URL() string { return r.url }

// Stop stops the server: PostgreSQL ends every session (a fast shutdown).
func (r *Restartable) Stop(t *testing.T) {
	t.Helper()
	require.NoError(t, r.server.Stop())
}

// Start starts the server on its data and answers once it accepts connections.
func (r *Restartable) Start(t *testing.T) {
	t.Helper()
	require.NoError(t, r.server.Start())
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
