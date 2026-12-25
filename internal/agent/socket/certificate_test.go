package socket_test

import (
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/netfail/netfailtest"
)

// A dial that meets a certificate for another name, as a proxy presents before it has loaded the
// server's, is followed by another: the agent is welcomed once the right one is back. The agent
// trusts the system's roots, so the test runs in a process of its own that takes the server's
// certificate as one of them, which SSL_CERT_FILE does on Linux only.
func TestTheAgentDialsOnPastACertificateForAnotherName(t *testing.T) {
	t.Parallel()
	const child = "SOCKET_TEST_CERTIFICATE_PROCESS"
	if runtime.GOOS != "linux" {
		t.Skip("SSL_CERT_FILE names the system's roots on Linux only")
	}
	if os.Getenv(child) == "" {
		command := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^"+t.Name()+"$", "-test.v") //nolint:gosec // G204: the test itself
		command.Env = append(os.Environ(), child+"=1")
		output, err := command.CombinedOutput()
		require.NoError(t, err, "%s", output)
		require.Contains(t, string(output), "--- PASS: "+t.Name())
		return
	}
	upgrader := websocket.Upgrader{Subprotocols: []string{protocol.Subprotocol}}
	server := netfailtest.New(t, http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		connection, err := upgrader.Upgrade(writer, request, nil)
		if err != nil {
			return
		}
		defer func() { _ = connection.Close() }()
		_, _, _ = connection.ReadMessage() // the hello
		_ = connection.WriteJSON(protocol.Welcome{Type: protocol.TypeWelcome, Epoch: 1, Generation: 1, GraceSeconds: 600})
		for {
			if _, _, err := connection.ReadMessage(); err != nil {
				return
			}
		}
	}))
	authority := filepath.Join(t.TempDir(), "authority.pem")
	require.NoError(t, os.WriteFile(authority, server.Authority(), 0o600))
	require.NoError(t, os.Setenv("SSL_CERT_FILE", authority)) //nolint:usetesting // this process runs this test alone, and t.Setenv refuses a parallel one
	server.Stranger(2)

	side := run(t, server.URL, "builder_agent_test-key", quick)

	welcome := <-side.welcomes
	require.EqualValues(t, 1, welcome.Generation)
	require.Equal(t, 3, server.Handshakes())
}
