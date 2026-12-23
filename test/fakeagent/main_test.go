package main

import (
	"bufio"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"syscall"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
)

// A journey drains the agent as soon as it says it is connected: the signal is taken from then on.
func TestAnAgentThatSaysItIsConnectedTakesTheDrainSignal(t *testing.T) {
	if os.Getenv("FAKEAGENT_CHILD") != "" {
		require.NoError(t, run())
		return
	}
	drained := make(chan bool, 1)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		upgrader := websocket.Upgrader{Subprotocols: []string{protocol.Subprotocol}}
		connection, err := upgrader.Upgrade(writer, request, nil)
		if err != nil {
			return
		}
		defer func() { _ = connection.Close() }()
		var hello protocol.Hello
		if connection.ReadJSON(&hello) != nil || connection.WriteJSON(protocol.Welcome{Type: protocol.TypeWelcome}) != nil {
			return
		}
		var report protocol.CapacityReport
		if connection.ReadJSON(&report) == nil {
			drained <- report.Draining
		}
	}))
	defer server.Close()
	child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestAnAgentThatSaysItIsConnectedTakesTheDrainSignal$") //nolint:gosec // G204: this test binary
	child.Env = append(os.Environ(), "FAKEAGENT_URL="+server.URL, "FAKEAGENT_KEY=test", "FAKEAGENT_CHILD=1")
	output, err := child.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, child.Start())
	defer func() {
		_ = child.Process.Signal(syscall.SIGTERM)
		_ = child.Wait()
	}()
	line, err := bufio.NewReader(output).ReadString('\n')
	require.NoError(t, err)
	require.Equal(t, "connected\n", line)

	require.NoError(t, child.Process.Signal(syscall.SIGUSR1))

	select {
	case draining := <-drained:
		require.True(t, draining)
	case <-time.After(5 * time.Second):
		t.Fatal("the signal was not taken")
	}
}
