package main

import (
	"errors"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gorilla/websocket"
	"github.com/govengers/telemetry/health"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/controller"
)

// A standby is not the leader: it closes an agent's dial with 4503 (B81, B82), so the agent
// counts it as a loss and dials again.
func TestAStandbyClosesAnAgentsDialWith4503(t *testing.T) {
	t.Parallel()
	probes, err := health.New(&health.Options{Checks: map[string]health.Check{}})
	require.NoError(t, err)
	standby := httptest.NewServer(standbyHandler(probes))
	defer standby.Close()
	dialer := websocket.Dialer{Subprotocols: []string{protocol.Subprotocol}}
	connection, response, err := dialer.DialContext(t.Context(), "ws"+strings.TrimPrefix(standby.URL, "http")+controller.AgentSocketRoute, nil)
	require.NoError(t, err)
	_ = response.Body.Close()
	defer func() { _ = connection.Close() }()
	_, _, err = connection.ReadMessage()
	var closed *websocket.CloseError
	require.True(t, errors.As(err, &closed), "%v", err)
	require.Equal(t, protocol.CloseNotLeader, closed.Code)
}
