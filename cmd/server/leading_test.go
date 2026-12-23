package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gorilla/websocket"
	"github.com/govengers/telemetry/health"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/controller"
	"github.com/govengers/builder/internal/server"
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

// A standby's failing readiness is normal and no error line; a server's real one is.
func TestAStandbysUnreadinessIsNoError(t *testing.T) {
	t.Parallel()
	for level, cause := range map[string]error{"warn": errStandby, "error": errors.New("the database is gone")} {
		var written bytes.Buffer
		recordUnready(wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: server.NewRefusalLevels(&written)}))("database", cause)
		var event struct{ Level, Error string }
		require.NoError(t, json.Unmarshal(written.Bytes(), &event))
		require.Equal(t, level, event.Level, cause)
		require.Equal(t, cause.Error(), event.Error)
	}
}
