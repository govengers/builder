package service_test

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/testapplication"
)

// With standbys the log's stream reads an ended build's assignment, to claim its log and to
// measure it. Its context is the reader's, which no request's end cuts: the application's watch
// fails this test if such a read has no bound.
func TestAnEndedBuildsLogIsStreamedWithBoundedReads(t *testing.T) {
	t.Parallel()
	written := strings.Repeat("compile\n", 40)
	setup := standbyRuled(t, longestCopy(written))
	setup.endBuild(t, written, "red", 1)
	application := setup.application

	address := "ws" + strings.TrimPrefix(application.Server.URL, "http") + "/api/v1/runs/" + setup.run.String() + "/build-log"
	connection, response, err := websocket.DefaultDialer.DialContext(t.Context(), address, http.Header{"Authorization": {"Bearer " + testapplication.AdminKey}})
	require.NoError(t, err)
	defer func() { _ = connection.Close() }()
	require.NoError(t, response.Body.Close())
	require.NoError(t, connection.SetReadDeadline(time.Now().Add(20*time.Second)))
	var read strings.Builder
	for {
		kind, message, err := connection.ReadMessage()
		require.NoError(t, err)
		if kind == websocket.BinaryMessage {
			read.Write(message)
		} else if strings.Contains(string(message), `"type":"end"`) {
			break
		}
	}

	require.Equal(t, written, read.String())
}
