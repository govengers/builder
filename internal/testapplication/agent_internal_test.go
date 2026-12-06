package testapplication

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
)

// A frame that arrives together with the connection's end, while a read is about to wait, is
// taken before the end is answered: the queue and the end are read together, the channels only
// wake (review of #75).
func TestAFrameBeforeTheCloseIsTakenWhenBothArriveWhileAReadWaits(t *testing.T) {
	t.Parallel()
	send := make(chan struct{})
	upgrader := websocket.Upgrader{}
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		connection, err := upgrader.Upgrade(writer, request, nil)
		if err != nil {
			return
		}
		defer func() { _ = connection.Close() }()
		<-send
		_ = connection.WriteMessage(websocket.TextMessage, []byte(`{"type":"last"}`))
		_ = connection.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
	}))
	t.Cleanup(server.Close)
	connection, response, err := websocket.DefaultDialer.DialContext(t.Context(), "ws"+strings.TrimPrefix(server.URL, "http"), nil)
	require.NoError(t, err)
	_ = response.Body.Close()
	agent := newFakeAgent(t, connection, AgentDial{})
	var once sync.Once
	agent.waiting = func() { // the frame, the end and its wake all land before this read waits
		once.Do(func() {
			close(send)
			<-agent.ended
		})
	}

	data, err := agent.Next(5 * time.Second)
	require.NoError(t, err)
	require.JSONEq(t, `{"type":"last"}`, string(data))
	_, err = agent.Next(5 * time.Second)
	var closed *websocket.CloseError
	require.ErrorAs(t, err, &closed)
	require.Equal(t, websocket.CloseNormalClosure, closed.Code)
}
