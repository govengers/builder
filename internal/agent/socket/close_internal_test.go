package socket

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
)

// The 1007 of a malformed greeting is written by the dial's deadline, also when the connection's
// writes are blocked (a server that reads nothing), never for writeTimeout's 10 s.
func TestABlockedCloseBeforeTheWelcomeEndsByTheDialsDeadline(t *testing.T) {
	t.Parallel()
	upgrader := websocket.Upgrader{}
	held := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		conn, err := upgrader.Upgrade(writer, request, nil)
		if err != nil {
			return
		}
		<-held // reads nothing: the agent's writes back up
		_ = conn.Close()
	}))
	t.Cleanup(server.Close)
	t.Cleanup(func() { close(held) })
	conn, response, err := websocket.DefaultDialer.DialContext(t.Context(), "ws"+strings.TrimPrefix(server.URL, "http"), nil)
	require.NoError(t, err)
	_ = response.Body.Close()
	t.Cleanup(func() { _ = conn.Close() })
	current := &connection{conn: conn, deadline: time.Now().Add(500 * time.Millisecond)}
	blocked := make(chan struct{})
	go func() {
		defer close(blocked)
		_ = current.writeBy(strings.Repeat("x", 64<<20), time.Now().Add(5*time.Second)) // fills every buffer and holds the writer
	}()
	time.Sleep(100 * time.Millisecond)
	began := time.Now()
	err = current.closeMalformed(errFake)
	require.Error(t, err)
	require.Less(t, time.Since(began), 2*time.Second, "by the dial's deadline, not writeTimeout")
	_ = conn.Close()
	<-blocked
}

var errFake = errors.New("a malformed welcome")
