package follow

import (
	"io"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
)

// heardWire is a connection that keeps the read deadline it was given and the handlers of the
// server's pings and pongs, so that a test calls them itself.
type heardWire struct {
	deadline   time.Time
	ping, pong func(string) error
	written    []int
}

func (w *heardWire) SetReadDeadline(deadline time.Time) error { w.deadline = deadline; return nil }
func (w *heardWire) SetPingHandler(handle func(string) error) { w.ping = handle }
func (w *heardWire) SetPongHandler(handle func(string) error) { w.pong = handle }
func (w *heardWire) NextReader() (int, io.Reader, error)      { return 0, nil, io.EOF }
func (w *heardWire) WriteControl(messageType int, _ []byte, _ time.Time) error {
	w.written = append(w.written, messageType)
	return nil
}

// Until a pong was seen the way may not carry pings: a connection that answers none is not given
// up at the idle timeout, only after unprovenFactor times as long, and the server's own pings
// keep it. Its first pong binds it to the idle timeout.
func TestAWayThatPassesNoPongsIsKept(t *testing.T) {
	t.Parallel()
	const idleTimeout = time.Hour
	wire, ponged := &heardWire{}, false
	reader := &frameReader{connection: wire, idleTimeout: idleTimeout, life: &life{ponged: &ponged}, asking: time.NewTimer(idleTimeout)}
	allowed := func(sign func(), want time.Duration) {
		t.Helper()
		before := time.Now()
		sign()
		require.WithinRange(t, wire.deadline, before.Add(want), time.Now().Add(want))
	}

	allowed(reader.prepare, unprovenFactor*idleTimeout)
	allowed(func() { require.NoError(t, wire.ping("")) }, unprovenFactor*idleTimeout)
	require.Equal(t, []int{websocket.PongMessage}, wire.written, "the server's ping answered")
	allowed(func() { require.NoError(t, wire.pong("")) }, idleTimeout)
	allowed(func() { require.NoError(t, wire.ping("")) }, idleTimeout)
}
