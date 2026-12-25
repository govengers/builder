package cli

import (
	"net/http/httptest"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/serverconn"
)

// The transport the CLI reaches its server with dials raced (B181): a first attempt that hangs,
// held here before it connects, is answered by the next one.
func TestTheClientsTransportDialsRaced(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(nil)
	t.Cleanup(server.Close)
	dialer := serverconn.Dialer(connectTimeout)
	var attempts atomic.Int32
	held := make(chan struct{})
	t.Cleanup(func() { close(held) })
	options := dialer.Control
	dialer.Control = func(network, address string, raw syscall.RawConn) error {
		if attempts.Add(1) == 1 {
			select {
			case <-held:
			case <-time.After(10 * time.Second):
			}
		}
		return options(network, address, raw)
	}
	began := time.Now()

	connection, err := serverTransport(dialer).DialContext(t.Context(), "tcp", server.Listener.Addr().String())

	require.NoError(t, err)
	require.NoError(t, connection.Close())
	assert.Less(t, time.Since(began), 8*time.Second, "the held attempt was not waited for")
	assert.Equal(t, int32(2), attempts.Load())
}
