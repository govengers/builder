//go:build linux || darwin

package serverconn_test

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/serverconn"
	"github.com/govengers/builder/internal/serverconn/serverconntest"
)

// A connection's silence is noticed within seconds; one that sends files keeps a receiver that
// reads nothing for a while (B164).
func TestEveryConnectionIsProbedAndOnlyOnesThatSendNoFilesBoundUnacknowledgedBytes(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(server.Close)

	for name, dialer := range map[string]struct {
		dialer     *net.Dialer
		unanswered bool
	}{"requests": {serverconn.Dialer(time.Second), true}, "files": {serverconn.KeepaliveDialer(time.Second), false}} {
		t.Run(name, func(t *testing.T) {
			connection, err := dialer.dialer.DialContext(t.Context(), "tcp", server.Listener.Addr().String())
			require.NoError(t, err)
			t.Cleanup(func() { _ = connection.Close() })

			serverconntest.Require(t, connection, dialer.unanswered)
		})
	}
}

// HTTP/2 carries every request on one connection, which is also pinged.
func TestATransportPingsASilentConnection(t *testing.T) {
	t.Parallel()
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(writer, "ok")
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	t.Cleanup(server.Close)
	transport := serverconn.Transport(server.Client().Transport.(*http.Transport).Clone(), serverconn.Dialer(time.Second)) //nolint:forcetypeassert // httptest's own
	ctx, connections := serverconntest.Watch(t.Context())
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL, nil)
	require.NoError(t, err)

	response, err := (&http.Client{Transport: transport}).Do(request)

	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	assert.Equal(t, 2, response.ProtoMajor, "still HTTP/2")
	assert.Equal(t, 5*time.Second, transport.HTTP2.SendPingTimeout)
	assert.Equal(t, 5*time.Second, transport.HTTP2.PingTimeout)
	connections.Require(t, true)
}
