package follow

import (
	"bytes"
	"crypto/tls"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/netfail"
	"github.com/govengers/builder/internal/netfail/netfailtest"
	"github.com/govengers/builder/internal/patience"
)

// A follow that has opened no connection yet meets a certificate that does not verify, as a proxy
// presents before it has loaded the server's. Where the command has verified one, it dials again
// and sends nothing meanwhile; where it has not, that is a wrong setting and final at once. Its
// patience ending names the certificate.
func TestFollowOutlastsAnUnverifiedCertificateAfterAVerifiedOne(t *testing.T) {
	t.Parallel()
	testCases := []struct {
		name      string
		verified  bool
		strangers int
		bound     time.Duration
		// certificates is the trust's own bound, 0 for its default
		certificates time.Duration
		handshakes   int
		arrived      int32
		failure      string
	}{
		{name: "verified before", verified: true, strangers: 2, handshakes: 3, arrived: 1},
		{name: "first contact", strangers: 2, handshakes: 1, failure: "x509"},
		{name: "never right again", verified: true, strangers: 1 << 20, bound: 300 * time.Millisecond, failure: "no progress from the server for 300ms at offset 0: connect to the log stream of run 1: tls: failed to verify certificate"},
		{name: "wrong for good", verified: true, strangers: 1 << 20, certificates: 200 * time.Millisecond, failure: "connect to the log stream of run 1: tls: failed to verify certificate"},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			var arrived atomic.Int32
			server := netfailtest.New(t, http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
				arrived.Add(1)
				connection, err := (&websocket.Upgrader{}).Upgrade(writer, request, nil)
				if err != nil {
					return
				}
				defer func() { _ = connection.Close() }()
				_ = connection.WriteJSON(map[string]any{"type": "end", "state": "finished", "verdict": "green", "offset": 0})
				_, _, _ = connection.ReadMessage() // until the follower has the end and goes
			}))
			server.Stranger(testCase.strangers)
			trust := &netfail.Trust{Bound: testCase.certificates}
			if testCase.verified {
				trust.Verified()
			}
			follower, err := New(&Options{ServerURL: server.URL, APIKey: "builder_test-key", Trust: trust, Limits: patience.Limits{Patience: testCase.bound, InitialBackoff: time.Millisecond, MaximumBackoff: 20 * time.Millisecond}})
			require.NoError(t, err)
			follower.dialer.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: server.Roots()}

			_, err = follower.Follow(t.Context(), "1", 0, &bytes.Buffer{}, Events{})

			if testCase.failure != "" {
				require.ErrorContains(t, err, testCase.failure)
			} else {
				require.NoError(t, err)
			}
			if testCase.handshakes > 0 {
				require.Equal(t, testCase.handshakes, server.Handshakes())
			}
			require.Equal(t, testCase.arrived, arrived.Load(), "requests that reached the server")
		})
	}
}

// The log's own connection is a verified one too: what follows it in the command may count on it.
func TestAFollowTellsOfAVerifiedCertificate(t *testing.T) {
	t.Parallel()
	server := netfailtest.New(t, http.NotFoundHandler())
	trust := &netfail.Trust{}
	follower, err := New(&Options{ServerURL: server.URL, APIKey: "builder_test-key", Trust: trust})
	require.NoError(t, err)
	follower.dialer.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: server.Roots()}

	_, err = follower.Follow(t.Context(), "1", 0, &bytes.Buffer{}, Events{})

	require.ErrorIs(t, err, ErrRefused)
	require.True(t, trust.Reached())
}
