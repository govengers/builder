package push_test

import (
	"encoding/pem"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/push"
	"github.com/govengers/builder/internal/snapshot"
)

// holding accepts as its listener does, but keeps the connections from skip on, held of them,
// and says nothing on them: a TLS handshake there never ends.
type holding struct {
	net.Listener

	mutex    sync.Mutex
	skip     int
	held     int
	accepted int
	kept     []net.Conn
}

func (h *holding) Accept() (net.Conn, error) {
	for {
		connection, err := h.Listener.Accept()
		if err != nil {
			return nil, err
		}
		h.mutex.Lock()
		number := h.accepted
		h.accepted++
		keep := number >= h.skip && number < h.skip+h.held
		if keep {
			h.kept = append(h.kept, connection)
		}
		h.mutex.Unlock()
		if !keep {
			return connection, nil
		}
	}
}

func (h *holding) Close() error {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	for _, connection := range h.kept {
		_ = connection.Close()
	}
	return h.Listener.Close()
}

func (h *holding) connections() (accepted, kept int) {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	return h.accepted, len(h.kept)
}

// newHeldRemote is a TLS remote whose connections after the first, held of them, hang: the
// first is the read of the advertisement, the ones after it git push's.
func newHeldRemote(t *testing.T, held int) (*gitRemote, *holding) {
	t.Helper()
	var listener *holding
	remote := newGitRemoteWith(t, "sha1", func(handler http.Handler) *httptest.Server {
		server := httptest.NewUnstartedServer(handler)
		listener = &holding{Listener: server.Listener, skip: 1, held: held}
		server.Listener = listener
		server.StartTLS()
		return server
	})
	authority := filepath.Join(t.TempDir(), "authority.pem")
	certificate := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: remote.server.Certificate().Raw})
	require.NoError(t, os.WriteFile(authority, certificate, 0o600))
	t.Setenv("GIT_SSL_CAINFO", authority)
	return remote, listener
}

// A connection of git push that hangs before any request went out is given up with its git,
// and the next git draws another one (B181).
func TestPushStartsGitAgainWhereItsConnectionHangs(t *testing.T) {
	isolateGit(t)
	remote, listener := newHeldRemote(t, 2)
	repository := newCallerRepository(t)
	taken, err := snapshot.Take(t.Context(), repository.root)
	require.NoError(t, err)
	pusher, err := push.New(&push.Options{InitialBackoff: time.Millisecond, ConnectTimeout: time.Second})
	require.NoError(t, err)
	began := time.Now()

	_, err = pusher.Push(t.Context(), repository.root, taken, remote.target())

	require.NoError(t, err)
	assert.Less(t, time.Since(began), 20*time.Second, "not the 300 s of the handshake")
	_, kept := listener.connections()
	assert.Equal(t, 2, kept, "both hung connections were given up")
}
