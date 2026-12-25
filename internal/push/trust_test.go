package push_test

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/netfail"
	"github.com/govengers/builder/internal/netfail/netfailtest"
	"github.com/govengers/builder/internal/push"
	"github.com/govengers/builder/internal/snapshot"
)

// git says of a certificate that does not verify what a push tells apart by its text: tried again
// once the command has verified one, final before.
func TestPushOutlastsAnUnverifiedCertificateAfterAVerifiedOne(t *testing.T) {
	isolateGit(t)
	var server *netfailtest.Server
	remote := newGitRemoteWith(t, "sha1", func(handler http.Handler) *httptest.Server {
		server = netfailtest.New(t, handler)
		return server.Server
	})
	authority := filepath.Join(t.TempDir(), "authority.pem")
	require.NoError(t, os.WriteFile(authority, server.Authority(), 0o600))
	t.Setenv("GIT_SSL_CAINFO", authority)
	caller := newCallerRepository(t)
	caller.write("file.txt", "content\n")
	taken, err := snapshot.Take(t.Context(), caller.root)
	require.NoError(t, err)

	server.Stranger(1 << 20)
	_, err = newPusher(t).Push(t.Context(), caller.root, taken, remote.target())
	require.ErrorIs(t, err, push.ErrNotSent)
	require.ErrorContains(t, err, "certificate")
	require.Equal(t, 1, server.Handshakes(), "the first contact is final at once")

	trust := &netfail.Trust{}
	trust.Verified()
	target := remote.target()
	target.Trust = trust
	server.Stranger(2)
	_, err = newPusher(t).Push(t.Context(), caller.root, taken, target)
	require.NoError(t, err)

	// a git that never comes to verify it is given up after the certificates' own bound
	trust.Bound = 300 * time.Millisecond
	server.Stranger(1 << 20)
	started := time.Now()
	_, err = newPusher(t).Push(t.Context(), caller.root, taken, target)
	require.ErrorContains(t, err, "certificate")
	require.Less(t, time.Since(started), 30*time.Second)
}
