package push_test

import (
	"bytes"
	"encoding/base64"
	"encoding/pem"
	"fmt"
	"io/fs"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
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

// A server that answers late, its connection standing, gets one git push (B181).
func TestPushLetsASlowServerAnswer(t *testing.T) {
	isolateGit(t)
	remote := newGitRemoteWith(t, "sha1", func(handler http.Handler) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			time.Sleep(1500 * time.Millisecond)
			handler.ServeHTTP(writer, request)
		}))
	})
	repository := newCallerRepository(t)
	taken, err := snapshot.Take(t.Context(), repository.root)
	require.NoError(t, err)
	recorded := recordGitArguments(t)
	pusher, err := push.New(&push.Options{InitialBackoff: time.Millisecond, ConnectTimeout: 500 * time.Millisecond})
	require.NoError(t, err)

	_, err = pusher.Push(t.Context(), repository.root, taken, remote.target())

	require.NoError(t, err)
	arguments, err := os.ReadFile(filepath.Clean(recorded))
	require.NoError(t, err)
	assert.Equal(t, 1, strings.Count(string(arguments), "push --quiet"), string(arguments))
}

// Over HTTP/2 a newer curl writes the credential into its trace in clear with some versions of
// git: nothing of it reaches the disk or an error.
func TestPushKeepsItsTokenOutOfFilesAndErrorsOverHTTP2(t *testing.T) {
	for _, refused := range []bool{false, true} {
		t.Run(fmt.Sprintf("refused %t", refused), func(t *testing.T) {
			isolateGit(t)
			temporary := t.TempDir()
			var secrets []string
			var protocols, leaked sync.Map
			remote := newGitRemoteWith(t, "sha1", func(handler http.Handler) *httptest.Server {
				server := httptest.NewUnstartedServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
					protocols.Store(request.Proto, true)
					for _, file := range filesHolding(temporary, secrets) { // while git runs
						leaked.Store(file, true)
					}
					handler.ServeHTTP(writer, request)
				}))
				server.EnableHTTP2 = true
				server.StartTLS()
				return server
			})
			authority := filepath.Join(t.TempDir(), "authority.pem")
			certificate := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: remote.server.Certificate().Raw})
			require.NoError(t, os.WriteFile(authority, certificate, 0o600))
			t.Setenv("GIT_SSL_CAINFO", authority)
			remote.refuseTokenAtPack = refused
			target := remote.target()
			secrets = []string{target.PushToken, base64.StdEncoding.EncodeToString([]byte(target.RunID + ":" + target.PushToken))}
			repository := newCallerRepository(t)
			taken, err := snapshot.Take(t.Context(), repository.root)
			require.NoError(t, err)
			t.Setenv("TMPDIR", temporary) // the push's scratch directory

			_, err = newPusher(t).Push(t.Context(), repository.root, taken, target)

			if refused {
				require.ErrorIs(t, err, push.ErrTokenRefused)
				for _, secret := range secrets {
					assert.NotContains(t, err.Error(), secret)
				}
				assert.NotContains(t, err.Error(), "Send header")
			} else {
				require.NoError(t, err)
			}
			_, spoken := protocols.Load("HTTP/2.0")
			assert.True(t, spoken, "git spoke HTTP/2")
			leaked.Range(func(file, _ any) bool {
				t.Errorf("%s holds the credential", file)
				return true
			})
			assert.Empty(t, filesHolding(temporary, secrets))
		})
	}
}

// filesHolding are the files under directory that hold one of the secrets.
func filesHolding(directory string, secrets []string) []string {
	var holding []string
	root, err := os.OpenRoot(directory)
	if err != nil {
		return nil
	}
	defer func() { _ = root.Close() }()
	_ = fs.WalkDir(root.FS(), ".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil || !entry.Type().IsRegular() {
			return nil //nolint:nilerr // a file that is gone meanwhile holds nothing
		}
		content, err := root.ReadFile(path)
		if err != nil {
			return nil //nolint:nilerr // as above
		}
		for _, secret := range secrets {
			if bytes.Contains(content, []byte(secret)) {
				holding = append(holding, path)
			}
		}
		return nil
	})
	return holding
}
