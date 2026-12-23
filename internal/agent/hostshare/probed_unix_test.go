//go:build linux || darwin

package hostshare_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/govengers/builder/internal/agent/hostshare"
	"github.com/govengers/builder/internal/serverconn/serverconntest"
	"github.com/stretchr/testify/require"
)

// The relay's connections bound unacknowledged bytes, the file transfers' do not: a server that
// reads an upload slowly would be cut (B164).
func TestTheConnectionsToTheServerAreProbed(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {}))
	t.Cleanup(server.Close)
	source, err := hostshare.NewServerSource(&hostshare.ServerSourceOptions{ServerURL: server.URL, Key: "key"})
	require.NoError(t, err)
	fetching, relayed := serverconntest.Watch(t.Context())
	remote, err := source.Open(fetching, uuid.New())
	require.NoError(t, err)
	t.Cleanup(func() { _ = remote.Close() })
	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, strings.TrimSuffix(remote.URL, "/")+"/info/refs?service=git-upload-pack", nil)
	require.NoError(t, err)
	request.Header.Set("Git-Protocol", "version=2")
	response, err := http.DefaultClient.Do(request)
	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	files, err := hostshare.NewServerFiles(&hostshare.ServerFilesOptions{ServerURL: server.URL, Key: "key"})
	require.NoError(t, err)
	path, _ := sourceFile(t, "content")
	ctx, connections := serverconntest.Watch(t.Context())

	_, err = files.Put(ctx, uuid.New(), "out", path, false)

	require.NoError(t, err)
	relayed.Require(t, true)
	connections.Require(t, false)
}
