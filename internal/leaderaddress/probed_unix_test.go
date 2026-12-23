//go:build linux || darwin

package leaderaddress

import (
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/govengers/builder/internal/serverconn/serverconntest"
	"github.com/stretchr/testify/require"
)

// The publisher's connection to the cluster's API notices a dead node, unacknowledged bytes included.
func TestThePublishersConnectionIsProbed(t *testing.T) {
	t.Parallel()
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		_, _ = writer.Write([]byte("{}"))
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	t.Cleanup(server.Close)
	host, port, _ := strings.Cut(strings.TrimPrefix(server.URL, "https://"), ":")
	directory := t.TempDir()
	authority := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	require.NoError(t, os.WriteFile(filepath.Join(directory, "ca.crt"), authority, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(directory, "token"), []byte("token"), 0o600))
	api, err := inCluster(directory, host, port)
	require.NoError(t, err)
	ctx, connections := serverconntest.Watch(t.Context())

	require.NoError(t, api.do(ctx, asked{method: http.MethodGet, path: "/", take: &service{}}))

	connections.Require(t, true)
}
