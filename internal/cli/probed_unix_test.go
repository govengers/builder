//go:build linux || darwin

package cli_test

import (
	"net/http"
	"testing"

	"github.com/govengers/builder/internal/serverconn/serverconntest"
	"github.com/stretchr/testify/require"
)

// The CLI's own transport notices a silent server (B164).
func TestAPIClientsConnectionIsProbed(t *testing.T) {
	apiClient := newAPIClient(t, func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(http.StatusNotFound)
	})
	ctx, connections := serverconntest.Watch(t.Context())

	_, err := apiClient.Run(ctx, runID)

	require.Error(t, err)
	connections.Require(t, true)
}
