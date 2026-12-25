package push

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/git"
)

// The trace the push watches git with holds the request's headers: git writes the credential
// redacted, which this holds it to.
func TestGitsTraceHoldsNoCredential(t *testing.T) {
	server := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(server.Close)
	scratch := t.TempDir()
	target := Target{RunID: "run", PushToken: "the-push-token"}
	trace := filepath.Join(scratch, "trace")

	_, err := git.Run(t.Context(), git.Invocation{
		Directory:   scratch,
		Arguments:   []string{"ls-remote", server.URL + "/project.git"},
		Environment: append(pushEnvironment(scratch, target), "GIT_DIR=", "GIT_TRACE_CURL="+trace, "GIT_TRACE_CURL_NO_DATA=1"),
	})

	require.Error(t, err)
	written, err := os.ReadFile(filepath.Clean(trace))
	require.NoError(t, err)
	assert.Contains(t, string(written), requestSent)
	assert.Contains(t, string(written), "Authorization: Basic <redacted>")
	assert.NotContains(t, string(written), basicCredential(target))
}
