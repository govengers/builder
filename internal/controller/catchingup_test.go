package controller_test

import (
	"bytes"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
)

// closableGate is a catch-up that has, or has not, come to every project.
type closableGate struct{ closed, unproven atomic.Bool }

func (g *closableGate) Ready(uuid.UUID) error {
	if g.closed.Load() {
		return model.ErrCatchingUp
	}
	return nil
}

func (g *closableGate) Assignable(uuid.UUID, uuid.UUID) bool {
	return !g.closed.Load() && !g.unproven.Load()
}

// An agent's budget for a step has no room for the usual wait: while a new leader catches up it
// is told to come again in a second (B166).
func TestAnAgentIsToldToComeAgainAtOnceDuringACatchUp(t *testing.T) {
	t.Parallel()
	gate := &closableGate{}
	held := assignedOn(t, testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true, Gate: gate, Assignable: gate.Assignable}))
	gate.closed.Store(true)
	for path, method := range map[string]string{
		"/api/v1/agents/objects/" + held.assign.Project.String() + ".git/git-upload-pack":                                http.MethodPost,
		"/api/v1/agents/blobs/" + strings.Repeat("a", 64) + "?assignment=" + held.assign.Assignment.String() + "&name=a": http.MethodGet,
	} {
		request, err := http.NewRequestWithContext(t.Context(), method, held.application.Server.URL+path, bytes.NewReader(fetchRequestOf(100)))
		require.NoError(t, err)
		request.Header.Set("Content-Type", "application/x-git-upload-pack-request")
		request.Header.Set("Git-Protocol", "version=2")
		request.SetBasicAuth("agent", held.key)
		request.Header.Set("Git-Protocol", "version=2")

		response, err := held.application.Server.Client().Do(request)

		require.NoError(t, err)
		require.NoError(t, response.Body.Close())
		require.Equal(t, http.StatusServiceUnavailable, response.StatusCode, path)
		require.Equal(t, "1", response.Header.Get("Retry-After"), path)
	}

	gate.closed.Store(false)

	// The project is open and the agent's run still without proof: the same answer at its
	// authorization, not a failure.
	gate.unproven.Store(true)
	request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, held.application.Server.URL+"/api/v1/agents/objects/"+held.assign.Project.String()+".git/git-upload-pack", bytes.NewReader(fetchRequestOf(100)))
	require.NoError(t, err)
	request.Header.Set("Content-Type", "application/x-git-upload-pack-request")
	request.Header.Set("Git-Protocol", "version=2")
	request.SetBasicAuth("agent", held.key)
	response, err := held.application.Server.Client().Do(request)
	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	require.Equal(t, http.StatusServiceUnavailable, response.StatusCode)
	require.Equal(t, "1", response.Header.Get("Retry-After"))
	gate.unproven.Store(false)

	require.Equal(t, http.StatusOK, requestObjects(t, held.application, objectsRequest{project: held.assign.Project.String(), user: "agent", key: held.key, upload: true, body: fetchRequestOf(100)}), "once caught up")
}
