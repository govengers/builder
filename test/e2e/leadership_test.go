//go:build e2e

package e2e

import (
	"context"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// status answers the status of a GET of path on the server, with the admin key.
func (b *builder) status(t *testing.T, path string) int {
	t.Helper()
	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, b.serverURL+path, http.NoBody)
	require.NoError(t, err)
	request.Header.Set("Authorization", "Bearer "+adminKey)
	response, err := http.DefaultClient.Do(request)
	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	return response.StatusCode
}

// metrics is the server's /metrics.
func (b *builder) metrics(t *testing.T) string {
	t.Helper()
	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, b.metricsURL, http.NoBody)
	require.NoError(t, err)
	response, err := http.DefaultClient.Do(request)
	require.NoError(t, err)
	defer func() { require.NoError(t, response.Body.Close()) }()
	body, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	return string(body)
}

// event answers the first wide event of the server with that name.
func (b *builder) event(name string) map[string]any {
	for _, event := range b.events.all() {
		if event["name"] == name {
			return event
		}
	}
	return nil
}

func TestAServerWithAnotherInstallationIdRefusesTheDatabase(t *testing.T) {
	t.Parallel()
	database := postgres.Database(t)
	first := startWith(t, launch{database: database, data: t.TempDir(), until: "startup.lead"})
	installation, err := os.ReadFile(filepath.Join(first.data, "installation-id"))
	require.NoError(t, err)
	first.stop(t)

	other := startWith(t, launch{database: database, data: t.TempDir(), until: "startup.listen"})
	<-other.exited
	require.Error(t, *other.exit, "the server fails its start")
	require.Contains(t, other.events.text(), "the database belongs to installation "+strings.TrimSpace(string(installation)), "B81 (2)")
	require.Nil(t, other.event("startup.lead"), "it never led")
}

func TestASecondServerOnTheDataDirectoryIsAStandbyUntilTheFirstEnds(t *testing.T) {
	t.Parallel()
	database, data := postgres.Database(t), t.TempDir()
	first := startWith(t, launch{database: database, data: data, until: "startup.lead"})
	second := startWith(t, launch{database: database, data: data, until: "startup.data_lock"})

	require.Equal(t, http.StatusOK, second.status(t, "/api/health"), "a standby lives")
	require.Equal(t, http.StatusServiceUnavailable, second.status(t, "/api/ready"), "and is not ready (B81)")
	require.Equal(t, http.StatusServiceUnavailable, second.status(t, "/api/v1/projects"), "and serves no API")
	require.Equal(t, http.StatusOK, first.status(t, "/api/v1/projects"))
	require.Contains(t, second.metrics(t), `builder_leadership_state{state="standby"} 1`, "a standby reports itself")
	require.Contains(t, first.metrics(t), `builder_leadership_state{state="leading"} 1`)

	first.stop(t)
	led := make(chan struct{})
	go func() {
		defer close(led)
		second.awaitEvent(context.WithoutCancel(t.Context()), "startup.lead")
	}()
	select {
	case <-led:
	case <-second.exited:
		t.Fatalf("the standby ended instead of leading: %v\n%s", *second.exit, second.events.text())
	}
	require.Equal(t, http.StatusOK, second.status(t, "/api/v1/projects"), "the standby leads once the first server ended")
	require.EqualValues(t, 1, first.event("startup.lead")["leadership"].(map[string]any)["epoch"])
	require.EqualValues(t, 2, second.event("startup.lead")["leadership"].(map[string]any)["epoch"], "every acquisition raises the epoch")
}
