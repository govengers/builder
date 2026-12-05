//go:build e2e

package e2e

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/pkg/api"
)

// A packed-refs.lock a killed git left in a project's repository would fail the accept of every
// pushed run (its delete of refs/runs/<run id>): the leader's start removes it before it admits a
// push, says so on its event, and the next pushed run is judged (B75).
func TestTheStartRemovesAStalePackedRefsLockBeforeTheFirstAccept(t *testing.T) {
	t.Parallel()
	database, data := postgres.Database(t), t.TempDir()
	first := startWith(t, launch{database: database, data: data, until: "startup.lead"})
	created, err := first.client(t, adminKey).CreateProject(t.Context(), api.CreateProjectRequest{Name: "builder", Image: "example.com/sandbox:1", Recipes: []api.Recipe{
		recipe("check", 60, "sh", "-c", "echo ok"),
	}}, nil)
	require.NoError(t, err)
	_, frame := first.follow(t, first.submit(t, first.client(t, adminKey), "check").ID.String())
	require.Equal(t, "green", *frame.Verdict, "the repository exists")
	first.stop(t)
	repository := filepath.Join(data, "git", created.ID.String()+".git")
	require.DirExists(t, repository)
	lock := filepath.Join(repository, "packed-refs.lock")
	require.NoError(t, os.WriteFile(lock, nil, 0o600))

	second := startWith(t, launch{database: database, data: data, until: "startup.lead"})
	requested := second.submit(t, second.client(t, adminKey), "check")
	_, frame = second.follow(t, requested.ID.String())
	require.NotNil(t, frame.Verdict, "the run was taken: its accept deleted refs/runs/<run id>")
	require.Equal(t, "green", *frame.Verdict)
	require.NoFileExists(t, lock)
	event := second.events.await(t, 10*time.Second, func(event map[string]any) bool { return event["name"] == "startup.ref_locks" })
	locks := event["git"].(map[string]any)["stale_ref_locks"].([]any)
	require.Len(t, locks, 1)
	require.Equal(t, created.ID.String(), locks[0].(map[string]any)["repository"])
}
