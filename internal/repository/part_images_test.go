package repository_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/testapplication"
)

// A parts column that holds no list reads as no parts: the images of every project are still read.
func TestADamagedPartsColumnEndsNoReadOfTheImages(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	run := queuedRun(t, repositories)
	_, err := pool.Exec(t.Context(), "UPDATE recipes SET command = NULL, units = NULL, parts = '{}'::jsonb WHERE project_id = $1", run.ProjectID)
	require.NoError(t, err)

	images, err := repositories.Projects.Images(t.Context())

	require.NoError(t, err)
	require.NotEmpty(t, images)
}

// The images of a project's open runs are read with its own, each once and sorted, so a read that
// finds the same images answers the same list (B91, B143); an ended run's is not.
func TestTheImagesOfOpenRunsAreTargets(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	run := queuedRun(t, repositories)
	_, err := pool.Exec(t.Context(), "UPDATE projects SET image = 'example.com/b:1' WHERE id = $1", run.ProjectID)
	require.NoError(t, err)
	_, err = pool.Exec(t.Context(), "UPDATE runs SET image = 'example.com/a:1' WHERE id = $1", run.ID)
	require.NoError(t, err)
	named := func() []string {
		images, err := repositories.Projects.Images(t.Context())
		require.NoError(t, err)
		var references []string
		for _, image := range images {
			references = append(references, image.Image)
		}
		return references
	}

	for _, state := range []string{"queued", "waiting", "running"} {
		_, err = pool.Exec(t.Context(), "UPDATE runs SET state = $2 WHERE id = $1", run.ID, state)
		require.NoError(t, err)
		require.Equal(t, []string{"example.com/a:1", "example.com/b:1"}, named(), state)
	}

	// A split run that waits has no part rows yet: its parts' images stand in its copied recipe.
	_, err = pool.Exec(t.Context(), `UPDATE runs SET state = 'waiting', command = NULL, parts = '[{"name": "browser", "image": "example.com/c:1"}, {"name": "lint"}]' WHERE id = $1`, run.ID)
	require.NoError(t, err)
	require.Equal(t, []string{"example.com/a:1", "example.com/b:1", "example.com/c:1"}, named(), "its parts")
	_, err = pool.Exec(t.Context(), `UPDATE runs SET parts = '{}' WHERE id = $1`, run.ID)
	require.NoError(t, err)
	require.Equal(t, []string{"example.com/a:1", "example.com/b:1"}, named(), "a damaged column reads as no parts")

	_, err = pool.Exec(t.Context(), "UPDATE runs SET state = 'cancelled', cancelled_at = now() WHERE id = $1", run.ID)
	require.NoError(t, err)
	require.Equal(t, []string{"example.com/b:1"}, named())
}
