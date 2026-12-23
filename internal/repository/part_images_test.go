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
