package blobs_test

import (
	"crypto/sha256"
	"encoding/hex"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/iotest"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/blobs"
	"github.com/govengers/builder/internal/model"
)

func newStore(t *testing.T) (*blobs.Store, string) {
	t.Helper()
	directory := filepath.Join(t.TempDir(), blobs.DirectoryName)
	store, err := blobs.NewStore(directory)
	require.NoError(t, err)
	return store, directory
}

func hashOf(content string) string {
	digest := sha256.Sum256([]byte(content))
	return hex.EncodeToString(digest[:])
}

func written(t *testing.T, store *blobs.Store, project uuid.UUID, content string) string {
	t.Helper()
	hash := hashOf(content)
	staged, err := store.Stage(project, hash, strings.NewReader(content))
	require.NoError(t, err)
	require.Equal(t, int64(len(content)), staged.Size)
	require.NoError(t, staged.Publish())
	require.NoError(t, staged.Discard(), "nothing to discard once published")
	return hash
}

func requireContent(t *testing.T, store *blobs.Store, project uuid.UUID, hash, content string) {
	t.Helper()
	file, err := store.Open(project, hash)
	require.NoError(t, err)
	got, err := io.ReadAll(file)
	require.NoError(t, err)
	require.NoError(t, file.Close())
	require.Equal(t, content, string(got))
}

func filesIn(t *testing.T, directory string) []string {
	t.Helper()
	entries, err := os.ReadDir(directory)
	require.NoError(t, err)
	names := []string{}
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names
}

func TestABlobIsKeptOnlyUnderTheHashOfItsBytes(t *testing.T) {
	t.Parallel()
	store, directory := newStore(t)
	project := uuid.New()

	_, err := store.Stage(project, hashOf("other"), strings.NewReader("content"))
	require.ErrorIs(t, err, blobs.ErrMismatch)
	_, err = store.Stage(project, hashOf("content"), io.MultiReader(strings.NewReader("cont"), iotest.ErrReader(io.ErrUnexpectedEOF)))
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.Empty(t, filesIn(t, filepath.Join(directory, project.String())))

	hash := written(t, store, project, "content")

	requireContent(t, store, project, hash, "content")
	size, kept, err := store.Keep(project, hash)
	require.NoError(t, err)
	require.True(t, kept)
	require.Equal(t, int64(7), size)
	foreign := uuid.New()
	_, kept, err = store.Keep(foreign, hash)
	require.NoError(t, err)
	require.False(t, kept, "blobs are a project's own")
	_, err = store.Open(foreign, hash)
	require.ErrorIs(t, err, model.ErrNotFound)
}

func TestTwoUploadsOfOneHashAtOnceKeepItOnce(t *testing.T) {
	t.Parallel()
	store, directory := newStore(t)
	project, content := uuid.New(), strings.Repeat("content", 1<<15)
	var uploads sync.WaitGroup
	failures := make([]error, 8)
	for upload := range failures {
		uploads.Go(func() {
			staged, err := store.Stage(project, hashOf(content), strings.NewReader(content))
			if err == nil {
				err = staged.Publish()
			}
			failures[upload] = err
		})
	}
	uploads.Wait()

	for _, err := range failures {
		require.NoError(t, err)
	}
	require.Equal(t, []string{hashOf(content)}, filesIn(t, filepath.Join(directory, project.String())))
	requireContent(t, store, project, hashOf(content), content)
}

// What was staged and not published leaves nothing.
func TestADiscardedUploadLeavesNothing(t *testing.T) {
	t.Parallel()
	store, directory := newStore(t)
	project := uuid.New()
	staged, err := store.Stage(project, hashOf("content"), strings.NewReader("content"))
	require.NoError(t, err)
	_, kept, err := store.Keep(project, hashOf("content"))
	require.NoError(t, err)
	require.False(t, kept, "staged is not in place")

	require.NoError(t, staged.Discard())

	require.Empty(t, filesIn(t, filepath.Join(directory, project.String())))
}

// A blob whose entry could not be synced is synced again before it counts as there: no row may name
// what a power loss can still take.
func TestAKeptBlobIsSyncedAgain(t *testing.T) {
	t.Parallel()
	if os.Geteuid() == 0 {
		t.Skip("root opens every directory")
	}
	store, directory := newStore(t)
	project := uuid.New()
	beside := filepath.Join(directory, project.String())
	staged, err := store.Stage(project, hashOf("content"), strings.NewReader("content"))
	require.NoError(t, err)
	// written and searched, never opened: the rename works and the directory's sync fails
	require.NoError(t, os.Chmod(beside, 0o300))       //nolint:gosec // G302: the test's own directory
	t.Cleanup(func() { _ = os.Chmod(beside, 0o700) }) //nolint:gosec // G302: the test's own directory
	require.ErrorIs(t, staged.Publish(), fs.ErrPermission)

	_, kept, err := store.Keep(project, hashOf("content"))

	require.ErrorIs(t, err, fs.ErrPermission)
	require.False(t, kept)
	require.NoError(t, os.Chmod(beside, 0o700)) //nolint:gosec // G302: the test's own directory
	_, kept, err = store.Keep(project, hashOf("content"))
	require.NoError(t, err)
	require.True(t, kept)
}
