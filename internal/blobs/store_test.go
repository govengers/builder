package blobs_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
	"time"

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
	size, err := store.Write(project, hash, strings.NewReader(content))
	require.NoError(t, err)
	require.Equal(t, int64(len(content)), size)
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

	_, err := store.Write(project, hashOf("other"), strings.NewReader("content"))
	require.ErrorIs(t, err, blobs.ErrMismatch)
	_, err = store.Write(project, hashOf("content"), io.MultiReader(strings.NewReader("cont"), iotest.ErrReader(io.ErrUnexpectedEOF)))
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
			_, failures[upload] = store.Write(project, hashOf(content), strings.NewReader(content))
		})
	}
	uploads.Wait()

	for _, err := range failures {
		require.NoError(t, err)
	}
	require.Equal(t, []string{hashOf(content)}, filesIn(t, filepath.Join(directory, project.String())))
	requireContent(t, store, project, hashOf(content), content)
}

// A sweep takes what no row names and nobody used since the time, unfinished uploads alike.
func TestASweepTakesWhatNobodyNamesAndNobodyUsedOfLate(t *testing.T) {
	t.Parallel()
	store, directory := newStore(t)
	project := uuid.New()
	named, unnamed := written(t, store, project, "named"), written(t, store, project, "unnamed")
	used, young := written(t, store, project, "used again"), written(t, store, project, "young")
	abandoned := filepath.Join(directory, project.String(), ".upload-1")
	require.NoError(t, os.WriteFile(abandoned, []byte("cut"), 0o600))
	long := time.Now().Add(-2 * time.Hour)
	for _, name := range []string{named, unnamed, used, ".upload-1"} {
		require.NoError(t, os.Chtimes(filepath.Join(directory, project.String(), name), long, long))
	}
	rows := func(_ context.Context, of uuid.UUID, hashes []string) (map[string]bool, error) {
		require.Equal(t, project, of)
		// an upload of this one arrives between the question and the removal
		_, _, err := store.Keep(project, used)
		require.NoError(t, err)
		require.Subset(t, hashes, []string{named, unnamed})
		return map[string]bool{named: true}, nil
	}

	swept, err := store.Sweep(t.Context(), time.Now().Add(-time.Hour), rows)

	require.NoError(t, err)
	require.ElementsMatch(t, []blobs.Swept{{Project: project, Name: unnamed, Bytes: 7}, {Project: project, Name: ".upload-1", Bytes: 3}}, swept)
	require.ElementsMatch(t, []string{named, used, young}, filesIn(t, filepath.Join(directory, project.String())))
}
