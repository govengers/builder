package service_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/blobs"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
)

// blobFile writes a file into a project's blobs, last used age ago.
func blobFile(t *testing.T, directory, name string, age time.Duration) string {
	t.Helper()
	require.NoError(t, os.MkdirAll(directory, 0o700))
	path := filepath.Join(directory, name)
	require.NoError(t, os.WriteFile(path, []byte("x"), 0o600))
	then := time.Now().Add(-age)
	require.NoError(t, os.Chtimes(path, then, then))
	return path
}

func blobsDirectory(application *testapplication.Application, project uuid.UUID) string {
	return filepath.Join(application.Execution.DataDirectory, blobs.DirectoryName, project.String())
}

// A pass takes the files between agents no row names and the unfinished uploads, neither used
// within the hour, and no other (B144).
func TestAPassSweepsTheFilesNobodyNames(t *testing.T) {
	t.Parallel()
	clock := &housekeepingClock{}
	application, projectID := newHousekeeping(t, clock, testapplication.ExecutionOptions{})
	run, _ := pushedRun(t, application, "package swept\n")
	directory := blobsDirectory(application, projectID)
	named, unnamed, young := strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64)
	_, err := application.Pool.Exec(t.Context(),
		"INSERT INTO run_blobs (run_id, name, sha256, bytes, executable, transient) VALUES ($1, 'out', $2, 1, false, false)", run, named)
	require.NoError(t, err)
	kept := []string{blobFile(t, directory, named, 2*time.Hour), blobFile(t, directory, young, 0), blobFile(t, directory, ".upload-young", 0)}
	gone := []string{blobFile(t, directory, unnamed, 2*time.Hour), blobFile(t, directory, ".upload-old", 2*time.Hour)}

	fields := pass(t, application)

	for _, path := range kept {
		require.FileExists(t, path)
	}
	for _, path := range gone {
		require.NoFileExists(t, path)
	}
	require.EqualValues(t, 2, fields["housekeeping"].(map[string]any)["removed"].(map[string]any)["blob"])
}

// A link where the files are is followed nowhere: nothing outside the data directory goes (B75).
func TestAPassFollowsNoLinkInTheFilesPlace(t *testing.T) {
	t.Parallel()
	clock := &housekeepingClock{}
	application, projectID := newHousekeeping(t, clock, testapplication.ExecutionOptions{})
	outside := t.TempDir()
	path := blobFile(t, filepath.Join(outside, projectID.String()), strings.Repeat("a", 64), 2*time.Hour)
	require.NoError(t, os.Symlink(outside, filepath.Join(application.Execution.DataDirectory, blobs.DirectoryName)))

	require.Error(t, application.Execution.Housekeeping.Pass(t.Context()), "the pass says it")

	require.FileExists(t, path)
}

// cancellingSweeper ends the pass while it asks which files are named.
type cancellingSweeper struct {
	service.BlobSweeper
	cancel context.CancelFunc
}

func (c cancellingSweeper) Named(ctx context.Context, project uuid.UUID, hashes []string) (map[string]bool, error) {
	named, err := c.BlobSweeper.Named(ctx, project, hashes)
	c.cancel()
	return named, err
}

// A pass ended after it asked removes no file.
func TestAnEndedPassRemovesNoFile(t *testing.T) {
	t.Parallel()
	clock := &housekeepingClock{}
	application, projectID := newHousekeeping(t, clock, testapplication.ExecutionOptions{})
	path := blobFile(t, blobsDirectory(application, projectID), strings.Repeat("a", 64), 2*time.Hour)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	execution := application.Execution
	housekeeping, err := service.NewHousekeepingService(&service.HousekeepingServiceOptions{
		Record: execution.HousekeepingRecords, Remote: execution.Remote, Sandboxes: execution.Sandboxes, ExecutionService: execution.Executions, Logs: execution.Logs,
		Reconciled: execution.Dispatcher.AwaitReconciled, DataDirectory: execution.DataDirectory, Retention: 30 * 24 * time.Hour,
		Room: service.NewRoomLedger(execution.DataDirectory), Blobs: cancellingSweeper{BlobSweeper: execution.BlobSweeper, cancel: cancel},
		Registerer: prometheus.NewRegistry(), Namespace: "builder",
	})
	require.NoError(t, err)

	require.ErrorIs(t, housekeeping.Pass(ctx), context.Canceled)

	require.FileExists(t, path)
}

// claimingSweeper is an upload that claims a file the project has after the pass asked which files
// are named, before it removes any.
type claimingSweeper struct {
	service.BlobSweeper
	claim func()
}

func (c claimingSweeper) Named(ctx context.Context, project uuid.UUID, hashes []string) (map[string]bool, error) {
	named, err := c.BlobSweeper.Named(ctx, project, hashes)
	c.claim()
	return named, err
}

// A file an upload claims between the pass's question and its removal stays, though no row names it
// yet and it was last used long ago.
func TestAFileClaimedWhileThePassAsksSurvives(t *testing.T) {
	t.Parallel()
	clock := &housekeepingClock{}
	application, projectID := newHousekeeping(t, clock, testapplication.ExecutionOptions{})
	directory := blobsDirectory(application, projectID)
	claimed, unnamed := strings.Repeat("a", 64), strings.Repeat("b", 64)
	kept, gone := blobFile(t, directory, claimed, 2*time.Hour), blobFile(t, directory, unnamed, 2*time.Hour)
	execution := application.Execution
	store, err := blobs.NewStore(filepath.Join(execution.DataDirectory, blobs.DirectoryName))
	require.NoError(t, err)
	housekeeping, err := service.NewHousekeepingService(&service.HousekeepingServiceOptions{
		Record: execution.HousekeepingRecords, Remote: execution.Remote, Sandboxes: execution.Sandboxes, ExecutionService: execution.Executions, Logs: execution.Logs,
		Reconciled: execution.Dispatcher.AwaitReconciled, DataDirectory: execution.DataDirectory, Retention: 30 * 24 * time.Hour,
		Room: service.NewRoomLedger(execution.DataDirectory), Blobs: claimingSweeper{BlobSweeper: execution.BlobSweeper, claim: func() {
			_, known, err := store.Keep(projectID, claimed)
			require.NoError(t, err)
			require.True(t, known)
		}},
		Registerer: prometheus.NewRegistry(), Namespace: "builder",
	})
	require.NoError(t, err)

	require.NoError(t, housekeeping.Pass(t.Context()))

	require.FileExists(t, kept)
	require.NoFileExists(t, gone)
}
