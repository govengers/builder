package service_test

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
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

// Over their total (BLOBS_MAXIMUM_GIBIBYTES) the files of ended runs go, oldest end first and no
// more than it takes; a file a run that stays also names stays, and an ended unit run's binaries
// go whatever the total (B144).
func TestTheOldestEndedRunsFilesGoOverTheTotal(t *testing.T) {
	t.Parallel()
	clock := &housekeepingClock{}
	application, projectID := newHousekeeping(t, clock, testapplication.ExecutionOptions{BlobsMaximumBytes: 2})
	oldest, _ := pushedRun(t, application, "package first\n")
	older, _ := pushedRun(t, application, "package second\n")
	newest, _ := pushedRun(t, application, "package third\n")
	endedAgo(t, application, oldest, 3*time.Hour)
	endedAgo(t, application, older, 2*time.Hour)
	directory := blobsDirectory(application, projectID)
	alone, shared, second, third, binary := strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64), strings.Repeat("d", 64), strings.Repeat("e", 64)
	put := func(run uuid.UUID, name, hash string, transient bool) {
		_, err := application.Pool.Exec(t.Context(),
			"INSERT INTO run_blobs (run_id, name, sha256, bytes, executable, transient) VALUES ($1, $2, $3, 1, false, $4)", run, name, hash, transient)
		require.NoError(t, err)
		blobFile(t, directory, hash, 2*time.Hour)
	}
	put(oldest, "alone", alone, false)
	put(oldest, "shared", shared, false)
	put(older, "second", second, false)
	put(newest, "third", third, false)
	put(newest, "shared", shared, false)
	put(newest, "binary", binary, true)

	published := &removals{}
	application.Execution.BlobSweeper.Publish(published)

	// four bytes are named once the binary is gone, two may be
	name := "test.blobs." + uuid.NewString()
	we := wideevent.Begin(application.Events, name)
	require.NoError(t, application.Execution.Housekeeping.KeepBlobTotal(wideevent.NewContext(t.Context(), we)))
	we.Emit()

	for _, hash := range []string{shared, third} {
		require.FileExists(t, filepath.Join(directory, hash))
	}
	var removed []string
	for _, hash := range []string{alone, second, binary} {
		require.NoFileExists(t, filepath.Join(directory, hash))
		removed = append(removed, "blobs/"+projectID.String()+"/"+hash)
	}
	require.ElementsMatch(t, removed, published.names, "each removal is told, for the standbys (B166)")
	fields := application.Events.Await(t, "name", name)["housekeeping"].(map[string]any)["blobs"].(map[string]any)
	require.EqualValues(t, 2, fields["removed_runs"])
	require.EqualValues(t, 2, fields["held_bytes"])
	require.Equal(t, oldest.String(), fields["oldest_removed_run"])
}

// removals records the removals a publisher was told of.
type removals struct{ names []string }

func (r *removals) FilePut(string, int64) {}

func (r *removals) FileRemoved(name string) { r.names = append(r.names, name) }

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

// A removal that cannot drop what a build alone needed takes no run's files for the total: they
// would go for bytes that leave anyway (B144).
func TestTheTotalIsNotKeptWhileBuildFilesStay(t *testing.T) {
	t.Parallel()
	clock := &housekeepingClock{}
	application, projectID := newHousekeeping(t, clock, testapplication.ExecutionOptions{BlobsMaximumBytes: 1})
	older, _ := pushedRun(t, application, "package first\n")
	newer, _ := pushedRun(t, application, "package second\n")
	endedAgo(t, application, older, 2*time.Hour)
	endedAgo(t, application, newer, time.Hour)
	directory := blobsDirectory(application, projectID)
	output, binary := strings.Repeat("a", 64), strings.Repeat("b", 64)
	for _, file := range []struct {
		run       uuid.UUID
		hash      string
		transient bool
	}{{older, output, false}, {newer, binary, true}} {
		_, err := application.Pool.Exec(t.Context(),
			"INSERT INTO run_blobs (run_id, name, sha256, bytes, executable, transient) VALUES ($1, 'file', $2, 1, false, $3)", file.run, file.hash, file.transient)
		require.NoError(t, err)
		blobFile(t, directory, file.hash, 2*time.Hour)
	}
	_, err := application.Pool.Exec(t.Context(), `
		CREATE FUNCTION keep_builds() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'no'; END $$;
		CREATE TRIGGER keep_builds BEFORE DELETE ON run_blobs FOR EACH ROW WHEN (OLD.transient) EXECUTE FUNCTION keep_builds();`)
	require.NoError(t, err)

	require.Error(t, application.Execution.Housekeeping.KeepBlobTotal(t.Context()))

	require.FileExists(t, filepath.Join(directory, output))
}

// What stays above the total in an ended run a removal could not take is not counted as held by
// runs that have not ended.
func TestAHeldEndedRunIsNotCountedAsOpenAboveTheTotal(t *testing.T) {
	t.Parallel()
	clock := &housekeepingClock{}
	application, _ := newHousekeeping(t, clock, testapplication.ExecutionOptions{BlobsMaximumBytes: 1})
	older, _ := pushedRun(t, application, "package first\n")
	newer, _ := pushedRun(t, application, "package second\n")
	endedAgo(t, application, older, 2*time.Hour)
	endedAgo(t, application, newer, time.Hour)
	for index, run := range []uuid.UUID{older, newer} {
		_, err := application.Pool.Exec(t.Context(),
			"INSERT INTO run_blobs (run_id, name, sha256, bytes, executable, transient) VALUES ($1, 'file', $2, 1, false, false)", run, strings.Repeat(strconv.Itoa(index), 64))
		require.NoError(t, err)
	}
	// an answer that holds the oldest run as its source
	transaction, err := application.Pool.Begin(t.Context())
	require.NoError(t, err)
	defer func() { _ = transaction.Rollback(context.WithoutCancel(t.Context())) }() // only holds the row
	_, err = transaction.Exec(t.Context(), "SELECT FROM run_files WHERE run_id = $1 FOR SHARE", older)
	require.NoError(t, err)

	require.NoError(t, application.Execution.Housekeeping.KeepBlobTotal(t.Context()))

	families, err := application.Execution.Metrics.Gather()
	require.NoError(t, err)
	gauges := map[string]float64{}
	for _, family := range families {
		if strings.HasPrefix(family.GetName(), "builder_housekeeping_run_files") && len(family.GetMetric()) == 1 {
			gauges[family.GetName()] = family.GetMetric()[0].GetGauge().GetValue()
		}
	}
	require.EqualValues(t, 2, gauges["builder_housekeeping_run_files_bytes"])
	require.Contains(t, gauges, "builder_housekeeping_run_files_over_total_bytes")
	require.Zero(t, gauges["builder_housekeeping_run_files_over_total_bytes"])
}
