package repository_test

import (
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/repository"
)

// The comparison of a new leader reads every file the record names, 100,000 too, in pages (B166):
// the builds' binaries of ended runs are not among them, and a pruned run keeps no log.
func TestTheNamedFilesAreReadInPages(t *testing.T) {
	t.Parallel()
	runs := newEndedRuns(t)
	const many = 100_000
	source := runs.add(t, 1, time.Hour)[0]
	_, err := runs.pool.Exec(t.Context(),
		"INSERT INTO run_blobs (run_id, name, sha256, bytes, executable, transient) SELECT $1, 'file' || n, lpad(to_hex(n), 64, '0'), 1, false, false FROM generate_series(1, $2::int) AS n",
		source, many)
	require.NoError(t, err)
	_, err = runs.pool.Exec(t.Context(),
		"INSERT INTO run_blobs (run_id, name, sha256, bytes, executable, transient) VALUES ($1, 'built', $2, 1, true, true)", source, strings.Repeat("b", 64))
	require.NoError(t, err)

	connection, err := pgx.ConnectConfig(t.Context(), runs.pool.Config().ConnConfig.Copy())
	require.NoError(t, err)
	defer func() { require.NoError(t, connection.Close(t.Context())) }()
	files := repository.NewCopiesRepository()
	began := time.Now()
	var after repository.WantedFile
	count := 0
	for {
		page, err := files.WantedFiles(t.Context(), connection, after)
		require.NoError(t, err)
		if len(page) == 0 {
			break
		}
		for _, file := range page {
			require.NotEqual(t, "built", file.Name)
		}
		count, after = count+len(page), page[len(page)-1]
	}
	t.Logf("%d named files read in %s", count, time.Since(began))
	require.Equal(t, many+1, count, "the files of the run made here and its own")

	unknown := uuid.Must(uuid.NewV7())
	kept, err := files.KeptLogs(t.Context(), connection, []uuid.UUID{source, unknown})
	require.NoError(t, err)
	require.Equal(t, []uuid.UUID{source}, kept)
	_, err = runs.pool.Exec(t.Context(), "UPDATE run_files SET pruned_at = now() WHERE run_id = $1", source)
	require.NoError(t, err)
	kept, err = files.KeptLogs(t.Context(), connection, []uuid.UUID{source})
	require.NoError(t, err)
	require.Empty(t, kept)

	run := runs.green
	there, err := files.Projects(t.Context(), connection, []uuid.UUID{run.ProjectID, unknown})
	require.NoError(t, err)
	require.Equal(t, []uuid.UUID{run.ProjectID}, there)
	named, err := files.NamedBlobs(t.Context(), connection, run.ProjectID, []string{strings.Repeat("b", 64), strings.Repeat("0", 64)})
	require.NoError(t, err)
	require.Equal(t, []string{strings.Repeat("b", 64)}, named)
}
