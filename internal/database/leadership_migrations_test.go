package database_test

import (
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/repository"
)

// The leader confirms its leadership in the row `leadership` while it migrates (B162): a migration
// after the one that brought standbys may neither lock that table nor change it.
func TestNoLaterMigrationTouchesTheLeadershipRow(t *testing.T) {
	t.Parallel()
	files, err := filepath.Glob("migrations/*.sql")
	require.NoError(t, err)
	standbys := ""
	for _, file := range files {
		if strings.HasSuffix(file, "_leadership_standbys.sql") {
			standbys = filepath.Base(file)
		}
	}
	require.NotEmpty(t, standbys)
	table := regexp.MustCompile(`(?i)\bleadership\b`)
	comments := regexp.MustCompile(`--[^\n]*`)
	for _, file := range files {
		if filepath.Base(file) <= standbys {
			continue
		}
		statements, err := os.ReadFile(file) //nolint:gosec // G304: the package's own migrations
		require.NoError(t, err)
		require.False(t, table.Match(comments.ReplaceAll(statements, nil)), "%s names the leadership row", file)
	}
}

// A standby is warm only while its report is committed, and during a rollout the new release reports
// into the schema the old leader still runs on (B162): the report succeeds on the schema of the release
// before, the one migration short of the newest. It cannot be older than the migration that made the
// report's table. A report that needs the newest one ships a release after it.
func TestTheReportRunsOnTheSchemaBefore(t *testing.T) {
	t.Parallel()
	files, err := filepath.Glob("migrations/*.sql")
	require.NoError(t, err)
	var newest, table int64
	for _, file := range files {
		version, err := strconv.ParseInt(strings.SplitN(filepath.Base(file), "_", 2)[0], 10, 64)
		require.NoError(t, err)
		newest = max(newest, version)
		if strings.HasSuffix(file, "_leadership_standbys.sql") {
			table = version
		}
	}
	require.NotZero(t, table)
	pool, err := database.NewPool(t.Context(), empty.Database(t), 2)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	require.NoError(t, database.MigrateTo(t.Context(), pool, max(newest-1, table)))
	connection, err := pool.Acquire(t.Context())
	require.NoError(t, err)
	defer connection.Release()

	reports := repository.NewLeadershipRepository()
	report := repository.ProcessReport{Process: "0123456789abcdef", Address: "192.0.2.1:8080", Release: "next", Schema: newest, State: "standby", Healthy: true}
	for range 2 { // the insert, then the update
		require.NoError(t, reports.Report(t.Context(), connection.Conn(), report))
	}
}
