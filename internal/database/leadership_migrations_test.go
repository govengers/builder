package database_test

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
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
