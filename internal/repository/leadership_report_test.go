package repository_test

import (
	"os"
	"regexp"
	"testing"

	"github.com/stretchr/testify/require"
)

// A standby is warm only while its report is committed, and during a rollout the new release reports
// into the schema the old leader still runs on (B162): a column the old schema lacks fails every
// report, no new pod becomes ready and the rollout stands still.
func TestTheReportWritesOnlyColumnsAnOlderSchemaHas(t *testing.T) {
	t.Parallel()
	queries, err := os.ReadFile("queries/leadership.sql")
	require.NoError(t, err)
	written := regexp.MustCompile(`-- name: ReportServerProcess :exec\nINSERT INTO server_processes \(([^)]*)\)`).FindSubmatch(queries)
	require.NotNil(t, written, "the report's query is not where this test looks")

	require.Equal(t, "process, address, release, schema_version, state, healthy, seen_at", string(written[1]),
		"a new column of the report needs a release of its own: first the migration that adds it, in a later release the report that writes it (B162)")
}
