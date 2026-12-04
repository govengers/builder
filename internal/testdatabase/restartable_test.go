package testdatabase_test

import (
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/testdatabase"
)

// A restart ends every session and keeps the data, again and again: the helper's own stop and
// start, which wait as long as a busy host needs within the test's deadline (pg_ctl -t), not
// pg_ctl's default 60 s that embedded-postgres's stop and start wait (its 15 s is the health
// check after a start).
func TestARestartEndsEverySessionAndKeepsTheData(t *testing.T) {
	t.Parallel()
	database := testdatabase.NewRestartable(t)
	connection, err := pgx.Connect(t.Context(), database.URL())
	require.NoError(t, err)
	_, err = connection.Exec(t.Context(), "CREATE TABLE kept (id int)")
	require.NoError(t, err)
	for round := range 3 {
		_, err = connection.Exec(t.Context(), "INSERT INTO kept VALUES ($1)", round)
		require.NoError(t, err)
		database.Stop(t)
		_, err = connection.Exec(t.Context(), "SELECT 1")
		require.Error(t, err, "round %d: the stop ended the session", round)
		database.Start(t)
		connection, err = pgx.Connect(t.Context(), database.URL())
		require.NoError(t, err, "round %d: the start accepts connections", round)
		var kept int
		require.NoError(t, connection.QueryRow(t.Context(), "SELECT count(*) FROM kept").Scan(&kept))
		require.Equal(t, round+1, kept, "round %d: the data stayed", round)
	}
	require.NoError(t, connection.Close(t.Context()))
}
