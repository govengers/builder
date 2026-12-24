package database_test

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/testdatabase"
)

// The bound cuts statements, and a commit that began keeps its own time, however little was left.
func TestABoundCutsStatementsAndLeavesACommitItsTime(t *testing.T) {
	t.Parallel()
	connection, err := pgx.Connect(t.Context(), testdatabase.NewRestartable(t).URL())
	require.NoError(t, err)
	t.Cleanup(func() { _ = connection.Close(context.WithoutCancel(t.Context())) })
	_, err = connection.Exec(t.Context(), `CREATE TABLE slow (n int);
		CREATE FUNCTION linger() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN PERFORM pg_sleep(1); RETURN NULL; END';
		CREATE CONSTRAINT TRIGGER linger AFTER INSERT ON slow DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION linger()`)
	require.NoError(t, err)

	bounded, cancel := database.BoundContext(t.Context(), 500*time.Millisecond)
	defer cancel()
	err = database.InTransaction(bounded, connection, func(transaction pgx.Tx) error {
		_, err := transaction.Exec(bounded, "INSERT INTO slow VALUES (1)")
		return err
	})

	require.NoError(t, err, "the commit took longer than the bound had left")
	require.ErrorIs(t, context.Cause(bounded), context.DeadlineExceeded)

	short, stop := database.BoundContext(t.Context(), 100*time.Millisecond)
	defer stop()
	began := time.Now()
	_, err = connection.Exec(short, "SELECT pg_sleep(30)")

	require.Error(t, err)
	require.Less(t, time.Since(began), 10*time.Second, "a statement that hangs is cut")
}
