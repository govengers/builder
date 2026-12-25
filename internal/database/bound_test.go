package database_test

import (
	"context"
	"errors"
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
	require.ErrorIs(t, bounded.Err(), context.DeadlineExceeded)

	short, stop := database.BoundContext(t.Context(), 100*time.Millisecond)
	defer stop()
	began := time.Now()
	_, err = connection.Exec(short, "SELECT pg_sleep(30)")

	require.ErrorIs(t, err, context.DeadlineExceeded, "a cut statement does not look like a stop")
	require.Less(t, time.Since(began), 10*time.Second, "a statement that hangs is cut")
}

// Whoever asks a context why it ended tells a cut by its bound from a stop, also through the
// children the standard library makes of it.
func TestABoundsEndReadsAsADeadlineAndAStopAsACancel(t *testing.T) {
	t.Parallel()
	ended := func(t *testing.T, ctx context.Context, want error) {
		t.Helper()
		select {
		case <-ctx.Done():
		case <-time.After(10 * time.Second):
			t.Fatal("the context did not end")
		}
		require.ErrorIs(t, ctx.Err(), want)
		require.ErrorIs(t, context.Cause(ctx), want)
	}
	above, stop := context.WithCancelCause(t.Context())
	defer stop(nil)

	bounded, cancel := database.BoundContext(above, 50*time.Millisecond)
	defer cancel()
	cancelled, drop := context.WithCancel(bounded)
	defer drop()
	timed, release := context.WithTimeout(bounded, time.Hour)
	defer release()
	for _, ctx := range []context.Context{bounded, cancelled, timed} {
		ended(t, ctx, context.DeadlineExceeded)
	}
	_, deadlined := bounded.Deadline()
	require.False(t, deadlined)
	timing, expire := context.WithTimeout(t.Context(), time.Hour)
	defer expire()
	under, leave := database.BoundContext(timing, time.Hour)
	defer leave()
	_, deadlined = under.Deadline()
	require.False(t, deadlined, "a parent's deadline would be taken for a commit's own")
	stop(errors.New("later"))
	require.ErrorIs(t, context.Cause(bounded), context.DeadlineExceeded, "the parent's later end changes nothing")

	stopping, end := context.WithCancel(t.Context())
	followed, unfollow := database.BoundContext(stopping, time.Hour)
	defer unfollow()
	child, forget := context.WithCancel(followed)
	defer forget()
	end()
	require.ErrorIs(t, followed.Err(), context.Canceled, "at once, not a moment later")
	ended(t, followed, context.Canceled)
	ended(t, child, context.Canceled)

	late, over := database.BoundContext(stopping, time.Hour)
	defer over()
	require.ErrorIs(t, late.Err(), context.Canceled)

	released, give := database.BoundContext(t.Context(), time.Hour)
	give()
	ended(t, released, context.Canceled)
}
