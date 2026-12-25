package service_test

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/testapplication"
)

// boundEndsInCommit runs work while every commit that updates table is held, and ends each one's
// bound (cut) while it is held: a commit that outlasts its bound, on no clock. It answers how many
// commits it held, and work's error.
func boundEndsInCommit(t *testing.T, pool *pgxpool.Pool, table string, cut func(), work func() error) (held int, err error) {
	t.Helper()
	const lock = 4911227
	_, err = pool.Exec(t.Context(), `CREATE FUNCTION linger() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN PERFORM pg_advisory_xact_lock(4911227); RETURN NULL; END';
		CREATE CONSTRAINT TRIGGER linger AFTER UPDATE ON `+table+` DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION linger()`)
	require.NoError(t, err)
	holder := connect(t, pool.Config().ConnString())
	_, err = holder.Exec(t.Context(), "SELECT pg_advisory_lock($1)", lock)
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() { done <- work() }()
	for {
		var finished bool
		var ended error
		require.Eventually(t, func() bool {
			select {
			case ended = <-done:
				finished = true
				return true
			default:
			}
			var waiting bool
			scanned := holder.QueryRow(context.WithoutCancel(t.Context()), `SELECT EXISTS (SELECT FROM pg_locks WHERE locktype = 'advisory' AND NOT granted
				AND database = (SELECT oid FROM pg_database WHERE datname = current_database()))`).Scan(&waiting)
			return scanned == nil && waiting
		}, testapplication.AwaitDeadline, 10*time.Millisecond, "neither a commit nor the work's end")
		if finished {
			return held, ended
		}
		cut()
		held++
		// A commit that is rightly not on the bound never looks at it, so no event says the cut
		// was seen. A faulty one hears of it through goroutines that race the release: the wait
		// only makes that fault easier to catch, correct work passes without it.
		time.Sleep(100 * time.Millisecond) //nolint:forbidigo // nothing answers that a context was not watched
		// The held commit gets the lock first, and this session again once it is over.
		_, err = holder.Exec(t.Context(), "SELECT pg_advisory_unlock($1)", lock)
		require.NoError(t, err)
		_, err = holder.Exec(t.Context(), "SELECT pg_advisory_lock($1)", lock)
		require.NoError(t, err)
	}
}
