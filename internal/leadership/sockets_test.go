package leadership_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/testapplication"
)

// cutSlack is how much later than its time the cut may show in a loaded test.
const cutSlack = 10 * time.Second

// Statements that wait for a database that swallows everything, on a context nothing ends, return
// once the sockets of their period are closed, CommitTimeout after the pause, and give their
// connections back. A session of the next period stays.
func TestAPauseClosesTheSessionsThatStillWaitAndNoneOfTheNextPeriod(t *testing.T) {
	t.Parallel()
	const waiting = 20
	url := postgres.Database(t)
	leader := lead(t, newCandidate(t, url, uuid.New(), ""), nil)
	proxy := testapplication.NewSwallowingProxy(t)
	configuration, err := database.PoolConfig(leader.url, waiting+1, leader.candidate)
	require.NoError(t, err)
	// below the fence: the fenced socket is what the cut closes
	configuration.ConnConfig.DialFunc = proxy.Redirect(configuration.ConnConfig.DialFunc)
	leader.ConfigurePool(configuration)
	pool, err := database.Open(t.Context(), configuration)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	t.Cleanup(proxy.Close) // first: the pool's close waits for every session
	sessions := make([]*pgxpool.Conn, waiting)
	for i := range sessions {
		sessions[i], err = pool.Acquire(t.Context())
		require.NoError(t, err)
	}

	proxy.Swallow()
	ended := make(chan error, waiting)
	for _, session := range sessions {
		go func() {
			defer session.Release()
			_, err := session.Exec(context.WithoutCancel(t.Context()), "SELECT 1")
			ended <- err
		}()
	}
	out := map[string]bool{}
	for len(out) < waiting {
		out[testapplication.Receive(t, proxy.Sent(), leaderEvent, "the statements' sending")] = true
	}
	test := administration(t, url)
	terminate(t, test, lockSession(t, test, leader.candidate))
	testapplication.Receive(t, leader.paused, leaderEvent, "the pause")
	paused := time.Now()
	testapplication.Send(t, leader.resumes, struct{}{}, leaderEvent, "leader.resumes")
	testapplication.Receive(t, leader.resumed, leaderEvent, "the resume")
	awaitState(t, leader.candidate, leadership.StateLeading)
	next := make(chan error, 1)
	go func() {
		_, err := pool.Exec(context.WithoutCancel(t.Context()), "SELECT pg_sleep($1)", (database.CommitTimeout + 2*time.Second).Seconds())
		next <- err
	}()

	for range waiting {
		require.Error(t, testapplication.Receive(t, ended, database.CommitTimeout+cutSlack, "a waiting statement's end"))
	}
	require.GreaterOrEqual(t, time.Since(paused), database.CommitTimeout-time.Second, "not before a commit's time is over")
	require.NoError(t, testapplication.Receive(t, next, database.CommitTimeout+cutSlack, "the next period's statement"))
	require.Eventually(t, func() bool { return pool.Stat().AcquiredConns() == 0 }, leaderEvent, 10*time.Millisecond, "the pool's connections are free")
	cut := leader.events.AwaitFields(t, map[string]string{"name": "leadership.sessions_cut"})
	require.InDelta(t, waiting, cut["leadership"].(map[string]any)["sessions"], 0)
}

// A commit that began before the pause keeps its whole bound: one that is answered shortly before
// the sockets are closed is answered to its caller.
func TestACommitThatBeganBeforeAPauseKeepsItsAnswer(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	leader := lead(t, newCandidate(t, url, uuid.New(), ""), nil)
	test := administration(t, url)
	for _, statement := range []string{
		`CREATE FUNCTION hold_key() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_advisory_xact_lock(4344); RETURN NULL; END $$`,
		`CREATE CONSTRAINT TRIGGER hold_key AFTER INSERT ON api_keys DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION hold_key()`,
		`SELECT pg_advisory_lock(4344)`,
	} {
		_, err := test.Exec(t.Context(), statement)
		require.NoError(t, err)
	}
	pool := newPool(t, leader.candidate)
	committed := make(chan error, 1)
	go func() {
		ctx := context.WithoutCancel(t.Context())
		committed <- database.InTransaction(ctx, pool, func(transaction pgx.Tx) error {
			_, err := transaction.Exec(ctx, insertKey)
			return err
		})
	}()
	require.Eventually(t, func() bool {
		var waits bool
		err := test.QueryRow(t.Context(), `SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND objid = 4344 AND NOT granted
			AND database = (SELECT oid FROM pg_database WHERE datname = current_database()))`).Scan(&waits)
		return err == nil && waits
	}, leaderEvent, 10*time.Millisecond, "the commit")
	terminate(t, test, lockSession(t, test, leader.candidate))
	testapplication.Receive(t, leader.paused, leaderEvent, "the pause")

	select {
	case err := <-committed:
		t.Fatalf("the commit ended with its answer held: %v", err)
	case <-time.After(database.CommitTimeout - 2*time.Second): //nolint:forbidigo // the time the commit has to keep
	}
	_, err := test.Exec(t.Context(), "SELECT pg_advisory_unlock(4344)")
	require.NoError(t, err)

	require.NoError(t, testapplication.Receive(t, committed, leaderEvent, "the commit's answer"))
	require.Equal(t, 1, fencedKeys(t, test))
}

// A stop is not a pause: what a stopping server still waits for is not cut.
func TestAStopClosesNoSession(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	leader := lead(t, newCandidate(t, url, uuid.New(), ""), nil)
	pool := newPool(t, leader.candidate)
	ended := make(chan error, 1)
	go func() {
		_, err := pool.Exec(context.WithoutCancel(t.Context()), "SELECT pg_sleep($1)", (database.CommitTimeout + 2*time.Second).Seconds())
		ended <- err
	}()
	test := administration(t, url)
	require.Eventually(t, func() bool {
		var sleeps bool
		err := test.QueryRow(t.Context(), `SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE wait_event = 'PgSleep' AND datname = current_database())`).Scan(&sleeps)
		return err == nil && sleeps
	}, leaderEvent, 10*time.Millisecond, "the statement under way")

	leader.stop()

	require.NoError(t, testapplication.Receive(t, ended, database.CommitTimeout+cutSlack, "the statement's end"))
}
