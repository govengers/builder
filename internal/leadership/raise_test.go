package leadership_test

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/internal/testdatabase"
)

// holding opens a transaction of the test's own that ran statement, so a raise waits for its row.
func holding(t *testing.T, url, statement string) pgx.Tx {
	t.Helper()
	transaction, err := administration(t, url).Begin(t.Context())
	require.NoError(t, err)
	_, err = transaction.Exec(t.Context(), statement)
	require.NoError(t, err)
	return transaction
}

const lockedRow = "SELECT 1 FROM leadership FOR UPDATE"

// awaitLockSessionWaiting is the server's lock session once it waits for event.
func awaitLockSessionWaiting(t *testing.T, test *pgx.Conn, server *candidate, column, event string) (pid int32) {
	t.Helper()
	require.Eventually(t, func() bool {
		err := test.QueryRow(t.Context(), "SELECT coalesce(max(pid), 0) FROM pg_stat_activity WHERE application_name = $1 AND "+column+" = $2",
			server.ApplicationName()+":k", event).Scan(&pid)
		return err == nil && pid != 0
	}, leaderEvent, 10*time.Millisecond, "the lock session waits for %s", event)
	return pid
}

// gauge is the value of a metric without labels.
func gauge(t *testing.T, server *candidate, name string) float64 {
	t.Helper()
	families, err := server.registry.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() == name {
			return family.GetMetric()[0].GetGauge().GetValue()
		}
	}
	t.Fatalf("no metric %s", name)
	return 0
}

// holdsTheLock says whether the session of pid holds the leader's lock.
func holdsTheLock(t *testing.T, test *pgx.Conn, pid int32) (holds bool) {
	t.Helper()
	require.NoError(t, test.QueryRow(t.Context(),
		"SELECT EXISTS (SELECT 1 FROM pg_locks WHERE pid = $1 AND locktype = 'advisory' AND granted)", pid).Scan(&holds))
	return holds
}

// askedInVain says whether the session of pid asked for the lock last and waits for its next
// question.
func askedInVain(t *testing.T, test *pgx.Conn, pid int32) (asked bool) {
	t.Helper()
	require.NoError(t, test.QueryRow(t.Context(),
		"SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = $1 AND state = 'idle' AND query LIKE '%pg_try_advisory_lock%')", pid).Scan(&asked))
	return asked
}

// requireLed fails unless the one acquisition of the server ended well, under epoch, after it went
// back to waiting.
func requireLed(t *testing.T, server *candidate, epoch int64) {
	t.Helper()
	ended := server.events.Matching("name", "leadership.acquire")
	require.Len(t, ended, 1)
	require.Equal(t, "success", ended[0]["outcome"])
	require.NotContains(t, ended[0], "error")
	require.NotEmpty(t, server.events.Matching("name", "leadership.standby"), "it says why it waits again")
	require.Equal(t, epoch, server.Epoch())
}

// Not tested here: a network cut after which the database still holds the lock session while this
// side gave it up. These tests lose the session on the database's side. After a cut the database
// ends it by its keepalives (B81), which nothing on one machine stands in for.

// A standby whose lock session is lost while its raise waits goes back to waiting and raises again:
// the same acquisition leads (B160).
func TestARaiseLostWithItsSessionIsMadeAgain(t *testing.T) {
	t.Parallel()
	url, installation := led(t)
	test := administration(t, url)
	row := holding(t, url, lockedRow)
	standby := newStandby(t, url, installation, quick())
	acquired := waiting(t, standby)

	terminate(t, test, awaitLockSessionWaiting(t, test, standby, "wait_event_type", "Lock"))
	require.NoError(t, row.Rollback(t.Context()))

	require.NoError(t, testapplication.Receive(t, acquired, leaderEvent, "the acquisition's end"))
	requireLed(t, standby, 2)
	require.Equal(t, int64(2), epochOf(t, test))
}

// The former leader, paused and alive, asks first after a raise that was not committed: it leads on
// under its epoch and nobody is fenced. The standby waits the precedence, as after an outage.
func TestAPausedLeaderIsFirstAfterALostRaise(t *testing.T) {
	t.Parallel()
	url, installation := postgres.Database(t), uuid.New()
	timing := quick()
	timing.Confirm, timing.ConfirmBound, timing.Unconfirmed = time.Hour, time.Hour, time.Hour
	// Its next question for the lock comes long after the standby could have asked without the
	// precedence, and well within it.
	timing.Poll = 2 * time.Second
	former := lead(t, newStandby(t, url, installation, timing), nil)
	test := administration(t, url)
	successors := quick()
	successors.Precedence = 5 * time.Second
	successors.Still, successors.StillUnconfirmed, successors.StillUnraised = time.Hour, time.Hour, time.Hour
	successor := newStandby(t, url, installation, successors)
	acquired := waiting(t, successor)
	awaitLockSession(t, test, successor, func(pid int32) bool { return pid != 0 }, "it asks")
	row := holding(t, url, lockedRow)
	terminate(t, test, lockSessionOf(t, test, former.candidate))
	testapplication.Receive(t, former.paused, leaderEvent, "the pause")
	raising := awaitLockSessionWaiting(t, test, successor, "wait_event_type", "Lock")

	testapplication.Send(t, former.resumes, struct{}{}, leaderEvent, "the former leader resumes")
	awaitLockSession(t, test, former.candidate, func(pid int32) bool { return askedInVain(t, test, pid) }, "the former leader asked")
	terminate(t, test, raising)
	awaitLockSession(t, test, former.candidate, func(pid int32) bool { return holdsTheLock(t, test, pid) }, "the former leader has the lock")
	require.NoError(t, row.Rollback(t.Context()))

	awaitState(t, former.candidate, leadership.StateLeading)
	select {
	case err := <-acquired:
		t.Fatalf("the standby took over: %v", err)
	case <-time.After(successors.Precedence + 2*time.Second): //nolint:forbidigo // that nothing happens has no event
	}
	require.Equal(t, int64(1), epochOf(t, test))
	require.Equal(t, int64(1), former.Epoch())
}

// A raise that was committed although its answer was lost, the session broken or the commit warned:
// its epoch is never taken for this server's own, and the next raise counts further.
func TestACommittedRaiseWithoutAnAnswerIsNeverUsed(t *testing.T) {
	t.Parallel()
	for name, lose := range map[string]func(t *testing.T, test *pgx.Conn, pid int32){
		"the session is lost": terminate,
		"the commit is warned": func(t *testing.T, test *pgx.Conn, pid int32) {
			t.Helper()
			_, err := test.Exec(t.Context(), "SELECT pg_cancel_backend($1)", pid)
			require.NoError(t, err)
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			url := testdatabase.NewRestartable(t).URL()
			installation := uuid.New()
			lead(t, newStandby(t, url, installation, quick()), nil).stop()
			test := administration(t, url)
			unreplicated(t, test)
			timing := quick()
			timing.Precedence = 2 * time.Second // the setting is back before it asks again
			standby := newStandby(t, url, installation, timing)
			acquired := waiting(t, standby)

			lose(t, test, awaitLockSessionWaiting(t, test, standby, "wait_event", "SyncRep"))
			require.Eventually(t, func() bool { return epochOf(t, test) == 2 }, leaderEvent, 10*time.Millisecond, "committed")
			require.Zero(t, standby.Epoch())
			replicatedAgain(t, test)

			require.NoError(t, testapplication.Receive(t, acquired, leaderEvent, "the acquisition's end"))
			requireLed(t, standby, 3)
			require.Equal(t, int64(3), epochOf(t, test))
			require.InDelta(t, 3, gauge(t, standby, "builder_leadership_epoch"), 0)
		})
	}
}

// What is no lost answer ends the start as before: a row of another installation, and whatever
// fails after the answered raise, a lost session too.
func TestWhatEndsAStartStillDoes(t *testing.T) {
	t.Parallel()
	t.Run("another installation at the raise", func(t *testing.T) {
		t.Parallel()
		url, installation := led(t)
		test := administration(t, url)
		row := holding(t, url, "UPDATE leadership SET installation_id = gen_random_uuid()")
		standby := newStandby(t, url, installation, quick())
		acquired := waiting(t, standby)
		awaitLockSessionWaiting(t, test, standby, "wait_event_type", "Lock")

		require.NoError(t, row.Commit(t.Context()))

		require.ErrorIs(t, testapplication.Receive(t, acquired, leaderEvent, "the acquisition's end"), leadership.ErrForeignInstallation)
	})
	t.Run("a database from before the standbys' columns", func(t *testing.T) {
		t.Parallel()
		url, installation := led(t)
		test := administration(t, url)
		_, err := test.Exec(t.Context(), "ALTER TABLE leadership DROP COLUMN process, DROP COLUMN confirmed_at, DROP COLUMN forced_at, DROP COLUMN forced_by, DROP COLUMN promised_grace_seconds")
		require.NoError(t, err)
		migrated, held := make(chan struct{}), make(chan struct{})
		var once sync.Once
		standby := newStandbyWith(t, url, installation, quick(), func(options *leadership.Options) {
			options.Migrate = func(ctx context.Context, database *sql.DB) error {
				_, err := database.ExecContext(ctx, `ALTER TABLE leadership ADD COLUMN IF NOT EXISTS process text,
					ADD COLUMN IF NOT EXISTS confirmed_at timestamptz, ADD COLUMN IF NOT EXISTS forced_at timestamptz,
					ADD COLUMN IF NOT EXISTS forced_by text, ADD COLUMN IF NOT EXISTS promised_grace_seconds bigint NOT NULL DEFAULT 0`)
				once.Do(func() {
					migrated <- struct{}{}
					<-held // the raise that follows finds the row locked
				})
				return err
			}
		})
		acquired := waiting(t, standby)
		testapplication.Receive(t, migrated, leaderEvent, "the migration before the raise")
		holding(t, url, lockedRow)
		close(held)

		terminate(t, test, awaitLockSessionWaiting(t, test, standby, "wait_event_type", "Lock"))

		require.Error(t, testapplication.Receive(t, acquired, leaderEvent, "the acquisition's end"))
		require.Empty(t, standby.events.Matching("name", "leadership.standby"), "it does not wait again")
	})
	for name, migrate := range map[string]func(ctx context.Context, database *sql.DB) error{
		"a failed migration": func(context.Context, *sql.DB) error { return errors.New("the migration fails") },
		"a session lost in the migration": func(ctx context.Context, database *sql.DB) error {
			_, err := database.ExecContext(ctx, "SELECT pg_terminate_backend(pg_backend_pid())")
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			url, installation := led(t)
			standby := newStandbyWith(t, url, installation, quick(), func(options *leadership.Options) { options.Migrate = migrate })

			require.Error(t, testapplication.Receive(t, waiting(t, standby), leaderEvent, "the acquisition's end"))

			require.Equal(t, int64(2), epochOf(t, administration(t, url)), "one raise")
		})
	}
}

// A standby stopped while it waits again after a lost raise did not fail.
func TestAStandbyStoppedAfterALostRaiseDidNotFail(t *testing.T) {
	t.Parallel()
	url, installation := led(t)
	test := administration(t, url)
	holding(t, url, lockedRow)
	timing := quick()
	timing.Precedence = time.Minute
	standby := newStandby(t, url, installation, timing)
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	acquired := make(chan error, 1)
	go func() { acquired <- standby.Acquire(ctx) }()
	t.Cleanup(standby.Close)
	terminate(t, test, awaitLockSessionWaiting(t, test, standby, "wait_event_type", "Lock"))
	require.Eventually(t, func() bool { return len(standby.events.Matching("name", "leadership.standby")) > 0 }, leaderEvent, 10*time.Millisecond)

	stop()

	require.ErrorIs(t, testapplication.Receive(t, acquired, leaderEvent, "the acquisition's end"), context.Canceled)
	ended := standby.events.Matching("name", "leadership.acquire")
	require.Len(t, ended, 1)
	require.Equal(t, "success", ended[0]["outcome"])
	require.NotContains(t, ended[0], "error")
}
