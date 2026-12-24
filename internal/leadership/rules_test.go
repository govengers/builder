package leadership_test

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/internal/testdatabase"
	"github.com/govengers/builder/internal/testwait"
)

// recorder keeps every statement a connection sends, in lower case.
type recorder struct {
	mutex      sync.Mutex
	statements []string
}

func (r *recorder) TraceQueryStart(running context.Context, _ *pgx.Conn, traced pgx.TraceQueryStartData) context.Context {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.statements = append(r.statements, strings.ToLower(traced.SQL))
	return running
}

func (*recorder) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// Every write of the leadership row is one statement without a transaction of the client's, so a
// process that stands still between two messages leaves the row unlocked (B162).
func TestEveryWriteOfTheLeadershipRowIsAStatementOfItsOwn(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	installation := uuid.New()
	lead(t, newStandby(t, url, installation, quick()), nil).stop()

	recorded := &recorder{}
	configuration, err := pgx.ParseConfig(url)
	require.NoError(t, err)
	configuration.Tracer = recorded
	connection, err := pgx.ConnectConfig(t.Context(), configuration)
	require.NoError(t, err)
	t.Cleanup(func() { _ = connection.Close(context.WithoutCancel(t.Context())) })
	records := repository.NewLeadershipRepository()

	require.NoError(t, records.Found(t.Context(), connection, installation))
	epoch, err := records.Raise(t.Context(), connection, installation, "aaaaaaaaaaaaaaaa")
	require.NoError(t, err)
	_, err = records.Confirm(t.Context(), connection, epoch, "aaaaaaaaaaaaaaaa")
	require.NoError(t, err)
	seen, err := records.Observe(t.Context(), connection)
	require.NoError(t, err)
	won, err := records.Claim(t.Context(), connection, seen, "bbbbbbbbbbbbbbbb", repository.ClaimTimes{Cooldown: time.Minute, Abandoned: time.Minute})
	require.NoError(t, err)
	require.True(t, won)
	require.NoError(t, records.Report(t.Context(), connection, repository.ProcessReport{Process: "aaaaaaaaaaaaaaaa", State: "standby"}))

	// the promised grace writes the row too, from the pool
	pooled, err := pgxpool.ParseConfig(url)
	require.NoError(t, err)
	pooled.ConnConfig.Tracer = recorded
	pool, err := pgxpool.NewWithConfig(t.Context(), pooled)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	promises, err := repository.NewGracePromises(pool, func() int64 { return epoch })
	require.NoError(t, err)
	require.NoError(t, promises.RaisePromisedGrace(t.Context(), time.Minute))
	require.NoError(t, promises.SetPromisedGrace(t.Context(), 0))

	for _, statement := range recorded.statements {
		require.NotContains(t, []string{"begin", "commit", "rollback"}, statement)
	}
}

// PostgreSQL commits a statement after it reported it done, so the warning of a cancelled wait for
// the second instance comes behind it: a raise, a confirmation and a claim so answered count not.
func TestAWarnedRaiseConfirmationAndClaimDoNotCount(t *testing.T) {
	t.Parallel()
	url := testdatabase.NewRestartable(t).URL()
	installation := uuid.New()
	lead(t, newStandby(t, url, installation, quick()), nil).stop()

	configuration, err := pgx.ParseConfig(url)
	require.NoError(t, err)
	database.WatchStatements(configuration, nil)
	connection, err := pgx.ConnectConfig(t.Context(), configuration)
	require.NoError(t, err)
	t.Cleanup(func() { _ = connection.Close(context.WithoutCancel(t.Context())) })
	records := repository.NewLeadershipRepository()
	test := administration(t, url)
	_, err = test.Exec(t.Context(), "UPDATE leadership SET process = 'aaaaaaaaaaaaaaaa'")
	require.NoError(t, err)
	unreplicated(t, test)

	warned := func(write func(ctx context.Context) error) {
		t.Helper()
		done := make(chan error, 1)
		go func() { done <- write(t.Context()) }()
		cancelReplicationWait(t, test)
		require.ErrorIs(t, testapplication.Receive(t, done, leaderEvent, "the write"), database.ErrCommitUnconfirmed)
	}
	var epoch int64
	warned(func(ctx context.Context) error {
		var err error
		epoch, err = records.Raise(ctx, connection, installation, "aaaaaaaaaaaaaaaa")
		return err
	})
	require.Zero(t, epoch, "no raise, no drain")
	warned(func(ctx context.Context) error {
		_, err := records.Confirm(ctx, connection, epochOf(t, administration(t, url)), "aaaaaaaaaaaaaaaa")
		return err
	})
	seen, err := records.Observe(t.Context(), test)
	require.NoError(t, err)
	var won bool
	warned(func(ctx context.Context) error {
		var err error
		won, err = records.Claim(ctx, connection, seen, "bbbbbbbbbbbbbbbb", repository.ClaimTimes{Cooldown: time.Minute, Abandoned: time.Minute})
		return err
	})
	require.False(t, won, "no claim, no end of a session")
}

// A claim whose claimant died is another's to finish once it is old and nobody raised or confirmed
// since; after either, the cooldown holds.
func TestAnAbandonedClaimIsAnothersToFinish(t *testing.T) {
	t.Parallel()
	url, installation := led(t)
	test := administration(t, url)
	records := repository.NewLeadershipRepository()
	claim := func(process string, abandoned time.Duration) bool {
		t.Helper()
		seen, err := records.Observe(t.Context(), test)
		require.NoError(t, err)
		won, err := records.Claim(t.Context(), test, seen, process, repository.ClaimTimes{Cooldown: time.Hour, Abandoned: abandoned})
		require.NoError(t, err)
		return won
	}
	require.True(t, claim("one", time.Hour))
	require.False(t, claim("two", time.Hour), "the claimant has its time")
	require.True(t, claim("two", 0), "then it is finished by another")

	_, err := test.Exec(t.Context(), "UPDATE leadership SET confirmed_at = clock_timestamp()")
	require.NoError(t, err)
	require.False(t, claim("one", 0), "confirmed since: the claim won, the cooldown holds")

	_, err = test.Exec(t.Context(), "UPDATE leadership SET forced_at = clock_timestamp()")
	require.NoError(t, err)
	_, err = records.Raise(t.Context(), test, installation, "aaaaaaaaaaaaaaaa")
	require.NoError(t, err)
	require.False(t, claim("one", 0), "raised since, before any confirmation")
}

// A confirmation the leader gave up as it closed, which the database commits all the same: the
// trigger stands for a cancel that came too late. It is what moves a left leader's row.
func TestALeftLeadersRowStandsStillOnceItsSessionsAreGone(t *testing.T) {
	t.Parallel()
	url, installation := led(t)
	test := administration(t, url)
	_, err := test.Exec(t.Context(), `
		CREATE FUNCTION commit_late() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			BEGIN PERFORM pg_sleep(1); EXCEPTION WHEN query_canceled THEN PERFORM pg_sleep(1); END;
			RETURN NEW;
		END $$;
		CREATE TRIGGER commit_late BEFORE UPDATE OF confirmed_at ON leadership
		FOR EACH ROW WHEN (NEW.confirmed_at IS NOT NULL) EXECUTE FUNCTION commit_late()`)
	require.NoError(t, err)
	second := newStandby(t, url, installation, quick())
	require.NoError(t, second.Acquire(t.Context()))
	admitted := confirmedAt(t, test)
	require.Eventually(t, func() bool {
		var confirming bool
		err := test.QueryRow(t.Context(), "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE application_name = $1 AND wait_event = 'PgSleep')",
			second.ApplicationName()+":r").Scan(&confirming)
		return err == nil && confirming
	}, leaderEvent, 10*time.Millisecond, "a confirmation is under way")
	second.Close()
	require.Equal(t, admitted, confirmedAt(t, test), "Close did not wait for it")

	awaitSessionsGone(t, test, installation)

	require.Greater(t, confirmedAt(t, test), admitted, "it was committed after Close")
}

// The successor migrates, and so reads, only once every session of a former leader ended.
func TestNoFormerSessionLivesWhenTheSuccessorMigrates(t *testing.T) {
	t.Parallel()
	url, installation := led(t)
	former := named(t, url, leadership.SessionPrefix(installation)+"cccccccccccccccc")
	alive := make(chan bool, 1)
	successor := newStandbyWith(t, url, installation, quick(), func(options *leadership.Options) {
		options.Migrate = func(ctx context.Context, handle *sql.DB) error {
			alive <- former.Ping(ctx) == nil
			return database.MigrateSession(ctx, handle)
		}
	})
	require.NoError(t, successor.Acquire(t.Context()))
	t.Cleanup(successor.Close)
	require.False(t, <-alive)
}

// lockSessionOf is the pid of the candidate's lock session, 0 when it has none.
func lockSessionOf(t *testing.T, test *pgx.Conn, server *candidate) (pid int32) {
	t.Helper()
	require.NoError(t, test.QueryRow(t.Context(),
		"SELECT coalesce(max(pid), 0) FROM pg_stat_activity WHERE application_name = $1", server.ApplicationName()+":k").Scan(&pid))
	return pid
}

func awaitLockSession(t *testing.T, test *pgx.Conn, server *candidate, matches func(pid int32) bool, what string) {
	t.Helper()
	require.Eventually(t, func() bool { return matches(lockSessionOf(t, test, server)) }, leaderEvent, 10*time.Millisecond, what)
}

// A server that may not lead any more, by what it is told or by a newer schema, leaves the queue
// while it waits.
func TestAServerThatMayNotLeadAnyMoreLeavesTheQueue(t *testing.T) {
	t.Parallel()
	for name, lose := range map[string]func(t *testing.T, test *pgx.Conn, may *atomic.Bool){
		"told": func(_ *testing.T, _ *pgx.Conn, may *atomic.Bool) { may.Store(false) },
		"a newer schema": func(t *testing.T, test *pgx.Conn, _ *atomic.Bool) {
			_, err := test.Exec(t.Context(), "INSERT INTO goose_db_version (version_id, is_applied) VALUES (999999, true)")
			require.NoError(t, err)
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			url := postgres.Database(t)
			installation := uuid.New()
			lead(t, newStandby(t, url, installation, quick()), nil)
			var may atomic.Bool
			may.Store(true)
			second := newStandbyWith(t, url, installation, quick(), func(options *leadership.Options) { options.MayLead = may.Load })
			waiting(t, second)
			test := administration(t, url)
			awaitLockSession(t, test, second, func(pid int32) bool { return pid != 0 }, "it queues")
			lose(t, test, &may)
			awaitLockSession(t, test, second, func(pid int32) bool { return pid == 0 }, "it leaves the queue")
		})
	}
}

// A server that got the lock looks once more: one that may not lead by then, by what it is told or
// by a newer schema, raises nothing.
func TestAServerLooksOnceMoreWithTheLockInHand(t *testing.T) {
	t.Parallel()
	for name, lose := range map[string]func(t *testing.T, test *pgx.Conn) bool{
		"told": func(*testing.T, *pgx.Conn) bool { return false },
		"a newer schema": func(t *testing.T, test *pgx.Conn) bool {
			_, err := test.Exec(context.WithoutCancel(t.Context()), "INSERT INTO goose_db_version (version_id, is_applied) VALUES (999999, true)")
			return assert.NoError(t, err)
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			url, installation := led(t)
			test, during := administration(t, url), administration(t, url)
			timing := quick()
			timing.Look = time.Hour // only the two looks around the lock
			asked := make(chan struct{}, 64)
			var calls atomic.Int64
			waiting(t, newStandbyWith(t, url, installation, timing, func(options *leadership.Options) {
				options.MayLead = func() bool {
					call := calls.Add(1)
					select {
					case asked <- struct{}{}:
					default:
					}
					// the first is before the lock, the second with it in hand
					return call == 1 || call == 2 && lose(t, during)
				}
			}))
			for range 3 {
				testapplication.Receive(t, asked, leaderEvent, "a look")
			}
			require.Equal(t, int64(1), epochOf(t, test))
		})
	}
}

// waitingForTheLock is a lock session, named as a server's that never raised, queued for the lock.
// The connection is the test's again once answered is closed: its question for the lock runs until
// then.
func waitingForTheLock(t *testing.T, url string, installation uuid.UUID) (connection *pgx.Conn, answered <-chan struct{}) {
	t.Helper()
	connection = named(t, url, leadership.SessionPrefix(installation)+"dddddddddddddddd:k")
	pid := connection.PgConn().PID()
	locked := make(chan struct{})
	go func() {
		defer close(locked)
		_, _ = connection.Exec(context.WithoutCancel(t.Context()), "SELECT pg_advisory_lock($1)", leadership.LockKey)
	}()
	test := administration(t, url)
	t.Cleanup(func() { // before the connection is closed: end the question and wait for it
		_, _ = test.Exec(context.WithoutCancel(t.Context()), "SELECT pg_terminate_backend($1)", pid)
		<-locked
	})
	require.Eventually(t, func() bool {
		var waits bool
		err := test.QueryRow(t.Context(), "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE pid = $1 AND NOT granted)", pid).Scan(&waits)
		return err == nil && waits
	}, leaderEvent, 10*time.Millisecond, "it queues")
	return connection, locked
}

// A former leader that waits for the lock is a candidate like any other: it ends a holder that
// stands still.
func TestAFormerLeaderThatWaitsEndsAHolderThatStandsStill(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	installation := uuid.New()
	timing := quick()
	timing.StillUnraised = 500 * time.Millisecond
	first := lead(t, newStandby(t, url, installation, timing), nil)
	holding, answered := waitingForTheLock(t, url, installation)
	test := administration(t, url)

	terminate(t, test, lockSessionOf(t, test, first.candidate))
	testapplication.Receive(t, first.paused, leaderEvent, "the pause")
	testapplication.Send(t, first.resumes, struct{}{}, leaderEvent, "first.resumes")
	awaitState(t, first.candidate, leadership.StateLeading)
	testapplication.Receive(t, answered, leaderEvent, "the holder's question")
	require.Error(t, holding.Ping(t.Context()))
	require.Equal(t, int64(1), epochOf(t, test), "it goes on under its own epoch")
}

// A former leader that waits for the lock exits once another one raised the epoch.
func TestAFormerLeaderThatWaitsExitsOnceAnotherLeads(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	installation := uuid.New()
	timing := quick()
	timing.StillUnraised = time.Hour // the holder is never ended: it has to learn it while it waits
	first := lead(t, newStandby(t, url, installation, timing), nil)
	waitingForTheLock(t, url, installation)
	test := administration(t, url)

	terminate(t, test, lockSessionOf(t, test, first.candidate))
	testapplication.Receive(t, first.paused, leaderEvent, "the pause")
	testapplication.Send(t, first.resumes, struct{}{}, leaderEvent, "first.resumes")
	awaitLockSession(t, test, first.candidate, func(pid int32) bool { return pid != 0 }, "it queues")
	_, err := test.Exec(t.Context(), "UPDATE leadership SET epoch = epoch + 1")
	require.NoError(t, err)
	require.ErrorIs(t, testapplication.Receive(t, first.ended, leaderEvent, "the leader's end"), leadership.ErrDeposed)
	first.ended <- nil // for the cleanup's stop
}

// A standby whose lock session is lost cannot tell that from a restart of the database: it leaves
// the former leader its precedence once, then queues and stays.
func TestAStandbyWaitsThePrecedenceOnceAfterALostSession(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	installation := uuid.New()
	lead(t, newStandby(t, url, installation, quick()), nil)
	timing := quick()
	timing.Precedence = 3 * time.Second
	// a connection that is slow on a loaded machine is not one the database did not answer
	timing.Dial, timing.LookBound = leaderEvent/2, leaderEvent/2
	second := newStandby(t, url, installation, timing)
	waiting(t, second)
	test := administration(t, url)
	awaitLockSession(t, test, second, func(pid int32) bool { return pid != 0 }, "it queues")
	before := lockSessionOf(t, test, second)
	ended := time.Now()
	terminate(t, test, before)
	awaitLockSession(t, test, second, func(pid int32) bool { return pid != 0 && pid != before }, "it queues again")
	require.GreaterOrEqual(t, time.Since(ended), timing.Precedence, "after the former leader's precedence")

	again := lockSessionOf(t, test, second)
	testwait.Never(t, func() bool { return lockSessionOf(t, test, second) != again }, timing.Precedence+time.Second, 100*time.Millisecond, "it waits once, not again and again")
}

// One connection the database refused is taken for its outage: the standby leaves the former
// leader its precedence before it asks again, though the database answers by then.
func TestOneRefusedConnectionIsAnOutageToAStandby(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	installation := uuid.New()
	lead(t, newStandby(t, url, installation, quick()), nil)
	timing := quick()
	timing.Precedence = 5 * time.Second
	second := newStandby(t, url, installation, timing)
	waiting(t, second)
	test := administration(t, url)
	awaitLockSession(t, test, second, func(pid int32) bool { return pid != 0 }, "it queues")
	before := lockSessionOf(t, test, second)

	configuration, err := pgx.ParseConfig(url)
	require.NoError(t, err)
	database := pgx.Identifier{configuration.Database}.Sanitize()
	configuration.Database = "postgres" // a database cannot close itself to connections
	maintenance, err := pgx.ConnectConfig(t.Context(), configuration)
	require.NoError(t, err)
	t.Cleanup(func() { _ = maintenance.Close(context.WithoutCancel(t.Context())) })
	allow := func(connections string) {
		t.Helper()
		_, err := maintenance.Exec(t.Context(), "ALTER DATABASE "+database+" ALLOW_CONNECTIONS "+connections)
		require.NoError(t, err)
	}
	allow("false")
	terminate(t, test, before)
	require.Eventually(t, func() bool {
		return slices.ContainsFunc(second.events.Matching("name", "leadership.standby"), func(event map[string]any) bool {
			return strings.Contains(fmt.Sprint(event), "connect the leader's lock session")
		})
	}, leaderEvent, 10*time.Millisecond, "a connection was refused")
	allow("true")
	allowed := time.Now()

	awaitLockSession(t, test, second, func(pid int32) bool { return pid != 0 && pid != before }, "it queues again")
	require.Greater(t, time.Since(allowed), timing.Precedence-time.Second, "after the former leader's precedence")
}

// confirmedAt is the row's last confirmation, the zero time before the first.
func confirmedAt(t *testing.T, test *pgx.Conn) (confirmed time.Time) {
	t.Helper()
	require.NoError(t, test.QueryRow(t.Context(), "SELECT coalesce(confirmed_at, 'epoch') FROM leadership").Scan(&confirmed))
	return confirmed
}

// Commits of 8 s for everybody pause nobody and move nobody: a confirmation has a commit's bound.
func TestCommitsOfEightSecondsPauseNobody(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	installation := uuid.New()
	timing := leadership.DefaultTiming()
	first := lead(t, newStandby(t, url, installation, timing), nil)
	waiting(t, newStandby(t, url, installation, timing))
	test := administration(t, url)
	slowedBy(t, test, 8, slowConfirmations, slowReports)
	before := confirmedAt(t, test)
	select {
	case <-first.paused:
		t.Fatal("the leader paused")
	case <-time.After(30 * time.Second): //nolint:forbidigo // that nothing happens has no event
	}
	require.Greater(t, confirmedAt(t, test).Sub(before), 10*time.Second, "it went on confirming")
	require.Equal(t, int64(1), epochOf(t, test))
}

// A confirmation that took longer than the interval is followed at once.
func TestASlowConfirmationIsFollowedAtOnce(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	timing := quick()
	timing.Confirm, timing.Report, timing.Unconfirmed = 5*time.Second, time.Hour, time.Hour
	lead(t, newStandby(t, url, uuid.New(), timing), nil)
	test := administration(t, url)
	slowedBy(t, test, 6, slowConfirmations)
	next := func(after time.Time) time.Time {
		t.Helper()
		var confirmed time.Time
		require.Eventually(t, func() bool { confirmed = confirmedAt(t, test); return confirmed.After(after) },
			leaderEvent, 10*time.Millisecond, "a confirmation")
		return confirmed
	}
	first := next(next(confirmedAt(t, test))) // one begun after the trigger
	require.Less(t, next(first).Sub(first), 9*time.Second)
}

// A paused leader that kept its lock looks too: one that may not lead any more gives the lock up.
func TestAPausedLeaderThatMayNotLeadGivesUpTheLockItKept(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	installation := uuid.New()
	var may atomic.Bool
	may.Store(true)
	first := lead(t, newStandbyWith(t, url, installation, quick(), func(options *leadership.Options) { options.MayLead = may.Load }), nil)
	second := newStandby(t, url, installation, quick())
	acquired := waiting(t, second)
	pool := newPool(t, first.candidate)
	may.Store(false)
	_, err := pool.Exec(t.Context(), "SELECT pg_terminate_backend(pg_backend_pid())")
	require.Error(t, err)
	testapplication.Receive(t, first.paused, leaderEvent, "the pause")
	testapplication.Send(t, first.resumes, struct{}{}, leaderEvent, "first.resumes")
	require.NoError(t, testapplication.Receive(t, acquired, leaderEvent, "the other one leads"))
}

// A confirmation answered with a warning before the admission does not end the confirming: a
// migration may go on for longer than any standby's patience (B162).
func TestAWarnedConfirmationDuringAMigrationIsFollowedByTheNext(t *testing.T) {
	t.Parallel()
	url := testdatabase.NewRestartable(t).URL()
	installation := uuid.New()
	lead(t, newStandby(t, url, installation, quick()), nil).stop()
	leader, migrating, migrated := longMigration(t, url, installation, true)
	acquiring := make(chan error, 1)
	go func() { acquiring <- leader.Acquire(t.Context()) }()
	t.Cleanup(leader.Close)
	testapplication.Receive(t, migrating, leaderEvent, "the migration's start")
	test := administration(t, url)

	unreplicated(t, test)
	require.Eventually(t, func() bool {
		var cancelled bool
		err := test.QueryRow(t.Context(), `SELECT pg_cancel_backend(pid) FROM pg_stat_activity
			WHERE wait_event = 'SyncRep' AND query LIKE '%SET confirmed_at = clock_timestamp()%'`).Scan(&cancelled)
		if err == nil && cancelled {
			return true
		}
		// A report waits before it on the same session: let it go.
		_, _ = test.Exec(t.Context(), `SELECT pg_cancel_backend(pid) FROM pg_stat_activity
			WHERE wait_event = 'SyncRep' AND backend_type = 'client backend'`)
		return false
	}, leaderEvent, 10*time.Millisecond, "a confirmation answered with a warning")
	var warned time.Time
	require.NoError(t, test.QueryRow(t.Context(), "SELECT confirmed_at FROM leadership").Scan(&warned))
	replicatedAgain(t, test)

	require.Eventually(t, func() bool {
		var confirmed time.Time
		err := test.QueryRow(t.Context(), "SELECT confirmed_at FROM leadership").Scan(&confirmed)
		return err == nil && confirmed.After(warned)
	}, leaderEvent, 10*time.Millisecond, "the next confirmation")
	close(migrated)
	require.NoError(t, testapplication.Receive(t, acquiring, leaderEvent, "the migration"))
}
