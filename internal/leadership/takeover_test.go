package leadership_test

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/testapplication"
)

// absent is how long a test waits to see that nothing happens: several times the bound that would
// make it happen.
const absent = 4 * time.Second

func named(t *testing.T, url, name string) *pgx.Conn {
	t.Helper()
	configuration, err := pgx.ParseConfig(url)
	require.NoError(t, err)
	configuration.RuntimeParams["application_name"] = name
	connection, err := pgx.ConnectConfig(t.Context(), configuration)
	require.NoError(t, err)
	t.Cleanup(func() { _ = connection.Close(context.WithoutCancel(t.Context())) })
	return connection
}

// led is a database a server with standbys led once, at epoch 1, and left: its row stands still.
func led(t *testing.T) (string, uuid.UUID) {
	t.Helper()
	url, installation := postgres.Database(t), uuid.New()
	first := newStandby(t, url, installation, quick())
	require.NoError(t, first.Acquire(t.Context()))
	first.Close()
	awaitSessionsGone(t, administration(t, url), installation)
	return url, installation
}

// awaitSessionsGone waits for the database to have ended every session of the installation. Close
// gives up a confirmation in flight without waiting for the database, which can still commit it:
// only with its session gone does the row stand still.
func awaitSessionsGone(t *testing.T, test *pgx.Conn, installation uuid.UUID) {
	t.Helper()
	require.Eventually(t, func() bool {
		var sessions int
		err := test.QueryRow(t.Context(), "SELECT count(*) FROM pg_stat_activity WHERE application_name LIKE $1",
			leadership.SessionPrefix(installation)+"%").Scan(&sessions)
		return err == nil && sessions == 0
	}, leaderEvent, 10*time.Millisecond, "the former leader's sessions are gone")
}

// holder is a session that holds the leader's lock under name, as a server's lock session does.
func holder(t *testing.T, url, name string) *pgx.Conn {
	t.Helper()
	connection := named(t, url, name)
	_, err := connection.Exec(t.Context(), "SELECT pg_advisory_lock($1)", leadership.LockKey)
	require.NoError(t, err)
	return connection
}

// The drain ends a former leader's open transaction and spares its report sessions.
func TestATakeoverEndsTheFormerLeadersTransactionAndSparesItsReports(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	installation := uuid.New()
	first := lead(t, newStandby(t, url, installation, quick()), nil)
	pool := newPool(t, first.candidate)
	transaction, err := pool.Begin(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { _ = transaction.Rollback(context.WithoutCancel(t.Context())) })
	_, err = transaction.Exec(t.Context(), insertKey)
	require.NoError(t, err)

	second := newStandby(t, url, installation, quick())
	acquired := waiting(t, second)
	test := administration(t, url)
	sessions := func(name string) (count int) {
		require.NoError(t, test.QueryRow(t.Context(), "SELECT count(*) FROM pg_stat_activity WHERE application_name = $1", name).Scan(&count))
		return count
	}
	reports := func() (pids string) {
		require.NoError(t, test.QueryRow(t.Context(),
			"SELECT coalesce(string_agg(pid::text, ',' ORDER BY pid), '') FROM pg_stat_activity WHERE application_name = $1", first.ApplicationName()+":r").Scan(&pids))
		return pids
	}
	require.Eventually(t, func() bool { return sessions(first.ApplicationName()+":r") == 2 }, leaderEvent, 10*time.Millisecond, "both report sessions")
	reporting := reports()
	var former int32
	require.NoError(t, test.QueryRow(t.Context(),
		"SELECT pid FROM pg_stat_activity WHERE application_name = $1", first.ApplicationName()+":k").Scan(&former))
	terminate(t, test, former)
	require.NoError(t, testapplication.Receive(t, acquired, leaderEvent, "the takeover"))

	require.Error(t, transaction.Commit(t.Context()))
	require.Zero(t, sessions(first.ApplicationName()), "no session of the former pool")
	// The former leader's pause cancels a confirmation in flight, and its client then closes that
	// session itself and opens another at its next use. The drain tells its two report sessions by
	// nothing, so one that is still there shows that it spared them.
	left := strings.Split(reports(), ",")
	require.True(t, slices.ContainsFunc(strings.Split(reporting, ","), func(pid string) bool { return slices.Contains(left, pid) }),
		"of %s none is left: %s", reporting, left)
}

// Two standbys that see the same stopped leader end it once: one claim wins, the loser's end
// hits nothing, and the next leader's session is never ended.
func TestTwoStandbysEndAStoppedLeaderOnce(t *testing.T) {
	t.Parallel()
	url, installation := led(t)
	test := administration(t, url)
	records := repository.NewLeadershipRepository()
	process := "aaaaaaaaaaaaaaaa"
	_, err := test.Exec(t.Context(), "UPDATE leadership SET process = $1", process)
	require.NoError(t, err)
	standbys := []*pgx.Conn{named(t, url, "one"), named(t, url, "two")}
	for round := range 50 {
		stopped := holder(t, url, leadership.SessionPrefix(installation)+process+":k")
		_, err := test.Exec(t.Context(), "UPDATE leadership SET confirmed_at = clock_timestamp(), forced_at = NULL")
		require.NoError(t, err)
		seen, err := records.Observe(t.Context(), test)
		require.NoError(t, err)
		next := named(t, url, "next")
		locked := make(chan error, 1)
		go func() {
			_, err := next.Exec(t.Context(), "SELECT pg_advisory_lock($1)", leadership.LockKey)
			locked <- err
		}()

		won := make([]bool, len(standbys))
		var group errgroup.Group
		for index, connection := range standbys {
			group.Go(func() (err error) {
				won[index], err = records.Claim(t.Context(), connection, seen, []string{"one", "two"}[index], repository.ClaimTimes{Cooldown: 10 * time.Minute, Abandoned: 10 * time.Second})
				return err
			})
		}
		require.NoError(t, group.Wait())
		require.NotEqual(t, won[0], won[1], "round %d: one claim wins", round)
		winner := 0
		if won[1] {
			winner = 1
		}
		loser := 1 - winner
		ended, err := records.End(t.Context(), standbys[loser], seen, true, []string{"one", "two"}[loser])
		require.NoError(t, err)
		require.False(t, ended, "round %d: the loser ends nobody", round)
		ended, err = records.End(t.Context(), standbys[winner], seen, true, []string{"one", "two"}[winner])
		require.NoError(t, err)
		require.True(t, ended, "round %d", round)
		require.NoError(t, testapplication.Receive(t, locked, leaderEvent, "the next leader's lock"))
		require.Error(t, stopped.Ping(t.Context()))

		// The next leader has the lock and has raised: a late second statement hits nobody.
		_, err = test.Exec(t.Context(), "UPDATE leadership SET epoch = epoch + 1")
		require.NoError(t, err)
		ended, err = records.End(t.Context(), standbys[winner], seen, true, []string{"one", "two"}[winner])
		require.NoError(t, err)
		require.False(t, ended, "round %d: a standby that was stopped between its statements", round)
		ended, err = records.End(t.Context(), standbys[winner], seen, false, []string{"one", "two"}[winner])
		require.NoError(t, err)
		require.False(t, ended, "round %d: nor for a holder it saw unraised", round)
		require.NoError(t, next.Ping(t.Context()))
		require.NoError(t, next.Close(t.Context()))
	}
}

// A standby that got the lock and froze before it raised is ended by the other one, which leads.
func TestAStandbyEndsAHolderThatNeverRaised(t *testing.T) {
	t.Parallel()
	url, installation := led(t)
	frozen := holder(t, url, leadership.SessionPrefix(installation)+"bbbbbbbbbbbbbbbb:k")
	timing := quick()
	timing.StillUnraised = 500 * time.Millisecond
	timing.Still, timing.StillUnconfirmed = time.Hour, time.Hour // only the bound of a holder that never raised
	second := newStandby(t, url, installation, timing)

	require.NoError(t, testapplication.Receive(t, waiting(t, second), leaderEvent, "the takeover"))
	require.Error(t, frozen.Ping(t.Context()))
	require.Equal(t, int64(2), second.Epoch())
}

// slowly makes every commit that changes what trigger names take 1.5 s.
func slowly(t *testing.T, test *pgx.Conn, triggers ...string) {
	t.Helper()
	slowedBy(t, test, 1.5, triggers...)
}

// slowedBy makes every commit that changes what trigger names take seconds more.
func slowedBy(t *testing.T, test *pgx.Conn, seconds float64, triggers ...string) {
	t.Helper()
	statements := []string{fmt.Sprintf(`CREATE FUNCTION slow() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep(%g); RETURN NULL; END $$`, seconds)}
	for _, trigger := range triggers {
		statements = append(statements, "CREATE CONSTRAINT TRIGGER slow "+trigger+" EXECUTE FUNCTION slow()")
	}
	for _, statement := range statements {
		_, err := test.Exec(t.Context(), statement)
		require.NoError(t, err)
	}
}

const (
	slowConfirmations = `AFTER UPDATE ON leadership DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (OLD.confirmed_at IS DISTINCT FROM NEW.confirmed_at)`
	slowReports       = `AFTER INSERT OR UPDATE ON server_processes DEFERRABLE INITIALLY DEFERRED FOR EACH ROW`
)

// slowTiming is a leader whose confirmations come further apart than the standby's patience once
// commits are slow.
func slowTiming() leadership.Timing {
	timing := quick()
	timing.Confirm, timing.Unconfirmed = 6*time.Second, 20*time.Second
	timing.Still, timing.StillUnconfirmed, timing.Fast = 2*time.Second, 2*time.Second, time.Second
	return timing
}

// A database slow for both moves nobody.
func TestADatabaseSlowForEveryoneMovesNobody(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	installation := uuid.New()
	first := lead(t, newStandby(t, url, installation, slowTiming()), nil)
	second := newStandby(t, url, installation, slowTiming())
	slowly(t, administration(t, url), slowConfirmations, slowReports)
	acquired := waiting(t, second)

	select {
	case err := <-acquired:
		t.Fatalf("the standby took over: %v", err)
	case <-time.After(3 * absent): //nolint:forbidigo // an absence has no event
	}
	require.NoError(t, first.Available())
}

// A leader slow for a reason of its own is replaced.
func TestALeaderSlowAloneIsReplaced(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	installation := uuid.New()
	lead(t, newStandby(t, url, installation, slowTiming()), nil)
	second := newStandby(t, url, installation, slowTiming())
	slowly(t, administration(t, url), slowConfirmations)

	require.NoError(t, testapplication.Receive(t, waiting(t, second), leaderEvent, "the takeover"))
}

// longMigration is a candidate whose migration lasts until the answered channel is closed.
func longMigration(t *testing.T, url string, installation uuid.UUID, standbys bool) (*candidate, chan struct{}, chan struct{}) {
	t.Helper()
	migrating, migrated := make(chan struct{}), make(chan struct{})
	timing := quick()
	return newStandbyWith(t, url, installation, timing, func(options *leadership.Options) {
		options.Standbys = standbys
		options.Migrate = func(ctx context.Context, handle *sql.DB) error {
			close(migrating)
			select {
			case <-migrated:
			case <-ctx.Done():
				return ctx.Err()
			}
			return database.MigrateSession(ctx, handle)
		}
	}), migrating, migrated
}

func impatient() leadership.Timing {
	timing := quick()
	timing.Still, timing.StillUnconfirmed, timing.StillUnraised = time.Second, time.Second, 500*time.Millisecond
	return timing
}

// nobodyIsEnded waits absent with a standby beside whoever acquiring holds the lock, then lets the
// migration finish.
func nobodyIsEnded(t *testing.T, url string, installation uuid.UUID, migrated chan struct{}, holding <-chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	standby := newStandby(t, url, installation, impatient())
	acquired := make(chan error, 1)
	go func() { acquired <- standby.Acquire(ctx) }()
	t.Cleanup(standby.Close)

	select {
	case err := <-holding:
		t.Fatalf("the migration's holder was ended: %v", err)
	case err := <-acquired:
		t.Fatalf("the standby took over: %v", err)
	case <-time.After(absent): //nolint:forbidigo // an absence has no event
	}
	cancel()
	require.ErrorIs(t, testapplication.Receive(t, acquired, leaderEvent, "the standby's end"), context.Canceled)
	close(migrated)
	require.NoError(t, testapplication.Receive(t, holding, leaderEvent, "the migration"))
}

// A leader confirms from its raise on, so a long migration ends nothing.
func TestALongMigrationEndsNothing(t *testing.T) {
	t.Parallel()
	url, installation := led(t)
	leader, migrating, migrated := longMigration(t, url, installation, true)
	acquiring := make(chan error, 1)
	go func() { acquiring <- leader.Acquire(t.Context()) }()
	t.Cleanup(leader.Close)
	testapplication.Receive(t, migrating, leaderEvent, "the migration's start")

	nobodyIsEnded(t, url, installation, migrated, acquiring)
}

// A lock holder that runs without standbys, cmd/migrate or a server, is never ended.
func TestAHolderWithoutStandbysIsNeverEnded(t *testing.T) {
	t.Parallel()
	t.Run("cmd/migrate", func(t *testing.T) {
		t.Parallel()
		url, installation := led(t)
		migrating, migrated, holding := make(chan struct{}), make(chan struct{}), make(chan error, 1)
		go func() {
			holding <- leadership.MigrateAlone(t.Context(), url, repository.NewLeadershipRepository(), func(context.Context, *sql.DB) error {
				close(migrating)
				<-migrated
				return nil
			})
		}()
		testapplication.Receive(t, migrating, leaderEvent, "the migration's start")
		nobodyIsEnded(t, url, installation, migrated, holding)
	})
	t.Run("a server without STANDBYS", func(t *testing.T) {
		t.Parallel()
		url, installation := led(t)
		server, migrating, migrated := longMigration(t, url, installation, false)
		holding := make(chan error, 1)
		go func() { holding <- server.Acquire(t.Context()) }()
		t.Cleanup(server.Close)
		testapplication.Receive(t, migrating, leaderEvent, "the migration's start")
		nobodyIsEnded(t, url, installation, migrated, holding)
	})
}

// Confirm commits at its call, so what was read before it is older than it; a replaced leader
// learns it there.
func TestConfirmCommitsAtItsCall(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	timing := quick()
	timing.Confirm, timing.Unconfirmed = time.Hour, time.Hour
	leader := lead(t, newStandby(t, url, uuid.New(), timing), nil)
	test := administration(t, url)
	var before, read, after time.Time
	require.NoError(t, test.QueryRow(t.Context(), "SELECT confirmed_at, clock_timestamp() FROM leadership").Scan(&before, &read))
	require.NoError(t, leader.Confirm(t.Context()))
	require.NoError(t, test.QueryRow(t.Context(), "SELECT confirmed_at FROM leadership").Scan(&after))
	require.True(t, after.After(read), "%s, read at %s", after, read)

	_, err := test.Exec(t.Context(), "UPDATE leadership SET epoch = epoch + 1, process = 'ffffffffffffffff'")
	require.NoError(t, err)
	require.ErrorIs(t, leader.Confirm(t.Context()), repository.ErrReplaced)
	require.ErrorIs(t, leader.Available(), leadership.ErrNotLeading)
	testapplication.Receive(t, leader.paused, leaderEvent, "the pause")
	testapplication.Send(t, leader.resumes, struct{}{}, leaderEvent, "leader.resumes")
	require.ErrorIs(t, testapplication.Receive(t, leader.ended, leaderEvent, "the leader's end"), leadership.ErrDeposed)
	testapplication.Send(t, leader.ended, nil, leaderEvent, "leader.ended") // for the cleanup
}

// A claim and an end take only a leader that is still as it was seen: one that confirmed since
// came back (B162).
func TestALeaderThatCameBackIsNeitherClaimedNorEnded(t *testing.T) {
	t.Parallel()
	url, installation := led(t)
	test := administration(t, url)
	records := repository.NewLeadershipRepository()
	process := "aaaaaaaaaaaaaaaa"
	_, err := test.Exec(t.Context(), "UPDATE leadership SET process = $1, confirmed_at = clock_timestamp()", process)
	require.NoError(t, err)
	stopped := holder(t, url, leadership.SessionPrefix(installation)+process+":k")
	standby := named(t, url, "one")
	times := repository.ClaimTimes{Cooldown: 10 * time.Minute, Abandoned: 10 * time.Second}
	observe := func() repository.Observation {
		seen, err := records.Observe(t.Context(), test)
		require.NoError(t, err)
		return seen
	}
	confirm := func() {
		_, err := test.Exec(t.Context(), "UPDATE leadership SET confirmed_at = clock_timestamp()")
		require.NoError(t, err)
	}

	seen := observe()
	confirm()
	won, err := records.Claim(t.Context(), standby, seen, "one", times)
	require.NoError(t, err)
	require.False(t, won, "no claim on a leader that confirmed since")

	seen = observe()
	won, err = records.Claim(t.Context(), standby, seen, "one", times)
	require.NoError(t, err)
	require.True(t, won)
	confirm()
	for _, raised := range []bool{true, false} {
		ended, err := records.End(t.Context(), standby, seen, raised, "one")
		require.NoError(t, err)
		require.False(t, ended, "raised %t", raised)
	}
	require.NoError(t, stopped.Ping(t.Context()))
}

// A holder that raised and never confirmed may be in the middle of a migration: it has the longer
// patience (B162).
func TestAHolderThatNeverConfirmedHasTheLongerPatience(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	installation := uuid.New()
	stalled := quick()
	stalled.Confirm, stalled.Unconfirmed = time.Hour, time.Hour
	first := lead(t, newStandby(t, url, installation, stalled), nil)
	_, err := administration(t, url).Exec(t.Context(), "UPDATE leadership SET confirmed_at = NULL")
	require.NoError(t, err)

	patient := quick()
	patient.Still, patient.StillUnconfirmed = time.Second, time.Hour
	acquired := waiting(t, newStandby(t, url, installation, patient))
	select {
	case err := <-acquired:
		t.Fatalf("the standby took over: %v", err)
	case <-time.After(5 * time.Second): //nolint:forbidigo // an absence has no event
	}
	require.NoError(t, first.Available())
}

// A leader that a confirmation found replaced drains nothing on its way out: the sessions are its
// successor's.
func TestAReplacedLeaderEndsNobodysSession(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	installation := uuid.New()
	timing := quick()
	timing.Confirm, timing.Unconfirmed = time.Hour, time.Hour
	leader := lead(t, newStandby(t, url, installation, timing), nil)
	successors := named(t, url, leadership.SessionPrefix(installation)+"ffffffffffffffff")
	// The row names another leader, under the same epoch: only the confirmation can tell.
	_, err := administration(t, url).Exec(t.Context(), "UPDATE leadership SET process = 'ffffffffffffffff'")
	require.NoError(t, err)

	require.ErrorIs(t, leader.Confirm(t.Context()), repository.ErrReplaced)
	testapplication.Receive(t, leader.paused, leaderEvent, "the pause")
	testapplication.Send(t, leader.resumes, struct{}{}, leaderEvent, "leader.resumes")
	require.ErrorIs(t, testapplication.Receive(t, leader.ended, leaderEvent, "the leader's end"), leadership.ErrDeposed)
	require.NoError(t, successors.Ping(t.Context()))
	testapplication.Send(t, leader.ended, nil, leaderEvent, "leader.ended") // for the cleanup
}

// The patience is asked for again after the claim, which may take long (B162).
func TestADatabaseThatGotSlowDuringTheClaimEndsNobody(t *testing.T) {
	t.Parallel()
	frozen := frozenLeader(t)
	timing := quick()
	timing.Still = 500 * time.Millisecond
	gate, err := frozen.test.Begin(t.Context())
	require.NoError(t, err)
	defer func() { _ = gate.Rollback(context.WithoutCancel(t.Context())) }()
	_, err = gate.Exec(t.Context(), "select 1 from leadership for update")
	require.NoError(t, err)
	second := newStandby(t, frozen.url, frozen.installation, timing)
	waiting(t, second)
	admin := administration(t, frozen.url)
	// on the test's own goroutine: a condition still running would share the connection with the
	// cleanup that closes it
	wait := func(pattern string) {
		t.Helper()
		deadline := time.Now().Add(leaderEvent)
		for {
			var found bool
			require.NoError(t, admin.QueryRow(t.Context(),
				"select exists(select 1 from pg_stat_activity where datname=current_database() and wait_event_type='Lock' and query like $1)", pattern).Scan(&found))
			if found {
				return
			}
			require.True(t, time.Now().Before(deadline), pattern)
			<-time.After(10 * time.Millisecond) //nolint:forbidigo // the database tells of no wait
		}
	}
	wait("%forced_by%")
	block, err := administration(t, frozen.url).Begin(t.Context())
	require.NoError(t, err)
	defer func() { _ = block.Rollback(context.WithoutCancel(t.Context())) }()
	_, err = block.Exec(t.Context(), "lock table server_processes in access exclusive mode")
	require.NoError(t, err)
	wait("%INSERT INTO server_processes%")
	<-time.After(timing.Fast + 100*time.Millisecond) //nolint:forbidigo // a report is overdue by the clock alone
	require.NoError(t, gate.Commit(t.Context()))
	stays(t, frozen.leader, 500*time.Millisecond)
}
