package leadership_test

import (
	"context"
	"database/sql"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/testapplication"
)

const frozenProcess = "aaaaaaaaaaaaaaaa"

// frozenLeader is a database whose leader stands still: its lock session holds the lock, the row
// names it and its confirmation does not move.
type frozen struct {
	url          string
	installation uuid.UUID
	leader, test *pgx.Conn
}

func frozenLeader(t *testing.T) frozen {
	t.Helper()
	url, installation := led(t)
	test := administration(t, url)
	leader := holder(t, url, leadership.SessionPrefix(installation)+frozenProcess+":k")
	_, err := test.Exec(t.Context(), "UPDATE leadership SET process = $1, confirmed_at = clock_timestamp(), forced_at = NULL", frozenProcess)
	require.NoError(t, err)
	return frozen{url: url, installation: installation, leader: leader, test: test}
}

// stays says that the holder is not ended while the test waits.
func stays(t *testing.T, holder *pgx.Conn, wait time.Duration) {
	t.Helper()
	<-time.After(wait) //nolint:forbidigo // that nothing happens has no event
	require.NoError(t, holder.Ping(t.Context()), "the holder was ended")
}

func ended(t *testing.T, holder *pgx.Conn, what string) {
	t.Helper()
	require.Eventually(t, func() bool { return holder.Ping(context.WithoutCancel(t.Context())) != nil }, leaderEvent, 50*time.Millisecond, what)
}

// A report that hangs counts as slow at once, and a slow phase of the database starts the
// patience again instead of ruling the standby out for as long as the leader stands still.
func TestASlowPhaseOfTheDatabaseStartsThePatienceAgain(t *testing.T) {
	t.Parallel()
	stopped := frozenLeader(t)
	url, installation, leader, test := stopped.url, stopped.installation, stopped.leader, stopped.test
	timing := quick()
	// the patience is longer than a busy host stands still between the first report and the lock
	timing.Still, timing.Fast = 10*time.Second, 300*time.Millisecond
	standby := newStandby(t, url, installation, timing)
	acquired := waiting(t, standby)
	require.Eventually(t, func() bool { return standby.CouldLead() == nil }, leaderEvent, 10*time.Millisecond, "its first report")
	<-time.After(time.Second) //nolint:forbidigo // it sees the leader, then reports fast after that

	transaction, err := test.Begin(t.Context())
	require.NoError(t, err)
	_, err = transaction.Exec(t.Context(), "LOCK TABLE server_processes IN ACCESS EXCLUSIVE MODE")
	require.NoError(t, err)
	stays(t, leader, 12*time.Second) // the report hangs: the database is not fast for this standby
	require.NoError(t, transaction.Rollback(t.Context()))

	require.NoError(t, testapplication.Receive(t, acquired, leaderEvent, "the takeover once the database is fast again"))
}

// What the standby may not do any more while its claim waited, it does not do after it.
func TestAStandbyThatMayNotLeadAfterItsClaimEndsNobody(t *testing.T) {
	t.Parallel()
	stopped := frozenLeader(t)
	url, installation, leader, test := stopped.url, stopped.installation, stopped.leader, stopped.test
	timing := quick()
	timing.Still = 500 * time.Millisecond
	var may atomic.Bool
	may.Store(true)
	transaction, err := test.Begin(t.Context())
	require.NoError(t, err)
	_, err = transaction.Exec(t.Context(), "SELECT 1 FROM leadership FOR UPDATE")
	require.NoError(t, err)
	waiting(t, newStandbyWith(t, url, installation, timing, func(options *leadership.Options) { options.MayLead = may.Load }))
	other := administration(t, url)
	require.Eventually(t, func() bool {
		var claiming bool
		err := other.QueryRow(t.Context(),
			"SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock' AND query LIKE '%forced_by%')").Scan(&claiming)
		return err == nil && claiming
	}, leaderEvent, 10*time.Millisecond, "the claim waits for the row")
	may.Store(false)
	require.NoError(t, transaction.Commit(t.Context()))
	stays(t, leader, 2*time.Second)
	var claimed bool
	require.NoError(t, other.QueryRow(t.Context(), "SELECT forced_at IS NOT NULL FROM leadership").Scan(&claimed))
	require.True(t, claimed, "the claim had been made")
}

// A claimant that stopped right after its claim: another standby finishes it.
func TestAStandbyFinishesTheClaimOfOneThatStopped(t *testing.T) {
	t.Parallel()
	stopped := frozenLeader(t)
	url, installation, leader, test := stopped.url, stopped.installation, stopped.leader, stopped.test
	records := repository.NewLeadershipRepository()
	seen, err := records.Observe(t.Context(), test)
	require.NoError(t, err)
	won, err := records.Claim(t.Context(), test, seen, "bbbbbbbbbbbbbbbb", repository.ClaimTimes{Cooldown: time.Hour, Abandoned: time.Hour})
	require.NoError(t, err)
	require.True(t, won)
	timing := quick()
	timing.Still, timing.Abandoned = 500*time.Millisecond, 10*time.Second
	second := newStandby(t, url, installation, timing)
	acquired := waiting(t, second)
	stays(t, leader, 3*time.Second) // the claimant has its time
	require.NoError(t, testapplication.Receive(t, acquired, leaderEvent, "the other one leads"))
	ended(t, leader, "the frozen leader is ended")
}

// Every confirmation puts the pause off, a dispatch's too.
func TestAnExplicitConfirmationPutsThePauseOff(t *testing.T) {
	t.Parallel()
	timing := quick()
	timing.Confirm, timing.Unconfirmed = time.Hour, 10*time.Second
	first := lead(t, newStandby(t, postgres.Database(t), uuid.New(), timing), nil)
	for range 24 { // together longer than a leader stays unconfirmed
		<-time.After(500 * time.Millisecond) //nolint:forbidigo // the time between two confirmations
		require.NoError(t, first.Confirm(t.Context()))
	}
	require.Empty(t, first.paused)
}

// The pool is admitted only once a confirmation succeeded that began after the migrations.
func TestThePoolIsAdmittedOnlyAfterAConfirmation(t *testing.T) {
	t.Parallel()
	url, installation := led(t)
	test := administration(t, url)
	for _, statement := range []string{
		`CREATE FUNCTION refuse() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'no confirmation'; END $$`,
		`CREATE TRIGGER refuse BEFORE UPDATE ON leadership FOR EACH ROW WHEN (NEW.confirmed_at IS NOT NULL AND NEW.confirmed_at IS DISTINCT FROM OLD.confirmed_at) EXECUTE FUNCTION refuse()`,
	} {
		_, err := test.Exec(t.Context(), statement)
		require.NoError(t, err)
	}
	server := newStandby(t, url, installation, quick())
	acquired := waiting(t, server)
	require.Eventually(t, func() bool { return epochOf(t, test) == 2 }, leaderEvent, 10*time.Millisecond, "the raise")
	pool := newPool(t, server)
	for range 10 {
		<-time.After(200 * time.Millisecond) //nolint:forbidigo // that nothing happens has no event
		require.ErrorIs(t, pool.Ping(t.Context()), leadership.ErrNotLeading)
	}
	_, err := test.Exec(t.Context(), "DROP TRIGGER refuse ON leadership")
	require.NoError(t, err)
	require.NoError(t, testapplication.Receive(t, acquired, leaderEvent, "the acquisition"))
	require.NoError(t, pool.Ping(t.Context()))
}

// Standbys that ask while the leader's migration builds an index concurrently: the migration ends,
// nobody is ended, and no session ever waits for a lock.
func TestStandbysAskWhileTheLeaderBuildsAnIndexConcurrently(t *testing.T) {
	t.Parallel()
	url, installation := led(t)
	test := administration(t, url)
	_, err := test.Exec(t.Context(), "CREATE TABLE indexed (value int)")
	require.NoError(t, err)
	migrating, standing := make(chan struct{}), make(chan struct{})
	leader := newStandbyWith(t, url, installation, quick(), func(options *leadership.Options) {
		options.Migrate = func(ctx context.Context, handle *sql.DB) error {
			close(migrating)
			select {
			case <-standing:
			case <-ctx.Done():
				return ctx.Err()
			}
			if err := database.MigrateSession(ctx, handle); err != nil {
				return err
			}
			bounded, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()
			_, err := handle.ExecContext(bounded, "CREATE INDEX CONCURRENTLY indexed_value ON indexed (value)")
			return err
		}
	})
	release := sync.OnceFunc(func() { close(standing) })
	t.Cleanup(release) // a failed check leaves no migration waiting
	acquired := waiting(t, leader)
	<-migrating
	for range 2 {
		standby := newStandby(t, url, installation, quick())
		waiting(t, standby)
		awaitLockSession(t, test, standby, func(pid int32) bool { return pid != 0 }, "it asks")
	}
	var waits int
	// the candidates' own sessions alone: the server holds other tests' databases too
	require.NoError(t, test.QueryRow(t.Context(), `SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid
		WHERE NOT l.granted AND a.application_name LIKE $1`, leadership.SessionPrefix(installation)+"%").Scan(&waits))
	require.Zero(t, waits, "no session waits for a lock")
	release()
	require.NoError(t, testapplication.Receive(t, acquired, leaderEvent, "the leader's acquisition"))
	var valid bool
	require.NoError(t, test.QueryRow(t.Context(), "SELECT indisvalid FROM pg_index WHERE indexrelid = 'indexed_value'::regclass").Scan(&valid))
	require.True(t, valid)
	require.Equal(t, int64(2), epochOf(t, test))
}

// Every commit a former leader was told of is in what its successor reads first.
func TestTheSuccessorReadsEveryCommitTheFormerLeaderWasToldOf(t *testing.T) {
	t.Parallel()
	url, installation := led(t)
	test := administration(t, url)
	_, err := test.Exec(t.Context(), "CREATE TABLE told (value int)")
	require.NoError(t, err)
	former := named(t, url, leadership.SessionPrefix(installation)+"cccccccccccccccc")
	var told atomic.Int64
	first, finished := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(finished)
		for {
			if _, err := former.Exec(context.WithoutCancel(t.Context()), "INSERT INTO told VALUES (1)"); err != nil {
				return
			}
			if told.Add(1) == 1 {
				close(first)
			}
		}
	}()
	<-first
	read := make(chan int64, 1)
	successor := newStandbyWith(t, url, installation, quick(), func(options *leadership.Options) {
		options.Migrate = func(ctx context.Context, handle *sql.DB) error {
			var rows int64
			if err := handle.QueryRowContext(ctx, "SELECT count(*) FROM told").Scan(&rows); err != nil {
				return err
			}
			read <- rows
			return database.MigrateSession(ctx, handle)
		}
	})
	require.NoError(t, successor.Acquire(t.Context()))
	t.Cleanup(successor.Close)
	rows := <-read
	<-finished
	require.GreaterOrEqual(t, rows, told.Load())
}

// The leader says how many standbys could take over, each standby whether it could.
func TestTheLeaderCountsTheStandbysThatCouldTakeOver(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	installation := uuid.New()
	first := lead(t, newStandby(t, url, installation, quick()), nil)
	var may, inTime atomic.Bool
	may.Store(true)
	inTime.Store(true)
	second := newStandbyWith(t, url, installation, quick(), func(options *leadership.Options) {
		options.MayLead, options.Healthy = may.Load, inTime.Load
	})
	waiting(t, second)
	gauge := func(server *candidate, name string) func() float64 {
		return func() float64 {
			value, err := testutil.GatherAndCount(server.registry, name)
			require.NoError(t, err)
			require.Equal(t, 1, value)
			families, err := server.registry.Gather()
			require.NoError(t, err)
			for _, family := range families {
				if family.GetName() == name {
					return family.GetMetric()[0].GetGauge().GetValue()
				}
			}
			return -1
		}
	}
	leaderSees, standbyIs := gauge(first.candidate, "builder_leadership_warm_standbys"), gauge(second, "builder_leadership_warm")
	read := func(value func() float64, wanted float64, what string) {
		t.Helper()
		require.Eventually(t, func() bool { return value() == wanted }, leaderEvent, 20*time.Millisecond, what)
	}
	read(leaderSees, 1, "one warm standby")
	read(standbyIs, 1, "it says so itself")
	inTime.Store(false)
	read(leaderSees, 0, "its storage answers too slowly, it counts no longer")
	read(standbyIs, 0, "and says so")
	require.NoError(t, second.CouldLead(), "though it could take over")
	inTime.Store(true)
	read(standbyIs, 1, "quick again")
	may.Store(false)
	read(leaderSees, 0, "held back, it counts no longer")
	read(standbyIs, 0, "and says so")
}
