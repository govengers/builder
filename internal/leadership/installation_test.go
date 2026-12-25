package leadership_test

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/internal/testdatabase"
)

// A founding whose commit answered with a warning is read back by the next look, and is still not
// known to be on a second instance (B160).
func TestAnUnreplicatedInstallationIsNotGivenOut(t *testing.T) {
	t.Parallel()
	url := testdatabase.NewRestartable(t).URL()
	test := administration(t, url)
	pool, err := database.NewPool(t.Context(), url, 2)
	require.NoError(t, err)
	defer pool.Close()
	require.NoError(t, database.Migrate(t.Context(), pool))
	unreplicated(t, test)
	ctx, cancel := context.WithTimeout(t.Context(), leaderEvent)
	defer cancel()
	type result struct {
		id  uuid.UUID
		err error
	}
	done := make(chan result, 1)
	go func() {
		id, err := leadership.Installation(ctx, &leadership.SettleOptions{DatabaseURL: url + replicating, Candidate: uuid.New(), Migrate: database.MigrateSession, Repository: repository.NewLeadershipRepository(), Emitter: &testapplication.Events{}})
		done <- result{id, err}
	}()
	require.Eventually(t, func() bool {
		var yes bool
		err := test.QueryRow(ctx, "select pg_cancel_backend(pid) from pg_stat_activity where wait_event='SyncRep' and query like '%INSERT INTO leadership%'").Scan(&yes)
		return err == nil && yes
	}, leaderEvent, 10*time.Millisecond)
	var got result
	select {
	case got = <-done:
	case <-time.After(absent): //nolint:forbidigo // that it is not given out has no event
		cancel()
		got = <-done
	}
	t.Logf("settled %s (%v)", got.id, got.err)
	require.Error(t, got.err)
}

// waitingLook picks the sessions of looks for the installation that wait for a lock.
const waitingLook = "datname=current_database() and application_name='builder-installation' and wait_event_type='Lock'"

// A look that does not answer is given up and tried again, as a dial is.
func TestALookForTheInstallationIsBounded(t *testing.T) {
	t.Parallel()
	url, _ := led(t)
	test := administration(t, url)
	transaction, err := test.Begin(t.Context())
	require.NoError(t, err)
	defer func() { _ = transaction.Rollback(context.WithoutCancel(t.Context())) }()
	_, err = transaction.Exec(t.Context(), "lock table leadership in access exclusive mode")
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), leaderEvent)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := leadership.Installation(ctx, &leadership.SettleOptions{DatabaseURL: url + replicating, Candidate: uuid.New(), Migrate: database.MigrateSession, Repository: repository.NewLeadershipRepository(), Emitter: &testapplication.Events{}})
		done <- err
	}()
	defer func() {
		cancel()
		require.Error(t, <-done, "given up with the test")
	}()
	admin := administration(t, url)
	var dur float64
	require.Eventually(t, func() bool {
		err := admin.QueryRow(ctx, "select extract(epoch from (clock_timestamp()-query_start))::float8 from pg_stat_activity where "+waitingLook).Scan(&dur)
		return err == nil && dur > 0
	}, leaderEvent, 10*time.Millisecond)
	// The first look is given up: its wait ends, while the lock is held on. How old it got is what
	// a busy host stretches, so the bound's length is asserted where it is set.
	require.Equal(t, 2*time.Second, leadership.DefaultTiming().LookBound)
	var first time.Time
	require.NoError(t, admin.QueryRow(ctx, "select query_start from pg_stat_activity where "+waitingLook+" limit 1").Scan(&first))
	require.Eventually(t, func() bool {
		var waits bool
		err := admin.QueryRow(ctx, "select exists (select from pg_stat_activity where "+waitingLook+" and query_start = $1)", first).Scan(&waits)
		return err == nil && !waits
	}, leaderEvent, 10*time.Millisecond, "an unbounded look waits as long as the lock is held")
}

// A database that takes a connection and never answers holds no try longer than a look's bound,
// and why the server goes on is said once, not at each try.
func TestAnUnansweredConnectIsGivenUpAndSaidOnce(t *testing.T) {
	t.Parallel()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	var accepted atomic.Int32
	var held sync.WaitGroup
	held.Go(func() {
		var open []net.Conn
		defer func() {
			for _, connection := range open {
				_ = connection.Close()
			}
		}()
		for {
			connection, err := listener.Accept()
			if err != nil {
				return
			}
			open = append(open, connection)
			accepted.Add(1)
		}
	})
	events := &testapplication.Events{}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		_, err := leadership.Installation(ctx, &leadership.SettleOptions{
			DatabaseURL: "postgres://builder@" + listener.Addr().String() + "/builder?sslmode=disable", Candidate: uuid.New(),
			Migrate: database.MigrateSession, Repository: repository.NewLeadershipRepository(), Emitter: events,
		})
		done <- err
	}()
	defer func() {
		cancel()
		require.Error(t, <-done, "given up with the test")
		require.NoError(t, listener.Close())
		held.Wait()
	}()

	require.Eventually(t, func() bool { return accepted.Load() >= 3 }, 15*time.Second, 10*time.Millisecond, "tried again")
	require.Len(t, events.Matching("name", "leadership.installation"), 1)
}

// The read behind a founding has a look's bound, not what the commit left of its own.
func TestTheReadBehindAFoundingIsBoundedAsALook(t *testing.T) {
	t.Parallel()
	url, _ := led(t)
	test := administration(t, url)
	other := administration(t, url)
	_, err := test.Exec(t.Context(), `DELETE FROM leadership;
 CREATE FUNCTION slow_found() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_advisory_xact_lock(7777); RETURN NEW; END $$;
 CREATE TRIGGER slow_found AFTER INSERT ON leadership FOR EACH ROW EXECUTE FUNCTION slow_found();
 SELECT pg_advisory_lock(7777)`)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	done := make(chan error, 1)
	go func() {
		_, err := leadership.Installation(ctx, &leadership.SettleOptions{DatabaseURL: url + replicating, Candidate: uuid.New(), Migrate: database.MigrateSession, Repository: repository.NewLeadershipRepository(), Emitter: &testapplication.Events{}})
		done <- err
	}()
	defer func() {
		cancel()
		require.Error(t, <-done, "given up with the test")
	}()
	wait := func(pattern string) {
		require.Eventually(t, func() bool {
			var yes bool
			err := test.QueryRow(ctx, `select exists(select 1 from pg_stat_activity where datname=current_database() and wait_event_type='Lock' and query like $1)`, pattern).Scan(&yes)
			return err == nil && yes
		}, 3*time.Second, 10*time.Millisecond, pattern)
	}
	wait("%INSERT INTO leadership%")
	transaction, err := other.Begin(ctx)
	require.NoError(t, err)
	locked := make(chan error, 1)
	go func() {
		_, err := transaction.Exec(ctx, "lock table leadership in access exclusive mode")
		locked <- err
	}()
	wait("lock table leadership%")
	_, err = test.Exec(ctx, "SELECT pg_advisory_unlock(7777)")
	require.NoError(t, err)
	require.NoError(t, <-locked)
	defer func() { _ = transaction.Rollback(context.WithoutCancel(t.Context())) }()
	wait("%SELECT installation_id%")
	<-time.After(3100 * time.Millisecond) //nolint:forbidigo // the age of a wait is what is measured
	var age float64
	require.NoError(t, test.QueryRow(ctx, `select coalesce(max(extract(epoch from (clock_timestamp()-query_start))::float8),0) from pg_stat_activity where datname=current_database() and application_name='builder-installation' and wait_event_type='Lock' and query like '%SELECT installation_id%'`).Scan(&age))
	require.Less(t, age, 2.1)
}
