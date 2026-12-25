package leadership_test

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/testapplication"
)

// A standby could take over only while it reaches the database, the schema is none of a newer
// release and nothing else holds it back (B164). Asking does not disturb the one that waits.
func TestAStandbyCouldLeadOnlyWhileItCouldTakeOver(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	installation := uuid.New()
	lead(t, newCandidate(t, url, installation, ""), nil)
	test := administration(t, url)
	timing := quick()
	// longer than a busy host stands still, else staleness answers where the test asks for a reason
	timing.Stale = 10 * time.Second
	var held atomic.Bool
	calls := 0 // only the leadership's own goroutine asks: the race detector holds it to that
	standby := newStandbyWith(t, url, installation, timing, func(options *leadership.Options) {
		options.MayLead = func() bool {
			calls++
			return !held.Load()
		}
	})
	require.Error(t, standby.CouldLead(), "before it has reached the database")
	ctx, stop := context.WithCancel(t.Context())
	ended := make(chan error, 1)
	go func() { ended <- standby.Acquire(ctx) }()
	probing, probed := context.WithCancel(t.Context())
	var probes sync.WaitGroup
	probes.Go(func() {
		for probing.Err() == nil {
			_ = standby.CouldLead()
			time.Sleep(time.Millisecond) //nolint:forbidigo // a probe's pace
		}
	})
	defer func() {
		probed()
		probes.Wait()
		stop()
		require.Error(t, testapplication.Receive(t, ended, leaderEvent, "the standby's end"))
	}()
	could := func() bool { return standby.CouldLead() == nil }
	not := func() bool { return standby.CouldLead() != nil }
	require.Eventually(t, could, leaderEvent, 10*time.Millisecond)

	held.Store(true)
	require.Eventually(t, not, leaderEvent, 10*time.Millisecond, "held back")
	require.Eventually(t, func() bool {
		err := standby.CouldLead()
		return err != nil && strings.Contains(err.Error(), "may not lead")
	}, leaderEvent, 10*time.Millisecond, "and it says why")
	held.Store(false)
	require.Eventually(t, could, leaderEvent, 10*time.Millisecond)

	_, err := test.Exec(t.Context(), "INSERT INTO goose_db_version (version_id, is_applied) VALUES (999999, true)")
	require.NoError(t, err)
	require.Eventually(t, not, leaderEvent, 10*time.Millisecond)
	require.ErrorIs(t, standby.CouldLead(), database.ErrSchemaNewer)
	_, err = test.Exec(t.Context(), "DELETE FROM goose_db_version WHERE version_id = 999999")
	require.NoError(t, err)
	require.Eventually(t, could, leaderEvent, 10*time.Millisecond)

	// a schema check that fails leaves nothing known, so it takes the last answer back
	_, err = test.Exec(t.Context(), "ALTER TABLE goose_db_version RENAME COLUMN is_applied TO was_applied")
	require.NoError(t, err)
	require.Eventually(t, not, leaderEvent, 10*time.Millisecond, "unchecked")
	_, err = test.Exec(t.Context(), "ALTER TABLE goose_db_version RENAME COLUMN was_applied TO is_applied")
	require.NoError(t, err)
	require.Eventually(t, could, leaderEvent, 10*time.Millisecond)

	// the database is away for this server: its reports wait on the table's lock
	transaction, err := test.Begin(t.Context())
	require.NoError(t, err)
	defer func() { _ = transaction.Rollback(context.WithoutCancel(t.Context())) }()
	_, err = transaction.Exec(t.Context(), "LOCK TABLE server_processes IN ACCESS EXCLUSIVE MODE")
	require.NoError(t, err)
	require.Eventually(t, not, leaderEvent, 10*time.Millisecond)
	require.NoError(t, transaction.Rollback(t.Context()))
	require.Eventually(t, could, leaderEvent, 10*time.Millisecond)
}

// A server that waits without a lock session asks for nothing and ends no frozen leader, so it
// could not take over, however well its reports go (B164).
func TestAStandbyWithoutALockSessionIsNotWarm(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	installation := uuid.New()
	lead(t, newCandidate(t, url, installation, ""), nil)
	standby := newStandby(t, url, installation, quick())
	waiting(t, standby)
	could := func() bool { return standby.CouldLead() == nil }
	require.Eventually(t, could, leaderEvent, 10*time.Millisecond)

	// From outside the database, which takes no new session and keeps the open ones.
	configuration, err := pgx.ParseConfig(url)
	require.NoError(t, err)
	name := pgx.Identifier{configuration.Database}.Sanitize()
	configuration.Database = "postgres"
	outside, err := pgx.ConnectConfig(t.Context(), configuration)
	require.NoError(t, err)
	t.Cleanup(func() { _ = outside.Close(context.WithoutCancel(t.Context())) })
	allow := func(allowed string) {
		_, err := outside.Exec(context.WithoutCancel(t.Context()), "ALTER DATABASE "+name+" ALLOW_CONNECTIONS "+allowed)
		require.NoError(t, err)
	}
	allow("false")
	t.Cleanup(func() { allow("true") })
	var lockSession int32
	require.NoError(t, outside.QueryRow(t.Context(), "SELECT pid FROM pg_stat_activity WHERE application_name = $1",
		standby.ApplicationName()+":k").Scan(&lockSession))
	terminate(t, outside, lockSession)

	require.Eventually(t, func() bool { return !could() }, leaderEvent, 10*time.Millisecond, "no lock session")
	allow("true")
	require.Eventually(t, could, leaderEvent, 10*time.Millisecond)
}

// A leader whose reports fail says of no standby that it is warm once its last count is old (B164).
func TestTheCountOfWarmStandbysExpiresWithItsLastLook(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	id := uuid.New()
	timing := quick()
	timing.Stale = 5 * time.Second // the row written below counts for this long
	first := lead(t, newStandby(t, url, id, timing), nil)
	test := administration(t, url)
	metric := func() float64 {
		families, err := first.registry.Gather()
		if err != nil {
			return -1
		}
		for _, family := range families {
			if family.GetName() == "builder_leadership_warm_standbys" {
				return family.GetMetric()[0].GetGauge().GetValue()
			}
		}
		return -1
	}
	_, err := test.Exec(t.Context(), "INSERT INTO server_processes(process,release,schema_version,state,healthy,seen_at) values ('other','test',1,'standby',true,clock_timestamp())")
	require.NoError(t, err)
	require.Eventually(t, func() bool { return metric() == 1 }, leaderEvent, 10*time.Millisecond)
	_, err = test.Exec(t.Context(), "create function refuse_reports() returns trigger language plpgsql as $$ begin raise exception 'cannot report'; end $$; create trigger refuse_reports before insert or update on server_processes for each row execute function refuse_reports()")
	require.NoError(t, err)
	require.Eventually(t, func() bool { return metric() == 0 }, leaderEvent, 10*time.Millisecond)
	require.NoError(t, first.Available())
	count, err := repository.NewLeadershipRepository().WarmStandbys(t.Context(), test, first.Process(), timing.Stale)
	require.NoError(t, err)
	require.Zero(t, count)
}

// The count expires when it is collected, whether a report ever returns or not.
func TestTheCountOfWarmStandbysExpiresWhileAReportHangs(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	timing := quick()
	timing.Stale = 5 * time.Second // the row written below counts for this long
	first := lead(t, newStandby(t, url, uuid.New(), timing), nil)
	test := administration(t, url)
	metric := func() float64 {
		families, err := first.registry.Gather()
		if err != nil {
			return -1
		}
		for _, family := range families {
			if family.GetName() == "builder_leadership_warm_standbys" {
				return family.GetMetric()[0].GetGauge().GetValue()
			}
		}
		return -1
	}
	_, err := test.Exec(t.Context(), "INSERT INTO server_processes(process,release,schema_version,state,healthy,seen_at) values ('other','test',1,'standby',true,clock_timestamp())")
	require.NoError(t, err)
	require.Eventually(t, func() bool { return metric() == 1 }, leaderEvent, 10*time.Millisecond)
	transaction, err := test.Begin(t.Context())
	require.NoError(t, err)
	defer func() { _ = transaction.Rollback(context.WithoutCancel(t.Context())) }()
	_, err = transaction.Exec(t.Context(), "LOCK TABLE server_processes IN ACCESS EXCLUSIVE MODE")
	require.NoError(t, err)
	require.Eventually(t, func() bool { return metric() == 0 }, leaderEvent, 10*time.Millisecond)
	require.NoError(t, first.Available())
}
