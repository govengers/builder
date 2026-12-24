package leadership_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/leadership"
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
	timing.Stale = time.Second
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
