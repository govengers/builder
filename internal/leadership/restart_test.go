package leadership_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/internal/testdatabase"
	"github.com/govengers/builder/internal/testwait"
)

// A restart of the database can be over before a standby dials it. Its lost sessions tell of the
// outage, so the former leader, which does not even try here, is left first.
func TestAStandbyLeavesTheFormerLeaderFirstAfterAShortRestart(t *testing.T) {
	t.Parallel()
	database := testdatabase.NewRestartable(t)
	installation := uuid.New()
	lead(t, newStandby(t, database.URL(), installation, quick()), nil) // nothing lets it resume
	timing := quick()
	timing.Precedence = time.Hour
	// Pauses longer than the restart, so that no dial of this standby falls into it, and no report
	// of its own that could name the new instance while it still holds its session.
	timing.Retry, timing.Report = 4*time.Second, time.Minute
	standby := newStandby(t, database.URL(), installation, timing)
	acquired := waiting(t, standby)
	test := administration(t, database.URL())
	awaitLockSession(t, test, standby, func(pid int32) bool { return pid != 0 }, "it queues")

	database.Stop(t)
	database.Start(t)

	test = administration(t, database.URL())
	// longer than the two pauses of a standby whose lock and report sessions both ended
	testwait.Never(t, func() bool { return len(acquired) > 0 || lockSessionOf(t, test, standby) != 0 }, 3*timing.Retry, 100*time.Millisecond, "the standby asks again")
	require.Equal(t, int64(1), epochOf(t, test))
}

// A leader that is gone together with its database: a standby leads after the precedence, which it
// waits once.
func TestAStandbyLeadsAfterTheLeaderWasLostWithItsDatabase(t *testing.T) {
	t.Parallel()
	database := testdatabase.NewRestartable(t)
	installation := uuid.New()
	former := lead(t, newStandby(t, database.URL(), installation, quick()), nil)
	timing := quick()
	timing.Precedence = 5 * time.Second
	standby := newStandby(t, database.URL(), installation, timing)
	acquired := waiting(t, standby)
	test := administration(t, database.URL())
	awaitLockSession(t, test, standby, func(pid int32) bool { return pid != 0 }, "it queues")

	database.Stop(t)
	former.stop()
	database.Start(t)
	back := time.Now()

	require.NoError(t, testapplication.Receive(t, acquired, leaderEvent, "the standby's lock"))
	took := time.Since(back)
	// the database answers a little before Start says so
	require.Greater(t, took, timing.Precedence-time.Second, "after the former leader's precedence")
	require.Less(t, took, 2*timing.Precedence, "and waited it once")
	require.Equal(t, int64(2), standby.Epoch())
}
