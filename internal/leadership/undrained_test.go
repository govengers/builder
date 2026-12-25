package leadership_test

import (
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/internal/testdatabase"
)

// wedged is a session of the leader's pool that nothing ends, as one stuck in the database's
// storage: its backend, a child of the test's own database, is stopped until resume.
type wedged struct {
	connection *pgx.Conn
	resume     func()
}

func wedge(t *testing.T, leader *candidate) wedged {
	t.Helper()
	acquired, err := newPool(t, leader).Acquire(t.Context())
	require.NoError(t, err)
	var backend int
	require.NoError(t, acquired.QueryRow(t.Context(), "SELECT pg_backend_pid()").Scan(&backend))
	connection := acquired.Conn()
	acquired.Release()
	require.NoError(t, syscall.Kill(backend, syscall.SIGSTOP))
	resume := func() { _ = syscall.Kill(backend, syscall.SIGCONT) } // gone once it was ended
	t.Cleanup(resume)
	return wedged{connection: connection, resume: resume}
}

// undrained is a leader with a database of its own and a session nothing ends, and a standby that
// waits; still is how long the leader keeps its lock, patience how long the standby waits to end it.
type undrained struct {
	former, standby *candidate
	leading         *running
	acquired        <-chan error
	test            *pgx.Conn
	lock            int32
	stuck           wedged
}

func newUndrained(t *testing.T, still, patience time.Duration) *undrained {
	t.Helper()
	url, installation := testdatabase.NewRestartable(t).URL(), uuid.New()
	timing := quick()
	timing.Still = still
	leading := lead(t, newStandbyWith(t, url, installation, timing, soon), nil)
	successors := quick()
	successors.Still, successors.StillUnconfirmed, successors.StillUnraised = patience, time.Hour, time.Hour
	standby := newStandby(t, url, installation, successors)
	test := administration(t, url)
	acquired := waiting(t, standby)
	awaitLockSession(t, test, standby, func(pid int32) bool { return pid != 0 }, "it asks")
	created := &undrained{former: leading.candidate, standby: standby, leading: leading, acquired: acquired, test: test}
	created.lock = lockSessionOf(t, test, leading.candidate)
	created.stuck = wedge(t, leading.candidate)
	leading.Lost(created.stuck.connection)
	testapplication.Receive(t, leading.paused, leaderEvent, "the pause")
	return created
}

// attempts waits for count attempts to resume.
func attempts(t *testing.T, server *candidate, count int) {
	t.Helper()
	require.Eventually(t, func() bool { return len(server.events.Matching("name", "leadership.resume")) >= count },
		leaderEvent, 10*time.Millisecond, "%d attempts", count)
}

// deposed waits for the former leader's Run to end with ErrDeposed, and leaves its cleanup what it
// waits for.
func deposed(t *testing.T, leading *running) {
	t.Helper()
	require.ErrorIs(t, testapplication.Receive(t, leading.ended, leaderEvent, "the former leader's end"), leadership.ErrDeposed)
	leading.ended <- nil
}

// A leader whose drain only left a stuck session keeps its lock, and leads on once that session
// ends: a standby, which waits, never had it.
func TestAPausedLeaderKeepsItsLockWhileASessionDoesNotEnd(t *testing.T) {
	t.Parallel()
	one := newUndrained(t, time.Hour, time.Hour)
	attempts(t, one.former, 1)
	require.Equal(t, one.lock, lockSessionOf(t, one.test, one.former), "kept after the first try")
	require.Contains(t, one.former.events.Matching("name", "leadership.resume")[0]["leadership"], "lock_still_kept")
	require.True(t, holdsTheLock(t, one.test, one.lock))

	one.stuck.resume()

	awaitState(t, one.former, leadership.StateLeading)
	require.Equal(t, one.lock, lockSessionOf(t, one.test, one.former))
	require.Equal(t, int64(1), one.former.Epoch())
	require.Equal(t, int64(1), epochOf(t, one.test))
	require.Empty(t, one.acquired)
}

// The first try that fails from half of Still after the pause on gives the lock up by itself; until
// then the leader has written nothing and admits nothing.
func TestAPausedLeaderGivesItsLockUpByItself(t *testing.T) {
	t.Parallel()
	const still = 14 * time.Second
	one := newUndrained(t, still, time.Hour)
	paused := time.Now()
	// confirmed_at is empty from a successor's raise until its first confirmation
	row := func() (epoch int64, confirmed *time.Time) {
		require.NoError(t, one.test.QueryRow(t.Context(), "SELECT epoch, confirmed_at FROM leadership").Scan(&epoch, &confirmed))
		return epoch, confirmed
	}
	// a confirmation sent just before the pause has ended once the first try has
	attempts(t, one.former, 1)
	before, confirmed := row()
	require.NotNil(t, confirmed, "the leader confirmed before its pause")
	pool := newPool(t, one.former)

	for {
		epoch, moment := row()
		if !holdsTheLock(t, one.test, one.lock) {
			break
		}
		require.Equal(t, before, epoch)
		require.Equal(t, confirmed, moment)
		require.Zero(t, one.former.Period())
		_, err := pool.Exec(t.Context(), "SELECT 1")
		require.ErrorIs(t, err, leadership.ErrNotLeading)
		require.Less(t, time.Since(paused), leaderEvent, "the lock is never given up")
		time.Sleep(100 * time.Millisecond) //nolint:forbidigo // sampling what stays as it is
	}
	require.Greater(t, time.Since(paused), still/2-time.Second, "not before its time")
	require.Less(t, time.Since(paused), still/2+20*time.Second, "at most one try later")
	awaitLockSession(t, one.test, one.standby, func(pid int32) bool { return pid != 0 && holdsTheLock(t, one.test, pid) }, "the standby has the lock")
	one.stuck.resume()

	require.NoError(t, testapplication.Receive(t, one.acquired, leaderEvent, "the standby leads"))
	require.Greater(t, one.standby.Epoch(), before)
	deposed(t, one.leading)
}

// With the same Still on both sides, as deployed, the lock is given up before the standby would
// force it.
func TestAPausedLeaderGivesItsLockUpBeforeAStandbyForcesIt(t *testing.T) {
	t.Parallel()
	const still = 20 * time.Second
	one := newUndrained(t, still, still)

	awaitLockSession(t, one.test, one.standby, func(pid int32) bool { return pid != 0 && holdsTheLock(t, one.test, pid) }, "the standby has the lock")

	require.Empty(t, one.standby.events.Matching("name", "leadership.force"), "given up, not taken")
	one.stuck.resume()
	require.NoError(t, testapplication.Receive(t, one.acquired, leaderEvent, "the standby leads"))
	deposed(t, one.leading)
}

// A standby's own patience still ends a kept lock session.
func TestAStandbyEndsAKeptLockSession(t *testing.T) {
	t.Parallel()
	one := newUndrained(t, time.Hour, 3*time.Second)

	require.Eventually(t, func() bool { return len(one.standby.events.Matching("name", "leadership.force")) == 1 },
		leaderEvent, 10*time.Millisecond, "the standby ends the leader")
	awaitLockSession(t, one.test, one.standby, func(pid int32) bool { return pid != 0 && holdsTheLock(t, one.test, pid) }, "the standby has the lock")
	one.stuck.resume()

	require.NoError(t, testapplication.Receive(t, one.acquired, leaderEvent, "the standby leads"))
	deposed(t, one.leading)
}

// A kept lock session of an instance the database is no more is closed by the next committed
// report, and the leader leads on the new instance.
func TestAKeptLockSessionIsGivenUpOnAnotherInstance(t *testing.T) {
	t.Parallel()
	two := newInstances(t)
	leading := lead(t, newStandbyWith(t, two.relay.url, two.installation, still(), soon), nil)
	two.replicate(t)
	stuck := wedge(t, leading.candidate)
	leading.Lost(stuck.connection)
	testapplication.Receive(t, leading.paused, leaderEvent, "the pause")
	attempts(t, leading.candidate, 1)
	require.NotZero(t, lockSessionOf(t, two.first, leading.candidate), "kept")

	two.relay.toSecond()
	endReporting(t, two.first, leading.candidate)

	awaitState(t, leading.candidate, leadership.StateLeading)
	require.NotZero(t, lockSessionOf(t, two.second, leading.candidate))
	require.Equal(t, int64(2), leading.Epoch())
}

// Without standbys nobody waits for the lock: a failed try closes it, as any failure does.
func TestAPausedLeaderWithoutStandbysClosesItsLock(t *testing.T) {
	t.Parallel()
	url, installation := testdatabase.NewRestartable(t).URL(), uuid.New()
	leading := lead(t, newCandidateWith(t, url, installation, soon), nil)
	stuck := wedge(t, leading.candidate)
	leading.Lost(stuck.connection)
	testapplication.Receive(t, leading.paused, leaderEvent, "the pause")

	attempts(t, leading.candidate, 2)

	events := leading.events.Matching("name", "leadership.resume")
	require.NotContains(t, events[0]["leadership"], "lock_still_kept")
	require.Equal(t, false, events[1]["leadership"].(map[string]any)["lock_kept"])
	stuck.resume()
	awaitState(t, leading.candidate, leadership.StateLeading)
}
