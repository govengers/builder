package leadership_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/testapplication"
)

// storage stands for a server's own disk: what MayLead answers, and the wake after a check.
type storage struct {
	failed atomic.Bool
	unfit  chan struct{}
}

func newStorage() *storage { return &storage{unfit: make(chan struct{})} }

// checked wakes the leader, which takes the value once it is through with the one before.
func (s *storage) checked(t *testing.T) {
	t.Helper()
	select {
	case s.unfit <- struct{}{}:
	case <-time.After(leaderEvent):
		t.Fatal("the leader takes no wake")
	}
}

// keepChecking wakes the leader until the test ends, as every check of a real storage does: a
// claim that finds no fresh report of the standby, delayed on a loaded host, is made again at the
// next check.
func (s *storage) keepChecking(t *testing.T) {
	t.Helper()
	done, ended := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(ended)
		for {
			select {
			case s.unfit <- struct{}{}:
			case <-done:
				return
			}
			select {
			case <-time.After(10 * time.Millisecond):
			case <-done:
				return
			}
		}
	}()
	t.Cleanup(func() {
		close(done)
		<-ended
	})
}

func (s *storage) guard(options *leadership.Options) {
	options.MayLead = func() bool { return !s.failed.Load() }
	options.Healthy = func() bool { return !s.failed.Load() }
	options.Checked = s.unfit
}

// A leader whose own storage fails hands over to a standby that is healthy, and only to one; the
// handover marks the row as a forced takeover does, so there is one in ten minutes at most.
func TestALeaderWithFailedStorageHandsOverToAHealthyStandbyOnly(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	installation := uuid.New()
	test := administration(t, url)
	disks := []*storage{newStorage(), newStorage(), newStorage()}
	first := lead(t, newStandbyWith(t, url, installation, quick(), disks[0].guard), nil)
	stays := func(leader *running, disk *storage, wakes int) {
		t.Helper()
		for range wakes + 1 { // the last one is taken only once the ones before were handled
			disk.checked(t)
		}
		state, _ := leader.State()
		require.Equal(t, leadership.StateLeading, state)
	}
	healthy := func(process string) {
		t.Helper()
		require.Eventually(t, func() bool {
			var ready bool
			err := test.QueryRow(t.Context(), "SELECT healthy AND state = 'standby' FROM server_processes WHERE process = $1", process).Scan(&ready)
			return err == nil && ready
		}, leaderEvent, 10*time.Millisecond)
	}

	stays(first, disks[0], 1) // its storage is well: nothing to do
	disks[0].failed.Store(true)
	stays(first, disks[0], 2) // nobody to hand over to
	require.Len(t, first.events.Matching("name", "leadership.handover"), 1, "it says so once")

	second := newStandbyWith(t, url, installation, quick(), disks[1].guard)
	disks[1].failed.Store(true)
	acquired := waiting(t, second)
	require.Eventually(t, func() bool {
		var rows int
		err := test.QueryRow(t.Context(), "SELECT count(*) FROM server_processes").Scan(&rows)
		return err == nil && rows == 2
	}, leaderEvent, 10*time.Millisecond)
	stays(first, disks[0], 2) // the standby's storage failed too

	disks[1].failed.Store(false)
	healthy(second.Process())
	disks[0].keepChecking(t)

	require.ErrorIs(t, testapplication.Receive(t, first.ended, leaderEvent, "the former leader's end"), leadership.ErrHandedOver)
	first.ended <- nil // for the cleanup
	require.NoError(t, <-acquired, "the standby has the lock while the former leader is still there")
	require.Equal(t, int64(2), second.Epoch())
	var marked string
	require.NoError(t, test.QueryRow(t.Context(), "SELECT forced_by FROM leadership").Scan(&marked))
	require.Equal(t, first.Process(), marked)
}

// The handover runs nothing of the application: an establishment that hangs on the failed disk,
// and a pause that never returns, keep the lock no longer than the check.
func TestAHandoverWaitsForNothingOfTheApplication(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	installation := uuid.New()
	disk := newStorage()
	left := make(chan struct{})
	first := newStandbyWith(t, url, installation, quick(), func(options *leadership.Options) {
		disk.guard(options)
		options.HandedOver = func() { close(left) }
	})
	require.NoError(t, first.Acquire(t.Context()))
	release := make(chan struct{})
	establishing := make(chan struct{})
	hanging := leadership.Hooks{
		Pause: func() { <-release },
		Establish: func(context.Context) error {
			close(establishing)
			<-release
			return errors.New("the disk answered at last")
		},
	}
	ctx, stop := context.WithCancel(t.Context())
	ended := make(chan error, 1)
	go func() { ended <- first.Run(ctx, hanging) }()
	t.Cleanup(func() {
		stop()
		first.Close()
	})
	<-establishing
	second := newStandby(t, url, installation, quick())
	acquired := waiting(t, second)
	test := administration(t, url)
	require.Eventually(t, func() bool {
		var rows int
		err := test.QueryRow(t.Context(), "SELECT count(*) FROM server_processes WHERE healthy AND state = 'standby' AND process = $1", second.Process()).Scan(&rows)
		return err == nil && rows > 0
	}, leaderEvent, 10*time.Millisecond)

	disk.failed.Store(true)
	disk.keepChecking(t)

	require.NoError(t, testapplication.Receive(t, acquired, leaderEvent, "the standby's lock"))
	testapplication.Receive(t, left, leaderEvent, "the word to end the process")
	close(release) // only now does the application come back
	require.ErrorIs(t, testapplication.Receive(t, ended, leaderEvent, "the former leader's end"), leadership.ErrHandedOver)
}

// A disk that is back by the time the leader could mark the handover keeps the leadership.
func TestAStorageThatIsBackBeforeTheClaimHandsNothingOver(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	installation := uuid.New()
	wake := make(chan struct{})
	var asked atomic.Int32
	var failing atomic.Bool
	first := lead(t, newStandbyWith(t, url, installation, quick(), func(options *leadership.Options) {
		options.Checked = wake
		options.MayLead = func() bool { return !failing.Load() || asked.Add(1) > 1 }
	}), nil)
	waiting(t, newStandby(t, url, installation, quick()))
	test := administration(t, url)
	require.Eventually(t, func() bool {
		var rows int
		err := test.QueryRow(t.Context(), "SELECT count(*) FROM server_processes WHERE healthy AND state = 'standby'").Scan(&rows)
		return err == nil && rows > 0
	}, leaderEvent, 10*time.Millisecond)

	failing.Store(true)
	wake <- struct{}{}
	wake <- struct{}{} // taken once the one before was handled

	var marked bool
	require.NoError(t, test.QueryRow(t.Context(), "SELECT forced_at IS NOT NULL FROM leadership").Scan(&marked))
	require.False(t, marked)
	state, _ := first.State()
	require.Equal(t, leadership.StateLeading, state)
}

// Each of the claim's conditions keeps the leader where it is; the cooldown is what keeps two
// servers from taking turns.
func TestAHandoverIsClaimedOnlyForAStandbyThatIsThere(t *testing.T) {
	t.Parallel()
	const mine, other = "00000000000000aa", "00000000000000bb"
	prefix := leadership.SessionPrefix(uuid.New())
	for name, scene := range map[string]struct {
		marked, age  string
		state        string
		healthy      bool
		disconnected bool
		claimed      bool
	}{
		"a healthy standby":             {age: "0 seconds", state: "standby", healthy: true, claimed: true},
		"a mark within the cooldown":    {marked: "1 minute", age: "0 seconds", state: "standby", healthy: true},
		"a mark older than it":          {marked: "11 minutes", age: "0 seconds", state: "standby", healthy: true, claimed: true},
		"a report too old":              {age: "1 minute", state: "standby", healthy: true},
		"a server that is no standby":   {age: "0 seconds", state: "paused", healthy: true},
		"a standby that is not healthy": {age: "0 seconds", state: "standby"},
		"a standby that has gone":       {age: "0 seconds", state: "standby", healthy: true, disconnected: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			url := postgres.Database(t)
			lead(t, newCandidate(t, url, uuid.New(), ""), nil).stop() // the schema and the row
			test := administration(t, url)
			_, err := test.Exec(t.Context(), `UPDATE leadership SET epoch = 7, process = $1,
				forced_at = clock_timestamp() - nullif($2, '')::interval`, mine, scene.marked)
			require.NoError(t, err)
			_, err = test.Exec(t.Context(), `INSERT INTO server_processes (process, release, schema_version, state, healthy, seen_at)
				VALUES ($1, 'test', 1, $2, $3, clock_timestamp() - $4::interval)`, other, scene.state, scene.healthy, scene.age)
			require.NoError(t, err)
			if !scene.disconnected {
				configuration, err := pgx.ParseConfig(url)
				require.NoError(t, err)
				configuration.RuntimeParams["application_name"] = prefix + other + ":k"
				session, err := pgx.ConnectConfig(t.Context(), configuration)
				require.NoError(t, err)
				t.Cleanup(func() { _ = session.Close(context.WithoutCancel(t.Context())) })
			}

			won, err := repository.NewLeadershipRepository().ClaimHandover(t.Context(), test, 7, mine,
				repository.Standbys{SessionPrefix: prefix, Cooldown: 10 * time.Minute, Fresh: 12 * time.Second})

			require.NoError(t, err)
			require.Equal(t, scene.claimed, won)
		})
	}
}

// A candidate whose own storage is slow lets the lock be for a while, so that a quick one is
// first; with no quick one it leads all the same.
func TestACandidateWithSlowStorageLetsOthersGoFirst(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	installation := uuid.New()
	timing := quick()
	timing.Precedence = time.Second
	first := lead(t, newStandby(t, url, installation, timing), nil)
	slow := newStandbyWith(t, url, installation, timing, func(options *leadership.Options) { options.Healthy = func() bool { return false } })
	acquired := waiting(t, slow)
	test := administration(t, url)
	require.Eventually(t, func() bool {
		var rows int
		err := test.QueryRow(t.Context(), "SELECT count(*) FROM server_processes").Scan(&rows)
		return err == nil && rows == 2
	}, leaderEvent, 10*time.Millisecond)

	released := time.Now()
	first.stop()

	require.NoError(t, testapplication.Receive(t, acquired, leaderEvent, "the slow one leads, alone as it is"))
	require.GreaterOrEqual(t, time.Since(released), timing.Precedence)
}

// Without standbys nothing times a takeover: the series are not there.
func TestAServerWithoutStandbysTimesNoTakeover(t *testing.T) {
	t.Parallel()
	server := lead(t, newCandidate(t, postgres.Database(t), uuid.New(), ""), nil)

	count, err := testutil.GatherAndCount(server.registry, "builder_takeover_seconds")

	require.NoError(t, err)
	require.Zero(t, count)
}

// Telling of the handover holds nothing up: an emitter that never returns, as on a failed disk,
// keeps neither the lock nor the word to end the process.
func TestAHandoverWaitsForNoEvent(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	installation := uuid.New()
	disk := newStorage()
	left, stuck := make(chan struct{}), make(chan struct{})
	first := newStandbyWith(t, url, installation, quick(), func(options *leadership.Options) {
		disk.guard(options)
		options.HandedOver = func() { close(left) }
	})
	first.events.OnEmit(func(fields map[string]any) {
		// only of the handover itself: a claim that finds no standby says so too, and goes on
		leadershipFields, _ := fields["leadership"].(map[string]any)
		if fields["name"] == "leadership.handover" && leadershipFields["handed_over"] == true {
			<-stuck
		}
	})
	leader := lead(t, first, nil)
	t.Cleanup(func() { close(stuck) })
	second := newStandby(t, url, installation, quick())
	acquired := waiting(t, second)
	test := administration(t, url)
	require.Eventually(t, func() bool {
		var rows int
		err := test.QueryRow(t.Context(), "SELECT count(*) FROM server_processes WHERE healthy AND state = 'standby' AND process = $1", second.Process()).Scan(&rows)
		return err == nil && rows == 1
	}, leaderEvent, 10*time.Millisecond)

	disk.failed.Store(true)
	disk.keepChecking(t)

	require.NoError(t, testapplication.Receive(t, acquired, leaderEvent, "the standby's lock"))
	testapplication.Receive(t, left, leaderEvent, "the word to end the process")
	require.ErrorIs(t, testapplication.Receive(t, leader.ended, leaderEvent, "the former leader's end"), leadership.ErrHandedOver)
	leader.ended <- nil // for the cleanup
}

// A claim that was won is final, also when a pause takes the ownership before the guard has let go
// of the lock: the server does not resume, its lock goes, and its process is told to end, once.
func TestAPauseThatComesBetweenTheClaimAndTheReleaseResumesNothing(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	installation := uuid.New()
	disk := newStorage()
	var told atomic.Int32
	first := newStandbyWith(t, url, installation, quick(), func(options *leadership.Options) {
		disk.guard(options)
		options.HandedOver = func() { told.Add(1) }
	})
	require.NoError(t, first.Acquire(t.Context()))
	establishing, failing, paused := make(chan struct{}, 2), make(chan struct{}), make(chan struct{}, 2)
	ctx, stop := context.WithCancel(t.Context())
	ended := make(chan error, 1)
	go func() {
		ended <- first.Run(ctx, leadership.Hooks{
			Pause: func() { paused <- struct{}{} },
			Establish: func(context.Context) error {
				establishing <- struct{}{}
				<-failing
				return errors.New("the establishment failed")
			},
		})
	}()
	t.Cleanup(func() {
		stop()
		first.Close()
	})
	<-establishing
	second := newStandby(t, url, installation, quick())
	acquired := waiting(t, second)
	test := administration(t, url)
	require.Eventually(t, func() bool {
		var rows int
		err := test.QueryRow(t.Context(), "SELECT count(*) FROM server_processes WHERE healthy AND state = 'standby' AND process = $1", second.Process()).Scan(&rows)
		return err == nil && rows == 1
	}, leaderEvent, 10*time.Millisecond)
	// the claim waits for the row, so the pause comes while it is under way
	holder := administration(t, url)
	held, err := holder.Begin(t.Context())
	require.NoError(t, err)
	_, err = held.Exec(t.Context(), "SELECT 1 FROM leadership FOR UPDATE")
	require.NoError(t, err)
	disk.failed.Store(true)
	disk.keepChecking(t)
	require.Eventually(t, func() bool {
		var waits int
		err := test.QueryRow(t.Context(), `SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock' AND query LIKE '%forced_by%'`).Scan(&waits)
		return err == nil && waits == 1
	}, leaderEvent, 10*time.Millisecond, "the claim is under way")

	close(failing)
	testapplication.Receive(t, paused, leaderEvent, "the pause")
	time.Sleep(200 * time.Millisecond) //nolint:forbidigo // the pause takes the ownership right after its hook
	require.NoError(t, held.Commit(t.Context()))

	require.ErrorIs(t, testapplication.Receive(t, ended, leaderEvent, "the former leader's end"), leadership.ErrHandedOver)
	require.NoError(t, testapplication.Receive(t, acquired, leaderEvent, "the standby's lock"))
	require.Equal(t, int64(2), second.Epoch())
	require.Equal(t, int32(1), told.Load())
	require.Empty(t, establishing, "it never established again")
	require.Equal(t, "pause", first.events.Await(t, "name", "leadership.handover")["leadership"].(map[string]any)["released_by"])
}

// A candidate with slow storage counts its wait anew once it stopped asking: what it saw before
// says nothing of the lock now.
func TestASlowCandidateThatStoppedAskingWaitsAnew(t *testing.T) {
	t.Parallel()
	for name, stop := range map[string]func(t *testing.T, held *atomic.Bool, test *pgx.Conn, session string){
		"held back": func(_ *testing.T, held *atomic.Bool, _ *pgx.Conn, _ string) { held.Store(true) },
		"its session ended": func(t *testing.T, _ *atomic.Bool, test *pgx.Conn, session string) {
			_, err := test.Exec(t.Context(), "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = $1", session)
			require.NoError(t, err)
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			url := postgres.Database(t)
			installation := uuid.New()
			lead(t, newCandidate(t, url, installation, ""), nil).stop() // the schema and the row
			timing := quick()
			timing.Precedence, timing.Retry = 2*time.Second, 400*time.Millisecond
			var held atomic.Bool
			slow := newStandbyWith(t, url, installation, timing, func(options *leadership.Options) {
				options.Healthy = func() bool { return false }
				options.MayLead = func() bool { return !held.Load() }
			})
			started := time.Now()
			acquired := waiting(t, slow)
			test := administration(t, url)
			time.Sleep(timing.Precedence / 2) //nolint:forbidigo // it has seen the lock free for a while

			stop(t, &held, test, slow.ApplicationName()+":k")
			time.Sleep(timing.Poll * 2) //nolint:forbidigo // it notices with its next question
			held.Store(false)

			require.NoError(t, testapplication.Receive(t, acquired, leaderEvent, "the slow one's lock"))
			require.GreaterOrEqual(t, time.Since(started), timing.Precedence*3/2, "anew: half of it had passed before, and all of it follows")
		})
	}
}
