package leadership_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/internal/testdatabase"
)

// replicating makes a session of the tests' cluster, which commits without waiting, one a leader
// with standbys may use.
const replicating = "&synchronous_commit=on"

// quick is a timing short enough for tests; each test lengthens what it must not reach.
func quick() leadership.Timing {
	timing := leadership.DefaultTiming()
	timing.Confirm, timing.Report, timing.Look = 100*time.Millisecond, 100*time.Millisecond, 100*time.Millisecond
	timing.Retry, timing.Precedence = 200*time.Millisecond, 100*time.Millisecond
	return timing
}

func newStandby(t *testing.T, url string, installation uuid.UUID, timing leadership.Timing) *candidate {
	t.Helper()
	return newStandbyWith(t, url, installation, timing, func(*leadership.Options) {})
}

// newStandbyWith is newStandby whose options adjust changes.
func newStandbyWith(t *testing.T, url string, installation uuid.UUID, timing leadership.Timing, adjust func(options *leadership.Options)) *candidate {
	t.Helper()
	url += replicating
	created := &candidate{url: url, resumes: make(resumes), registry: prometheus.NewRegistry(), events: &testapplication.Events{}}
	metrics, err := leadership.NewMetrics(created.registry, "builder")
	require.NoError(t, err)
	options := &leadership.Options{
		Standbys: true, Release: "test", Address: "server.example.com:8080", Timing: &timing,
		DatabaseURL: url, Installation: installation, Migrate: database.MigrateSession,
		Repository: repository.NewLeadershipRepository(), Emitter: created.events, Metrics: metrics, Wait: created.resumes.wait,
	}
	adjust(options)
	created.Leader, err = leadership.New(options)
	require.NoError(t, err)
	return created
}

// waiting is a standby's Acquire under way.
func waiting(t *testing.T, standby *candidate) <-chan error {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	acquired := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		acquired <- standby.Acquire(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
		standby.Close()
	})
	return acquired
}

func epochOf(t *testing.T, connection *pgx.Conn) int64 {
	t.Helper()
	var epoch int64
	require.NoError(t, connection.QueryRow(t.Context(), "SELECT epoch FROM leadership").Scan(&epoch))
	return epoch
}

func TestAStandbyLeadsOnceTheLeaderIsGoneAndItsLeaderIsConfirmed(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	installation := uuid.New()
	first := lead(t, newStandby(t, url, installation, quick()), nil)
	test := administration(t, url)
	var process string
	var confirmed bool
	require.NoError(t, test.QueryRow(t.Context(), "SELECT process, confirmed_at IS NOT NULL FROM leadership").Scan(&process, &confirmed))
	require.True(t, confirmed, "it leads only after a confirmation")
	require.Equal(t, leadership.SessionPrefix(installation)+process, first.ApplicationName())

	second := newStandby(t, url, installation, quick())
	acquired := waiting(t, second)
	require.Eventually(t, func() bool {
		var rows int
		err := test.QueryRow(t.Context(), "SELECT count(*) FROM server_processes").Scan(&rows)
		return err == nil && rows == 2
	}, leaderEvent, 10*time.Millisecond, "each reports itself")
	var address string
	var schema int64
	require.NoError(t, test.QueryRow(t.Context(), "SELECT address, schema_version FROM server_processes WHERE process = $1", first.Process()).Scan(&address, &schema))
	require.Equal(t, "server.example.com:8080", address)
	newest, err := database.NewestMigration()
	require.NoError(t, err)
	require.Equal(t, newest, schema)

	first.stop()
	require.NoError(t, testapplication.Receive(t, acquired, leaderEvent, "the standby's acquisition"))
	require.Equal(t, int64(2), second.Epoch())
}

func TestTheDrainSparesLockAndReportSessionsAndNothingElse(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	installation := uuid.New()
	prefix := leadership.SessionPrefix(installation) + "00000000000000aa"
	open := func(name string) *pgx.Conn {
		configuration, err := pgx.ParseConfig(url)
		require.NoError(t, err)
		configuration.RuntimeParams["application_name"] = name
		connection, err := pgx.ConnectConfig(t.Context(), configuration)
		require.NoError(t, err)
		t.Cleanup(func() { _ = connection.Close(context.WithoutCancel(t.Context())) })
		return connection
	}
	spared := []*pgx.Conn{open(prefix + ":k"), open(prefix + ":r")}
	ended := []*pgx.Conn{open(prefix), open(prefix + ":x"), open(prefix + "k")}

	leader := newStandby(t, url, installation, quick())
	require.NoError(t, leader.Acquire(t.Context()))
	t.Cleanup(leader.Close)
	for _, connection := range spared {
		require.NoError(t, connection.Ping(t.Context()))
	}
	for _, connection := range ended {
		require.Error(t, connection.Ping(t.Context()), connection.Config().RuntimeParams["application_name"])
	}
}

// A leader another one replaced finds it at its next confirmation and exits without a write.
func TestALeaderWhoseConfirmationFindsAnotherExits(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	timing := quick()
	timing.Unconfirmed = time.Hour // it is the confirmation that finds it, not a lapse
	leader := lead(t, newStandby(t, url, uuid.New(), timing), nil)
	test := administration(t, url)
	_, err := test.Exec(t.Context(), "UPDATE leadership SET epoch = epoch + 1, process = 'ffffffffffffffff'")
	require.NoError(t, err)
	testapplication.Receive(t, leader.paused, leaderEvent, "the pause")
	testapplication.Send(t, leader.resumes, struct{}{}, leaderEvent, "leader.resumes")
	require.ErrorIs(t, testapplication.Receive(t, leader.ended, leaderEvent, "the leader's end"), leadership.ErrDeposed)
	testapplication.Send(t, leader.ended, nil, leaderEvent, "leader.ended") // for the cleanup
	require.Empty(t, leader.resumed)
}

func TestALeaderThatCannotConfirmPausesAndLeadsAgainOnceItCan(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	timing := quick()
	timing.ConfirmBound, timing.Unconfirmed = 300*time.Millisecond, time.Second
	candidate := newStandby(t, url, uuid.New(), timing)
	require.NoError(t, candidate.Acquire(t.Context()))
	paused, withdrawn, restored := make(chan struct{}, 8), make(chan struct{}, 8), make(chan struct{}, 8)
	ctx, stop := context.WithCancel(t.Context())
	ended := make(chan error, 1)
	go func() {
		ended <- candidate.Run(ctx, leadership.Hooks{
			Pause: func() { paused <- struct{}{} }, Withdrawn: func() { withdrawn <- struct{}{} }, Restored: func() { restored <- struct{}{} },
		})
	}()
	t.Cleanup(func() {
		stop()
		require.NoError(t, <-ended)
		candidate.Close()
	})
	testapplication.Receive(t, restored, leaderEvent, "leading")

	holder := administration(t, url)
	transaction, err := holder.Begin(t.Context())
	require.NoError(t, err)
	_, err = transaction.Exec(t.Context(), "SELECT 1 FROM leadership FOR UPDATE") // the confirmations wait
	require.NoError(t, err)
	testapplication.Receive(t, paused, leaderEvent, "the pause without a confirmation")
	require.Equal(t, 1.0, metric(t, candidate, "builder_leadership_pauses_total", "unconfirmed"))
	testapplication.Receive(t, withdrawn, leaderEvent, "the withdrawal")

	testapplication.Send(t, candidate.resumes, struct{}{}, leaderEvent, "resumes")
	select {
	case <-restored:
		t.Fatal("it leads while nothing is confirmed")
	case <-time.After(absent): //nolint:forbidigo // an absence has no event
	}
	require.NoError(t, transaction.Rollback(t.Context()))
	for leading, deadline := false, time.After(leaderEvent); !leading; {
		select {
		case <-restored:
			leading = true
		case candidate.resumes <- struct{}{}: // the attempt under the lock may have given up
		case <-deadline:
			t.Fatal("it does not lead again")
		}
	}
}

// A leader that stands still (here: it confirms once an hour) is ended by a standby, once, and
// not again within the cooldown.
func TestAStandbyEndsALeaderThatStandsStill(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	installation := uuid.New()
	stalled := quick()
	stalled.Confirm, stalled.Unconfirmed = time.Hour, time.Hour
	first := lead(t, newStandby(t, url, installation, stalled), nil)

	taking := quick()
	taking.Still, taking.StillUnconfirmed = time.Second, time.Second
	// The successor confirms once and stands still in turn.
	successor := taking
	successor.Confirm, successor.Unconfirmed = time.Hour, time.Hour
	second := newStandby(t, url, installation, successor)
	require.NoError(t, testapplication.Receive(t, waiting(t, second), leaderEvent, "the takeover"))
	testapplication.Receive(t, first.paused, leaderEvent, "the former leader's pause")
	test := administration(t, url)
	var forced bool
	require.NoError(t, test.QueryRow(t.Context(), "SELECT forced_by IS NOT NULL FROM leadership").Scan(&forced))
	require.True(t, forced)
	require.Subset(t, second.events.Await(t, "name", "leadership.force")["leadership"], map[string]any{"ended": true}, "the event tells what it did")
	require.Equal(t, int64(2), epochOf(t, test))
	testapplication.Send(t, first.resumes, struct{}{}, leaderEvent, "first.resumes")
	require.ErrorIs(t, testapplication.Receive(t, first.ended, leaderEvent, "the former leader's end"), leadership.ErrDeposed)
	testapplication.Send(t, first.ended, nil, leaderEvent, "first.ended")

	// A third one does not end the successor within the cooldown, however still it stands.
	third := newStandby(t, url, installation, taking)
	select {
	case err := <-waiting(t, third):
		t.Fatalf("a second forced takeover within the cooldown: %v", err)
	case <-time.After(5 * time.Second): //nolint:forbidigo // that nothing happens has no event
	}
	require.Equal(t, int64(2), epochOf(t, test))
}

// Only a lock session that took a standby's role is ever ended: not cmd/migrate's, not that of a
// server without standbys.
func TestAStandbyEndsNoSessionWithoutARole(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	installation := uuid.New()
	first := lead(t, newCandidate(t, url, installation, ""), nil) // without standbys
	eager := quick()
	eager.Still, eager.StillUnconfirmed, eager.StillUnraised = 300*time.Millisecond, 300*time.Millisecond, 300*time.Millisecond
	second := newStandby(t, url, installation, eager)
	select {
	case err := <-waiting(t, second):
		t.Fatalf("the standby took over: %v", err)
	case <-time.After(3 * time.Second): //nolint:forbidigo // that nothing happens has no event
	}
	require.Equal(t, leadership.StateLeading, state(first.candidate))
}

func TestAServerNeverLeadsASchemaNewerThanItsOwn(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	test := administration(t, url)
	_, err := test.Exec(t.Context(), "INSERT INTO goose_db_version (version_id, is_applied) VALUES (99999, true)")
	require.NoError(t, err)
	standby := newStandby(t, url, uuid.New(), quick())
	acquired := waiting(t, standby)
	select {
	case err := <-acquired:
		t.Fatalf("it led: %v", err)
	case <-time.After(2 * time.Second): //nolint:forbidigo // that nothing happens has no event
	}
	require.NotEmpty(t, standby.events.Matching("name", "leadership.standby"))
}

func TestWithoutStandbysNothingIsConfirmedOrReported(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	leader := lead(t, newCandidate(t, url, uuid.New(), ""), nil)
	test := administration(t, url)
	var confirmed bool
	var processes int
	require.NoError(t, test.QueryRow(t.Context(), "SELECT confirmed_at IS NOT NULL, (SELECT count(*) FROM server_processes) FROM leadership").Scan(&confirmed, &processes))
	require.False(t, confirmed)
	require.Zero(t, processes)
	require.NotZero(t, lockSession(t, test, leader.candidate), "the lock session is named as before")
}

// A database that is away for both is nobody's fault: the leader leads again and no standby ends it.
func TestAfterADatabaseRestartTheSameLeaderLeadsAndNoStandbyEndsIt(t *testing.T) {
	t.Parallel()
	// one that reads the record to say whether it may lead is told no while the database is away
	for name, asks := range map[string]bool{"may always lead": false, "may lead once the record answers": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			sameLeaderAfterARestart(t, asks)
		})
	}
}

func sameLeaderAfterARestart(t *testing.T, asksTheRecord bool) {
	t.Helper()
	restarted := testdatabase.NewRestartable(t)
	installation := uuid.New()
	eager := quick()
	eager.Still, eager.StillUnconfirmed, eager.Precedence = 2*time.Second, 2*time.Second, time.Second
	first := lead(t, newStandby(t, restarted.URL(), installation, eager), nil)
	var second *candidate
	second = newStandbyWith(t, restarted.URL(), installation, eager, func(options *leadership.Options) {
		if !asksTheRecord {
			return
		}
		options.MayLead = func() bool {
			_, err := second.View(context.Background())
			return err == nil
		}
	})
	acquired := waiting(t, second)

	restarted.Stop(t)
	testapplication.Receive(t, first.paused, leaderEvent, "the pause")
	restarted.Start(t)
	testapplication.Send(t, first.resumes, struct{}{}, leaderEvent, "first.resumes")
	testapplication.Receive(t, first.resumed, leaderEvent, "the resume")
	awaitState(t, first.candidate, leadership.StateLeading)
	select {
	case err := <-acquired:
		t.Fatalf("the standby took over: %v", err)
	case <-time.After(5 * time.Second): //nolint:forbidigo // that nothing happens has no event
	}
	require.Equal(t, int64(1), epochOf(t, administration(t, restarted.URL())))
}

// Without a second instance nobody's commit is acknowledged: the leader pauses, no standby ends
// it, and it leads again once the instance is back.
func TestWithoutASecondInstanceTheLeaderPausesAndNobodyTakesOver(t *testing.T) {
	t.Parallel()
	url := testdatabase.NewRestartable(t).URL()
	installation := uuid.New()
	timing := quick()
	timing.ConfirmBound, timing.Unconfirmed = 500*time.Millisecond, time.Second
	timing.Still, timing.StillUnconfirmed = 2*time.Second, 2*time.Second
	first := lead(t, newStandby(t, url, installation, timing), nil)
	acquired := waiting(t, newStandby(t, url, installation, timing))
	test := administration(t, url)

	unreplicated(t, test)
	testapplication.Receive(t, first.paused, leaderEvent, "the pause")
	select {
	case err := <-acquired:
		t.Fatalf("the standby took over: %v", err)
	case <-time.After(5 * time.Second): //nolint:forbidigo // that nothing happens has no event
	}
	for _, statement := range []string{`ALTER SYSTEM RESET synchronous_standby_names`, `SELECT pg_reload_conf()`} {
		_, err := test.Exec(t.Context(), statement)
		require.NoError(t, err)
	}
	testapplication.Send(t, first.resumes, struct{}{}, leaderEvent, "first.resumes")
	awaitState(t, first.candidate, leadership.StateLeading)
	require.Equal(t, int64(1), epochOf(t, test))
}

// A former leader's confirmation that waited for its successor's raise changes no row:
// PostgreSQL checks the condition again after the row lock.
func TestAConfirmationThatWaitedForARaiseFindsTheOtherLeader(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	leader := newStandby(t, url, uuid.New(), quick())
	require.NoError(t, leader.Acquire(t.Context()))
	t.Cleanup(leader.Close)
	test := administration(t, url)
	var process string
	var epoch int64
	require.NoError(t, test.QueryRow(t.Context(), "SELECT process, epoch FROM leadership").Scan(&process, &epoch))
	raise, err := test.Begin(t.Context())
	require.NoError(t, err)
	_, err = raise.Exec(t.Context(), "UPDATE leadership SET epoch = epoch + 1, process = 'ffffffffffffffff'")
	require.NoError(t, err)

	former := administration(t, url)
	confirmed := make(chan error, 1)
	go func() {
		_, err := repository.NewLeadershipRepository().Confirm(t.Context(), former, epoch, process)
		confirmed <- err
	}()
	require.Eventually(t, func() bool {
		var waiting bool
		err := test.QueryRow(t.Context(), "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE pid = $1 AND NOT granted)", former.PgConn().PID()).Scan(&waiting)
		return err == nil && waiting
	}, leaderEvent, 10*time.Millisecond)
	require.NoError(t, raise.Commit(t.Context()))
	require.ErrorIs(t, <-confirmed, repository.ErrReplaced)
}

// A server queues for the lock only while MayLead answers true.
func TestAStandbyThatMayNotLeadLeavesTheLockAlone(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	var allowed atomic.Bool
	asked := make(chan struct{}, 1)
	standby := newStandbyWith(t, url, uuid.New(), quick(), func(options *leadership.Options) {
		options.MayLead = func() bool {
			select {
			case asked <- struct{}{}:
			default:
			}
			return allowed.Load()
		}
	})
	acquired := waiting(t, standby)
	testapplication.Receive(t, asked, leaderEvent, "the first question")
	testapplication.Receive(t, asked, leaderEvent, "the second question")
	require.Equal(t, leadership.StateStandby, state(standby))
	require.Empty(t, acquired)

	allowed.Store(true)
	require.NoError(t, testapplication.Receive(t, acquired, leaderEvent, "the acquisition"))
}

// Servers that start together on an empty database take one installation id, the row's: 50 times,
// ten in each of five databases side by side.
func TestServersSettleOneInstallation(t *testing.T) {
	t.Parallel()
	for number := range 5 {
		t.Run(fmt.Sprintf("database %d", number+1), func(t *testing.T) {
			t.Parallel()
			settleTogether(t, 10)
		})
	}
}

// settleTogether has two servers settle at once on a database of its own, for as many rounds.
func settleTogether(t *testing.T, rounds int) {
	t.Helper()
	url := postgres.Database(t)
	settle := func(candidate uuid.UUID) (uuid.UUID, error) {
		return leadership.Installation(t.Context(), &leadership.SettleOptions{
			DatabaseURL: url + replicating, Candidate: candidate, Migrate: database.MigrateSession, Repository: repository.NewLeadershipRepository(),
			Emitter: &testapplication.Events{},
		})
	}
	first, err := settle(uuid.New()) // migrates the database
	require.NoError(t, err)
	later, err := settle(uuid.New())
	require.NoError(t, err)
	require.Equal(t, first, later, "the row decides")

	test := administration(t, url)
	for round := range rounds {
		_, err := test.Exec(t.Context(), "DELETE FROM leadership")
		require.NoError(t, err)
		candidates := []uuid.UUID{uuid.New(), uuid.New()}
		settled := make([]uuid.UUID, len(candidates))
		var group errgroup.Group
		for index, candidate := range candidates {
			group.Go(func() (err error) {
				settled[index], err = settle(candidate)
				return err
			})
		}
		require.NoError(t, group.Wait())
		require.Contains(t, candidates, settled[0], "round %d", round)
		require.Equal(t, settled[0], settled[1], "round %d", round)
	}
}

// The promised grace only rises until a leader sets it, and only the leader of the row's epoch
// writes it, with standbys or without.
func TestThePromisedGraceIsWrittenByTheLeaderOnly(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	leader := newCandidate(t, url, uuid.New(), "00000000000000aa")
	require.NoError(t, leader.Acquire(t.Context()))
	t.Cleanup(leader.Close)
	pool := newPool(t, leader)
	promises, err := repository.NewGracePromises(pool, leader.Epoch)
	require.NoError(t, err)
	kept := func() time.Duration {
		grace, err := promises.PromisedGrace(t.Context())
		require.NoError(t, err)
		return grace
	}
	require.Zero(t, kept())
	require.NoError(t, promises.RaisePromisedGrace(t.Context(), 300*time.Second))
	require.NoError(t, promises.RaisePromisedGrace(t.Context(), 150*time.Second))
	require.Equal(t, 300*time.Second, kept())

	former, err := repository.NewGracePromises(pool, func() int64 { return leader.Epoch() + 1 })
	require.NoError(t, err)
	require.ErrorIs(t, former.RaisePromisedGrace(t.Context(), 600*time.Second), repository.ErrReplaced)
	require.ErrorIs(t, former.SetPromisedGrace(t.Context(), 0), repository.ErrReplaced)
	require.Equal(t, 300*time.Second, kept())

	require.NoError(t, promises.SetPromisedGrace(t.Context(), 0))
	require.Zero(t, kept())
}

// Every report says whether this server is one a leader whose own storage fails may hand over to.
func TestAServerReportsWhetherItIsOneToHandOverTo(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	installation := uuid.New()
	var healthy atomic.Bool
	healthy.Store(true)
	server := lead(t, newStandbyWith(t, url, installation, quick(), func(options *leadership.Options) { options.Healthy = healthy.Load }), nil)
	test := administration(t, url)
	reported := func(want bool) func() bool {
		return func() bool {
			var got bool
			err := test.QueryRow(t.Context(), "SELECT healthy FROM server_processes WHERE process = $1", server.Process()).Scan(&got)
			return err == nil && got == want
		}
	}
	require.Eventually(t, reported(true), leaderEvent, 10*time.Millisecond)

	healthy.Store(false)

	require.Eventually(t, reported(false), leaderEvent, 10*time.Millisecond)
}

// A standby stopped while it waits for the lock did not fail (B160); an acquisition refused for any
// other reason did.
func TestAStandbyStoppedWhileItWaitsDidNotFail(t *testing.T) {
	t.Parallel()
	url, installation := led(t)
	test := administration(t, url)
	lead(t, newStandby(t, url, installation, quick()), nil)
	standby := newStandby(t, url, installation, quick())
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	acquired := make(chan error, 1)
	go func() { acquired <- standby.Acquire(ctx) }()
	t.Cleanup(standby.Close)
	awaitLockSession(t, test, standby, func(pid int32) bool { return pid != 0 }, "it asks")

	stop()

	require.ErrorIs(t, testapplication.Receive(t, acquired, leaderEvent, "the acquisition's end"), context.Canceled)
	ended := standby.events.Matching("name", "leadership.acquire")
	require.Len(t, ended, 1)
	require.Equal(t, "success", ended[0]["outcome"])
	require.NotContains(t, ended[0], "error")
	require.Contains(t, ended[0]["leadership"], "stopped")
}

// An acquisition that fails for another reason than the server's stop stays an error.
func TestAnAcquisitionRefusedForTheDatabaseIsAFailure(t *testing.T) {
	t.Parallel()
	url, _ := led(t)
	standby := newStandby(t, url, uuid.New(), quick())
	t.Cleanup(standby.Close)

	require.ErrorIs(t, standby.Acquire(t.Context()), leadership.ErrForeignInstallation)

	ended := standby.events.Matching("name", "leadership.acquire")
	require.Len(t, ended, 1)
	require.Equal(t, "failure", ended[0]["outcome"])
	require.Contains(t, ended[0], "error")
}

// Without standbys a stop that ends the wait for the lock is reported as before them.
func TestAStopWhileWaitingWithoutStandbysIsAFailure(t *testing.T) {
	t.Parallel()
	url, installation := led(t)
	test := administration(t, url)
	lead(t, newStandby(t, url, installation, quick()), nil)
	waiting := newStandbyWith(t, url, installation, quick(), func(options *leadership.Options) { options.Standbys = false })
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	acquired := make(chan error, 1)
	go func() { acquired <- waiting.Acquire(ctx) }()
	t.Cleanup(waiting.Close)
	require.Eventually(t, func() bool {
		var asks bool
		err := test.QueryRow(t.Context(), "select exists(select 1 from pg_stat_activity where datname=current_database() and wait_event_type='Lock' and query ilike '%pg_advisory_lock%')").Scan(&asks)
		return err == nil && asks
	}, leaderEvent, 10*time.Millisecond)

	stop()

	require.ErrorIs(t, testapplication.Receive(t, acquired, leaderEvent, "the acquisition's end"), context.Canceled)
	ended := waiting.events.Matching("name", "leadership.acquire")
	require.Len(t, ended, 1)
	require.Equal(t, "failure", ended[0]["outcome"])
}

// Who holds the lock and whom the row names are two things until the next leader raised the epoch.
func TestAViewSaysWhetherTheRowsProcessHoldsTheLock(t *testing.T) {
	t.Parallel()
	url, installation := led(t)
	test := administration(t, url)
	var process string
	require.NoError(t, test.QueryRow(t.Context(), "SELECT process FROM leadership").Scan(&process))
	asker := newStandby(t, url, installation, quick())
	for name, holds := range map[string]bool{"0000000000000002": false, process: true} {
		holder := named(t, url, leadership.SessionPrefix(installation)+name+":k")
		_, err := holder.Exec(t.Context(), "SELECT pg_advisory_lock($1)", repository.LeaderLockKey)
		require.NoError(t, err)
		seen, err := asker.View(t.Context())
		require.NoError(t, err)
		require.True(t, seen.Held, name)
		require.Equal(t, holds, seen.HeldByProcess, name)
		_, err = holder.Exec(t.Context(), "SELECT pg_advisory_unlock($1)", repository.LeaderLockKey)
		require.NoError(t, err)
	}
}

// A database from before the columns of standbys was never led with them: a server with standbys
// may lead it, and migrates it.
func TestAViewOfADatabaseBeforeStandbysSaysNobodyLed(t *testing.T) {
	t.Parallel()
	url, installation := led(t)
	test := administration(t, url)
	asker := newStandby(t, url, installation, quick())
	_, err := test.Exec(t.Context(), "ALTER TABLE leadership DROP COLUMN process, DROP COLUMN confirmed_at, DROP COLUMN forced_at, DROP COLUMN forced_by, DROP COLUMN promised_grace_seconds")
	require.NoError(t, err)
	_, err = asker.View(t.Context())
	require.ErrorIs(t, err, repository.ErrNoLeadership)
}
