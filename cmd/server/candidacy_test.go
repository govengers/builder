package main

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/auth/seal"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/internal/testwait"
)

// A standby without complete copies takes over in an installation nobody led, with copies that are
// not old, and once nobody has led for a minute (B166).
func TestWhoMayTakeOverWithoutCompleteCopies(t *testing.T) {
	t.Parallel()
	now := time.Date(2030, 1, 1, 12, 0, 0, 0, time.UTC)
	held := repository.LeaderView{Held: true, Epoch: 3, Now: now}
	free := repository.LeaderView{Epoch: 3, Now: now}
	var never time.Time

	require.True(t, (&candidacy{}).eligible(repository.LeaderView{}, repository.ErrNoLeadership, never, now))
	require.True(t, (&candidacy{}).eligible(repository.LeaderView{Held: true, Now: now}, nil, never, now), "nobody led yet")
	require.True(t, (&candidacy{}).eligible(held, nil, now.Add(-109*time.Minute), now))
	require.False(t, (&candidacy{}).eligible(held, nil, now.Add(-111*time.Minute), now))
	require.False(t, (&candidacy{}).eligible(free, nil, never, now), "the leader just went")

	waiting := &candidacy{}
	require.False(t, waiting.eligible(free, nil, never, now))
	require.False(t, waiting.eligible(free, nil, never, now.Add(59*time.Second)))
	require.True(t, waiting.eligible(free, nil, never, now.Add(time.Minute)))
	require.True(t, waiting.eligible(free, nil, never, now.Add(2*time.Minute)), "and asked again, with the lock in hand")

	for name, reading := range map[string]struct {
		seen   repository.LeaderView
		failed error
	}{"a leader was seen": {seen: held}, "a read failed": {failed: errors.New("away")}} {
		interrupted := &candidacy{}
		require.False(t, interrupted.eligible(free, nil, never, now), name)
		require.False(t, interrupted.eligible(reading.seen, reading.failed, never, now.Add(30*time.Second)), name)
		require.False(t, interrupted.eligible(free, nil, never, now.Add(time.Minute)), name+": the minute starts again")
	}
}

// The minute without a leader is one without any: an epoch that rose was a leader in between.
func TestTheLeaderlessMinuteStartsAnewWithAnotherEpoch(t *testing.T) {
	t.Parallel()
	var rule candidacy
	start := time.Now()
	require.False(t, rule.eligible(repository.LeaderView{Epoch: 3}, nil, time.Time{}, start))
	require.False(t, rule.eligible(repository.LeaderView{Epoch: 4}, nil, time.Time{}, start.Add(leaderlessEnough)))
	require.True(t, rule.eligible(repository.LeaderView{Epoch: 4}, nil, time.Time{}, start.Add(2*leaderlessEnough)))
}

// A look at the record that hangs is not answered with what the disk was before it.
func TestTheDiskIsAskedAfterTheLook(t *testing.T) {
	t.Parallel()
	copies, administration := standbyReplication(t)
	var disk atomic.Bool
	disk.Store(true)
	options := &leadership.Options{MayLead: disk.Load}
	askCopies(options, &copies)
	require.True(t, options.MayLead(), "nobody led yet")

	_, err := administration.Exec(t.Context(), "BEGIN; LOCK TABLE server_processes IN ACCESS EXCLUSIVE MODE")
	require.NoError(t, err)
	answer := make(chan bool, 1)
	go func() { answer <- options.MayLead() }()
	require.Eventually(t, func() bool {
		var waiting bool
		err := administration.QueryRow(context.WithoutCancel(t.Context()), "SELECT EXISTS(SELECT 1 FROM pg_locks WHERE relation = 'server_processes'::regclass AND NOT granted)").Scan(&waiting)
		return err == nil && waiting
	}, 5*time.Second, 10*time.Millisecond)
	disk.Store(false)
	_, err = administration.Exec(t.Context(), "ROLLBACK")
	require.NoError(t, err)
	require.False(t, <-answer)
}

// standbyReplication is the replication of a server that has not taken over, on a database of its
// own, with the emitter its events went to.
func standbyReplication(t *testing.T) (*replication, *pgx.Conn) {
	t.Helper()
	url := postgres.Database(t) + "&synchronous_commit=on"
	administration, err := pgx.Connect(t.Context(), url)
	require.NoError(t, err)
	t.Cleanup(func() { _ = administration.Close(context.WithoutCancel(t.Context())) })
	values := &configuration{standbys: true, databaseURL: url}
	values.execution.dataDirectory, values.execution.packMaximumMebibytes = t.TempDir(), 1
	values.origin.keys, err = seal.ParseKeys(testKeys)
	require.NoError(t, err)
	front := &front{api: &http.Server{ReadHeaderTimeout: time.Second}, metricsRegistry: prometheus.NewRegistry(), emitter: &testapplication.Events{}}
	front.leadership, err = leadership.NewMetrics(front.metricsRegistry, "builder")
	require.NoError(t, err)
	installation, err := settledInstallation(t.Context(), values, front.emitter)
	require.NoError(t, err)
	var copies *replication
	leader, err := leadership.New(&leadership.Options{
		Confirmed:   func(moment time.Time, period uint64) { copies.noteConfirmed(confirmation{moment, period}) },
		DatabaseURL: url, Installation: installation, Standbys: true, Release: "test", Address: "example.com:8080",
		Repository: repository.NewLeadershipRepository(), Emitter: front.emitter, Metrics: front.leadership, Migrate: database.MigrateSession,
	})
	require.NoError(t, err)
	t.Cleanup(leader.Close)
	reached, err := newClients(values.execution, installation, front.metricsRegistry, front.emitter, true)
	require.NoError(t, err)
	front.exit = func(code int) { // the process stays, the test reads that it would have ended
		we := wideevent.Begin(front.emitter, "test.exit")
		we.Int("code", code)
		we.Emit()
	}
	copies, err = newReplication(t.Context(), front, values, leader, reached)
	require.NoError(t, err)
	t.Cleanup(copies.release)
	copies.reportsWithin = 0 // the tests' periods are short; one test sets it
	return copies, administration
}

const testKeys = "test:ZmVkY2JhOTg3NjU0MzIxMGZlZGNiYTk4NzY1NDMyMTA="

// A time of the copies later than the record's own says nothing: not eligible by it.
func TestAMarkLaterThanTheRecordsTimeDoesNotCount(t *testing.T) {
	t.Parallel()
	var rule candidacy
	now := time.Now()
	seen := repository.LeaderView{Epoch: 3, Held: true, Now: now}
	require.True(t, rule.eligible(seen, nil, now.Add(-time.Minute), now))
	require.False(t, rule.eligible(seen, nil, now.Add(time.Hour), now))
}

// A leading period that ends while the writer asks whether everything is here marks nothing, and
// neither does a confirmation of an ended period that comes late (B166).
func TestAConfirmationOfAnEndedPeriodMarksNothing(t *testing.T) {
	t.Parallel()
	copies, database := standbyReplication(t)
	leader := copies.leader
	ctx, cancel := context.WithCancel(t.Context())
	require.NoError(t, leader.Acquire(ctx))
	done := make(chan error, 1)
	go func() { done <- leader.Run(ctx, leadership.Hooks{Pause: func() { <-ctx.Done() }}) }()
	defer func() { cancel(); require.NoError(t, <-done) }()
	require.NoError(t, leader.Await(ctx))
	config, err := pgxpool.ParseConfig(database.Config().ConnString())
	require.NoError(t, err)
	leader.ConfigurePool(config)
	pool, err := pgxpool.NewWithConfig(ctx, config)
	require.NoError(t, err)
	defer pool.Close()
	session, err := pool.Acquire(ctx)
	require.NoError(t, err)
	defer session.Release()

	period := leader.Period()
	var asked atomic.Bool
	lostWhileAsked := func() bool {
		leader.Lost(session.Conn())
		asked.Store(true)
		return true
	}
	copies.filled.Store(true)
	copies.caughtUp.Store(&lostWhileAsked)
	copies.noteConfirmed(confirmation{time.Now(), period})
	require.Eventually(t, asked.Load, testapplication.AwaitDeadline, time.Millisecond)

	testwait.Never(t, func() bool { return !copies.files.CopiedUntil().IsZero() }, 500*time.Millisecond, 10*time.Millisecond)

	caught := func() bool { return true }
	copies.caughtUp.Store(&caught)
	copies.noteConfirmed(confirmation{time.Now(), period}) // late
	testwait.Never(t, func() bool { return !copies.files.CopiedUntil().IsZero() }, 500*time.Millisecond, 10*time.Millisecond)
}

// What a leader writes is the confirmation's time, not the time of the write (B166): that may
// come long after what the record said then.
func TestTheMarkIsTheTimeOfTheConfirmation(t *testing.T) {
	t.Parallel()
	copies, _ := standbyReplication(t)
	leader := copies.leader
	// once the leader is closed, by the next defer, nothing is marked any more: this waits for a
	// write under way, which else races the removal of the directory
	defer func() { require.NoError(t, copies.files.ForgetCopiedUntil()) }()
	ctx, cancel := context.WithCancel(t.Context())
	require.NoError(t, leader.Acquire(ctx))
	done := make(chan error, 1)
	go func() { done <- leader.Run(ctx, leadership.Hooks{Pause: func() { <-ctx.Done() }}) }()
	// Run's end alone leaves the leader admitted and confirming
	defer func() { cancel(); require.NoError(t, <-done); leader.Close() }()
	require.NoError(t, leader.Await(ctx))

	copies.filled.Store(true)
	caught := func() bool { return true }
	copies.caughtUp.Store(&caught)
	confirmed := time.Now().Add(-time.Hour)
	// noted again and again: the leader's own confirmations take the same way
	require.Eventually(t, func() bool {
		copies.noteConfirmed(confirmation{confirmed, leader.Period()})
		return copies.files.CopiedUntil().Equal(confirmed)
	}, testapplication.AwaitDeadline, time.Millisecond)
}

// A directory that cannot be synced ends the server: one event, the exit, and until then it is no
// candidate and holds nothing whole (B166).
func TestADiskThatDoesNotSyncEndsTheServer(t *testing.T) {
	t.Parallel()
	copies, _ := standbyReplication(t)
	name := "blobs/" + uuid.NewString() + "/" + strings.Repeat("a", 64)
	copies.files.FailSyncs(func(string) error { return errors.New("the disk failed") })

	require.Error(t, copies.files.Put(name, func(io.Writer) error { return nil }))

	events := copies.emitter.(*testapplication.Events) //nolint:forcetypeassert // the helper's
	require.Len(t, events.Matching("name", "storage.sync_failed"), 1)
	require.Equal(t, name, events.Matching("name", "storage.sync_failed")[0]["storage"].(map[string]any)["path"]) //nolint:forcetypeassert // the event's own
	require.Len(t, events.Matching("name", "test.exit"), 1)
	options := &leadership.Options{}
	askCopies(options, &copies)
	require.False(t, options.MayLead())
	answered := httptest.NewRecorder()
	copies.ServeHTTP(answered, httptest.NewRequestWithContext(t.Context(), http.MethodGet, replicaRoutes+"state", nil))
	require.Equal(t, http.StatusServiceUnavailable, answered.Code)
	copies.filled.Store(true)
	require.False(t, copies.holdsAll())
}

// A start whose walk of the copies cannot finish ends with its error: nothing counts as here that
// was not made durable (B166).
func TestAStartThatCannotWalkItsCopiesEnds(t *testing.T) {
	t.Parallel()
	copies, _ := standbyReplication(t)
	require.NoError(t, os.Symlink(t.TempDir(), filepath.Join(copies.directory, "runs")))
	values := &configuration{standbys: true}
	values.execution.dataDirectory, values.execution.packMaximumMebibytes = copies.directory, 1
	keys, err := seal.ParseKeys(testKeys)
	require.NoError(t, err)
	values.origin.keys = keys
	front := &front{metricsRegistry: prometheus.NewRegistry(), emitter: copies.emitter}
	reached, err := newClients(values.execution, uuid.New(), front.metricsRegistry, front.emitter, true)
	require.NoError(t, err)

	_, err = newReplication(t.Context(), front, values, copies.leader, reached)

	require.ErrorContains(t, err, "runs")
}
