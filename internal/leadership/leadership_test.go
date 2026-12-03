package leadership_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/internal/testdatabase"
)

var postgres = testdatabase.NewServer()

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(postgres.Main(m))
}

// resumes is a Wait the test opens: each attempt to resume waits for a value.
type resumes chan struct{}

func (r resumes) wait(ctx context.Context, _ int) error {
	select {
	case <-r:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// candidate is a server's leadership on the test's database, not acquired yet.
type candidate struct {
	*leadership.Leader
	url      string
	resumes  resumes
	registry *prometheus.Registry
	events   *testapplication.Events
}

func newCandidate(t *testing.T, url string, installation uuid.UUID, process string) *candidate {
	t.Helper()
	created := &candidate{url: url, resumes: make(resumes), registry: prometheus.NewRegistry(), events: &testapplication.Events{}}
	var err error
	created.Leader, err = leadership.New(&leadership.Options{
		DatabaseURL: url, Installation: installation, Process: process, Migrate: database.MigrateSession,
		Repository: repository.NewLeadershipRepository(), Emitter: created.events, Registerer: created.registry, Namespace: "builder",
		Wait: created.resumes.wait,
	})
	require.NoError(t, err)
	return created
}

// running is a leader whose Run runs until the test ends, with hooks that count.
type running struct {
	*candidate
	paused  chan struct{}
	resumed chan struct{}
	ended   chan error
}

func lead(t *testing.T, leader *candidate, resume func(ctx context.Context) error) *running {
	t.Helper()
	require.NoError(t, leader.Acquire(t.Context()))
	started := &running{candidate: leader, paused: make(chan struct{}, 8), resumed: make(chan struct{}, 8), ended: make(chan error, 1)}
	ctx, stop := context.WithCancel(context.WithoutCancel(t.Context()))
	hooks := leadership.Hooks{
		Pause: func() { started.paused <- struct{}{} },
		Resume: func(ctx context.Context) error {
			started.resumed <- struct{}{}
			if resume != nil {
				return resume(ctx)
			}
			return nil
		},
	}
	go func() { started.ended <- leader.Run(ctx, hooks) }()
	t.Cleanup(func() {
		stop()
		require.NoError(t, <-started.ended)
	})
	return started
}

// administration is a connection of the test itself, not of any server.
func administration(t *testing.T, url string) *pgx.Conn {
	t.Helper()
	connection, err := pgx.Connect(t.Context(), url)
	require.NoError(t, err)
	t.Cleanup(func() { _ = connection.Close(context.WithoutCancel(t.Context())) })
	return connection
}

// lockSession is the backend pid of the leader's lock session, the one session of its name that
// holds the leader's lock.
func lockSession(t *testing.T, connection *pgx.Conn, leader *candidate) int32 {
	t.Helper()
	var pid int32
	require.NoError(t, connection.QueryRow(t.Context(), `SELECT a.pid FROM pg_stat_activity a JOIN pg_locks l ON l.pid = a.pid
		WHERE a.application_name = $1 AND l.locktype = 'advisory' AND l.granted
		  AND l.classid = ($2::bigint >> 32)::oid AND l.objid = ($2::bigint & 4294967295)::oid`,
		leader.ApplicationName(), leadership.LockKey).Scan(&pid))
	return pid
}

// awaitState waits until the leader is in state.
func awaitState(t *testing.T, leader *candidate, state leadership.State) {
	t.Helper()
	for {
		current, changed := leader.State()
		if current == state {
			return
		}
		select {
		case <-changed:
		case <-t.Context().Done():
			t.Fatalf("the leader stayed %s, never %s", current, state)
		}
	}
}

func terminate(t *testing.T, connection *pgx.Conn, pid int32) {
	t.Helper()
	var ended bool
	require.NoError(t, connection.QueryRow(t.Context(), "SELECT pg_terminate_backend($1, 5000)", pid).Scan(&ended))
	require.True(t, ended)
}

func TestTheSessionsAreNamedByInstallationAndProcess(t *testing.T) {
	t.Parallel()
	installation := uuid.MustParse("0123abcd-0000-4000-8000-00000000ffff")
	leader := newCandidate(t, "postgres://example.com/builder", installation, "00112233445566ff")
	require.Equal(t, "builder:0123abcd00004000800000000000ffff:00112233445566ff", leader.ApplicationName())
	require.Len(t, leader.ApplicationName(), 57, "within PostgreSQL's 63 bytes (B81)")
	drawn := newCandidate(t, "postgres://example.com/builder", installation, "")
	require.Len(t, drawn.ApplicationName(), 57)
	require.NotEqual(t, leader.ApplicationName(), drawn.ApplicationName(), "the process id is drawn at random")
	_, err := leadership.New(&leadership.Options{
		DatabaseURL: "postgres://example.com/builder", Installation: installation, Process: "short", Migrate: database.MigrateSession,
		Repository: repository.NewLeadershipRepository(), Emitter: leader.events, Registerer: prometheus.NewRegistry(),
	})
	require.Error(t, err)
}

func TestAServerWithAnotherInstallationIdRefusesTheDatabase(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	first := newCandidate(t, url, uuid.New(), "")
	require.NoError(t, first.Acquire(t.Context()))
	firstEpoch := first.Epoch()
	stopFirst(t, first)

	stranger := newCandidate(t, url, uuid.New(), "")
	err := stranger.Acquire(t.Context())
	require.ErrorIs(t, err, leadership.ErrForeignInstallation)
	require.ErrorContains(t, err, "the database belongs to installation "+first.installation(t).String())
	require.Equal(t, leadership.StateStandby, state(stranger), "it never leads")
	var epoch int64
	require.NoError(t, administration(t, url).QueryRow(t.Context(), "SELECT epoch FROM leadership").Scan(&epoch))
	require.Equal(t, firstEpoch, epoch, "the database is left as it was")
}

// installation reads the leader's installation from its application_name.
func (c *candidate) installation(t *testing.T) uuid.UUID {
	t.Helper()
	parsed, err := uuid.Parse(c.ApplicationName()[len("builder:") : len("builder:")+32])
	require.NoError(t, err)
	return parsed
}

func state(leader *candidate) leadership.State {
	current, _ := leader.State()
	return current
}

// stopFirst ends a leader that never ran: its lock session goes with a Run that stops at once.
func stopFirst(t *testing.T, leader *candidate) {
	t.Helper()
	ctx, stop := context.WithCancel(t.Context())
	stop()
	require.NoError(t, leader.Run(ctx, leadership.Hooks{}))
}

func TestEveryAcquisitionRaisesTheEpochAndTheMetricsTellTheState(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	installation := uuid.New()
	first := newCandidate(t, url, installation, "")
	require.Equal(t, 1.0, metric(t, first, "builder_leadership_state", "standby"))
	require.NoError(t, first.Acquire(t.Context()))
	require.Equal(t, int64(1), first.Epoch())
	require.Equal(t, 1.0, metric(t, first, "builder_leadership_state", "leading"))
	require.Equal(t, 0.0, metric(t, first, "builder_leadership_state", "standby"))
	stopFirst(t, first)

	second := newCandidate(t, url, installation, "")
	require.NoError(t, second.Acquire(t.Context()))
	require.Equal(t, int64(2), second.Epoch(), "raised at each acquisition (B81)")
	require.NoError(t, testutil.CollectAndCompare(second.registry, strings.NewReader(`
# HELP builder_leadership_epoch The epoch this server acquired; 0 before it led.
# TYPE builder_leadership_epoch gauge
builder_leadership_epoch 2
`), "builder_leadership_epoch"))
	stopFirst(t, second)
}

// metric answers the value of the leadership metric name with the label value.
func metric(t *testing.T, leader *candidate, name, label string) float64 {
	t.Helper()
	families, err := leader.registry.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, sample := range family.GetMetric() {
			if sample.GetLabel()[0].GetValue() != label {
				continue
			}
			if sample.GetGauge() != nil {
				return sample.GetGauge().GetValue()
			}
			return sample.GetCounter().GetValue()
		}
	}
	t.Fatalf("no %s{%s}", name, label)
	return 0
}

func TestAStatementOfAFormerProcessIsEndedBeforeTheNewLeaderReconciles(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	installation := uuid.New()
	// The former process: a session of the installation in a transaction with an uncommitted
	// write and a statement that does not end on its own.
	formerConfiguration, err := pgx.ParseConfig(url)
	require.NoError(t, err)
	formerConfiguration.RuntimeParams["application_name"] = leadership.SessionPrefix(installation) + "00000000000000aa"
	former, err := pgx.ConnectConfig(t.Context(), formerConfiguration)
	require.NoError(t, err)
	t.Cleanup(func() { _ = former.Close(context.WithoutCancel(t.Context())) })
	transaction, err := former.Begin(t.Context())
	require.NoError(t, err)
	_, err = transaction.Exec(t.Context(), `INSERT INTO api_keys (name, role, key_hash) VALUES ('former', 'member', decode(repeat('ab', 32), 'hex'))`)
	require.NoError(t, err)
	held := make(chan error, 1)
	go func() {
		_, err := transaction.Exec(context.WithoutCancel(t.Context()), "SELECT pg_sleep(3600)")
		held <- err
	}()
	bystander := administration(t, url) // a session of no installation of builder

	leader := newCandidate(t, url, installation, "")
	require.NoError(t, leader.Acquire(t.Context()))

	// Acquire returned: the reconciliation would start now. The former statement has ended and
	// its write never committed.
	select {
	case err := <-held:
		require.Error(t, err, "the drain ended the former process's statement")
	default:
		t.Fatal("the former process's statement still runs when the leader would reconcile")
	}
	var formerRows, formerSessions int
	require.NoError(t, bystander.QueryRow(t.Context(), "SELECT count(*) FROM api_keys WHERE name = 'former'").Scan(&formerRows))
	require.Zero(t, formerRows, "the former write never commits")
	require.NoError(t, bystander.QueryRow(t.Context(), "SELECT count(*) FROM pg_stat_activity WHERE application_name = $1",
		formerConfiguration.RuntimeParams["application_name"]).Scan(&formerSessions))
	require.Zero(t, formerSessions)
	// The drain did not end the lock it stands on, nor a session of no installation.
	require.NotZero(t, lockSession(t, bystander, leader), "the leader's lock session survives its drain")
	require.NoError(t, bystander.Ping(t.Context()))
	require.Equal(t, 1, leader.events.Matching("name", "leadership.acquire")[0]["leadership"].(map[string]any)["drain_ended"])
	families, err := leader.registry.Gather()
	require.NoError(t, err)
	drained := 0.0
	for _, family := range families {
		if family.GetName() == "builder_leadership_drained_sessions_total" {
			drained = family.GetMetric()[0].GetCounter().GetValue()
		}
	}
	require.Equal(t, 1.0, drained, "builder_leadership_drained_sessions_total")
	stopFirst(t, leader)
}

func TestALeaderThatFindsTheEpochRaisedOnItsReturnExits(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	leader := lead(t, newCandidate(t, url, uuid.New(), ""), nil)
	test := administration(t, url)

	terminate(t, test, lockSession(t, test, leader.candidate)) // the database's side of a lost lock session
	<-leader.paused
	awaitState(t, leader.candidate, leadership.StatePaused)
	_, err := test.Exec(t.Context(), "UPDATE leadership SET epoch = epoch + 1 WHERE singleton") // another process led meanwhile
	require.NoError(t, err)
	leader.resumes <- struct{}{}

	require.ErrorIs(t, <-leader.ended, leadership.ErrDeposed, "fail-stop (B81)")
	leader.ended <- nil // for the cleanup
	require.Empty(t, leader.resumed, "a deposed leader reconciles nothing")
}

func TestAPausedLeaderAdmitsNoSessionAndResumesWithItsEpoch(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	leader := lead(t, newCandidate(t, url, uuid.New(), ""), nil)
	pool := newPool(t, leader.candidate)
	var one int
	require.NoError(t, pool.QueryRow(t.Context(), "SELECT 1").Scan(&one), "a leader admits its pool's sessions")
	test := administration(t, url)
	epoch := leader.Epoch()

	terminate(t, test, lockSession(t, test, leader.candidate))
	<-leader.paused
	awaitState(t, leader.candidate, leadership.StatePaused)
	_, err := pool.Exec(t.Context(), "SELECT 1")
	require.ErrorIs(t, err, leadership.ErrNotLeading, "no new statement starts while paused")
	var sessions int
	require.NoError(t, test.QueryRow(t.Context(), "SELECT count(*) FROM pg_stat_activity WHERE application_name = $1", leader.ApplicationName()).Scan(&sessions))
	require.Zero(t, sessions, "refused before the dial: no backend a drain would find")
	require.ErrorIs(t, leader.Available(), leadership.ErrNotLeading)
	require.ErrorIs(t, leader.Ready(t.Context()), leadership.ErrNotLeading)

	leader.resumes <- struct{}{}
	<-leader.resumed
	awaitState(t, leader.candidate, leadership.StateLeading)
	require.Equal(t, epoch, leader.Epoch(), "a resume keeps the epoch")
	require.NoError(t, pool.QueryRow(t.Context(), "SELECT 1").Scan(&one), "and admits the pool's sessions again")
	require.NoError(t, leader.Available())
	require.Equal(t, 1.0, metric(t, leader.candidate, "builder_leadership_pauses_total", "lock_session"))
}

// newPool is the leader's pool on its database, as the server opens it.
func newPool(t *testing.T, leader *candidate) *pgxpool.Pool {
	t.Helper()
	configuration, err := database.PoolConfig(leader.url, 4, leader.Lost)
	require.NoError(t, err)
	leader.ConfigurePool(configuration)
	pool, err := database.Open(t.Context(), configuration)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return pool
}

func TestAStatementWhoseCurrentSessionWasLostPausesTheLeader(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	leader := lead(t, newCandidate(t, url, uuid.New(), ""), nil)
	pool := newPool(t, leader.candidate)
	connection, err := pool.Acquire(t.Context())
	require.NoError(t, err)
	var pid int32
	require.NoError(t, connection.QueryRow(t.Context(), "SELECT pg_backend_pid()").Scan(&pid))
	terminate(t, administration(t, url), pid)

	_, err = connection.Exec(t.Context(), "SELECT 1")
	require.Error(t, err)
	connection.Release()
	<-leader.paused
	require.Equal(t, 1.0, metric(t, leader.candidate, "builder_leadership_pauses_total", "statement"), "any write's loss pauses (B81)")

	leader.resumes <- struct{}{}
	<-leader.resumed
	awaitState(t, leader.candidate, leadership.StateLeading)
}

func TestAResumeWhoseReconciliationFailsStaysPausedAndTriesAgain(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	failures := make(chan error, 1)
	failures <- errors.New("the reconciliation failed")
	leader := lead(t, newCandidate(t, url, uuid.New(), ""), func(context.Context) error {
		select {
		case err := <-failures:
			return err
		default:
			return nil
		}
	})
	test := administration(t, url)
	terminate(t, test, lockSession(t, test, leader.candidate))
	<-leader.paused

	leader.resumes <- struct{}{}
	<-leader.resumed
	require.Equal(t, leadership.StatePaused, state(leader.candidate), "a failed reconciliation leads nothing")
	leader.resumes <- struct{}{}
	<-leader.resumed
	awaitState(t, leader.candidate, leadership.StateLeading)
	require.NotZero(t, lockSession(t, test, leader.candidate), "on a lock session of its own")
}
