package leadership_test

import (
	"context"
	"database/sql"
	"errors"
	"flag"
	"net"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/internal/testdatabase"
)

var postgres = testdatabase.NewServer()

// waitingTests is how many of the package's tests run at once unless -parallel says otherwise. They wait for
// the leadership's own bounds far more than they compute: with one per CPU the package takes over twice as long.
const waitingTests = "32"

func TestMain(m *testing.M) {
	flag.Parse()
	asked := false
	flag.Visit(func(given *flag.Flag) { asked = asked || given.Name == "test.parallel" })
	if !asked {
		if err := flag.Set("test.parallel", waitingTests); err != nil {
			panic(err)
		}
	}
	goleak.VerifyTestMain(postgres.Main(m))
}

// leaderEvent bounds a test's wait for a pause, a resume or a leader's end: a loss is noticed
// within the lock session's keepalive, a resume backs off up to 18 s with jitter plus up to 10 s
// of lock wait.
const leaderEvent = time.Minute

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
	return newCandidateWith(t, url, installation, func(options *leadership.Options) { options.Process = process })
}

// newCandidateWith is newCandidate whose options adjust changes.
func newCandidateWith(t *testing.T, url string, installation uuid.UUID, adjust func(options *leadership.Options)) *candidate {
	t.Helper()
	created := &candidate{url: url, resumes: make(resumes), registry: prometheus.NewRegistry(), events: &testapplication.Events{}}
	metrics, err := leadership.NewMetrics(created.registry, "builder")
	require.NoError(t, err)
	options := &leadership.Options{
		DatabaseURL: url, Installation: installation, Migrate: database.MigrateSession,
		Repository: repository.NewLeadershipRepository(), Emitter: created.events, Metrics: metrics, Wait: created.resumes.wait,
	}
	adjust(options)
	created.Leader, err = leadership.New(options)
	require.NoError(t, err)
	return created
}

// running is a leader whose Run runs until the test ends, with hooks that count.
type running struct {
	*candidate
	paused  chan struct{}
	resumed chan struct{}
	ended   chan error
	stop    func() // ends Run and releases the leadership, once
	stopRun func() // ends Run's context only, as SIGTERM does before the drain
}

func lead(t *testing.T, leader *candidate, resume func(ctx context.Context) error) *running {
	t.Helper()
	require.NoError(t, leader.Acquire(t.Context()))
	started := &running{candidate: leader, paused: make(chan struct{}, 8), resumed: make(chan struct{}, 8), ended: make(chan error, 1)}
	ctx, stop := context.WithCancel(context.WithoutCancel(t.Context()))
	hooks := leadership.Hooks{
		Pause: func() { started.paused <- struct{}{} },
		Establish: func(ctx context.Context) error {
			started.resumed <- struct{}{}
			if resume != nil {
				return resume(ctx)
			}
			return nil
		},
	}
	go func() { started.ended <- leader.Run(ctx, hooks) }()
	started.stopRun = stop
	var stopping sync.Once
	started.stop = func() {
		stopping.Do(func() {
			stop()
			require.NoError(t, testapplication.Receive(t, started.ended, leaderEvent, "the leader's end"))
			leader.Close()
		})
	}
	t.Cleanup(started.stop)
	testapplication.Receive(t, started.resumed, leaderEvent, "the start's establishment") // the start's establishment
	awaitState(t, leader, leadership.StateLeading)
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
	bound := time.After(time.Minute) // past a few resumes: each backs off up to 18 s with jitter, plus up to 10 s of lock wait
	for {
		current, changed := leader.State()
		if current == state {
			return
		}
		select {
		case <-changed:
		case <-bound:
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
	metrics, err := leadership.NewMetrics(prometheus.NewRegistry(), "builder")
	require.NoError(t, err)
	_, err = leadership.New(&leadership.Options{
		DatabaseURL: "postgres://example.com/builder", Installation: installation, Process: "short", Migrate: database.MigrateSession,
		Repository: repository.NewLeadershipRepository(), Emitter: leader.events, Metrics: metrics,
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

// stopFirst releases a leadership that never ran.
func stopFirst(t *testing.T, leader *candidate) {
	t.Helper()
	leader.Close()
}

func TestEveryAcquisitionRaisesTheEpochAndTheMetricsTellTheState(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	installation := uuid.New()
	candidate := newCandidate(t, url, installation, "")
	require.Equal(t, 1.0, metric(t, candidate, "builder_leadership_state", "standby"))
	require.NoError(t, candidate.Acquire(t.Context()))
	require.Equal(t, 1.0, metric(t, candidate, "builder_leadership_state", "standby"), "acquired, not established: no traffic yet (B66)")
	candidate.Close()
	first := lead(t, newCandidate(t, url, installation, ""), nil)
	require.Equal(t, int64(2), first.Epoch())
	require.Equal(t, 1.0, metric(t, first.candidate, "builder_leadership_state", "leading"))
	require.Equal(t, 0.0, metric(t, first.candidate, "builder_leadership_state", "standby"))
	first.stop()

	second := newCandidate(t, url, installation, "")
	require.NoError(t, second.Acquire(t.Context()))
	require.Equal(t, int64(3), second.Epoch(), "raised at each acquisition (B81)")
	require.NoError(t, testutil.CollectAndCompare(second.registry, strings.NewReader(`
# HELP builder_leadership_epoch The epoch this server acquired; 0 before it led.
# TYPE builder_leadership_epoch gauge
builder_leadership_epoch 3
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
	testapplication.Receive(t, leader.paused, leaderEvent, "the pause")
	awaitState(t, leader.candidate, leadership.StatePaused)
	_, err := test.Exec(t.Context(), "UPDATE leadership SET epoch = epoch + 1 WHERE singleton") // another process led meanwhile
	require.NoError(t, err)
	testapplication.Send(t, leader.resumes, struct{}{}, leaderEvent, "leader.resumes")

	require.ErrorIs(t, testapplication.Receive(t, leader.ended, leaderEvent, "the leader's end"), leadership.ErrDeposed, "fail-stop (B81)")
	testapplication.Send(t, leader.ended, nil, leaderEvent, "leader.ended") // for the cleanup
	require.Empty(t, leader.resumed, "a deposed leader reconciles nothing")
}

func TestADeposedLeaderLeadsNoMore(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	leader := lead(t, newCandidate(t, url, uuid.New(), ""), nil)
	fenced, release := leader.FenceContext(t.Context())
	defer release()

	leader.Depose(errors.New("another server leads"))

	require.Error(t, fenced.Err(), "the work in flight ends with it")
	state, _ := leader.State()
	require.NotEqual(t, leadership.StateLeading, state)
	testapplication.Receive(t, leader.paused, leaderEvent, "the pause")
	testapplication.Send(t, leader.resumes, struct{}{}, leaderEvent, "leader.resumes")
	require.ErrorIs(t, testapplication.Receive(t, leader.ended, leaderEvent, "the leader's end"), leadership.ErrDeposed)
	testapplication.Send(t, leader.ended, nil, leaderEvent, "leader.ended") // for the cleanup
	require.Empty(t, leader.resumed)
}

// A resume that is past its questions when the leadership is given up admits nothing.
func TestATakeUnderWayAtDeposeAdmitsNothing(t *testing.T) {
	t.Parallel()
	candidate := newCandidate(t, postgres.Database(t), uuid.New(), "")

	admitted, err := leadership.TakeAfterDepose(t.Context(), candidate.Leader)

	require.NoError(t, err)
	require.False(t, admitted)
}

func TestAPausedLeaderAdmitsNoSessionAndResumesWithItsEpoch(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	leader := lead(t, newCandidate(t, url, uuid.New(), ""), nil)
	pool := newPool(t, leader.candidate)
	var one int
	require.NoError(t, pool.QueryRow(t.Context(), "SELECT 1").Scan(&one), "a leader admits its pool's sessions")
	test := administration(t, url)
	var before []int32 // the sessions of before the pause
	require.NoError(t, test.QueryRow(t.Context(), "SELECT coalesce(array_agg(pid), '{}') FROM pg_stat_activity WHERE application_name = $1", leader.ApplicationName()).Scan(&before))
	epoch := leader.Epoch()

	terminate(t, test, lockSession(t, test, leader.candidate))
	testapplication.Receive(t, leader.paused, leaderEvent, "the pause")
	awaitState(t, leader.candidate, leadership.StatePaused)
	_, err := pool.Exec(t.Context(), "SELECT 1")
	require.ErrorIs(t, err, leadership.ErrNotLeading, "no new statement starts while paused")
	var sessions int
	// A session of before the pause may still be ending (the pool closes it in the background);
	// a new one would have another pid.
	require.NoError(t, test.QueryRow(t.Context(), "SELECT count(*) FROM pg_stat_activity WHERE application_name = $1 AND pid <> ALL($2)",
		leader.ApplicationName(), before).Scan(&sessions))
	require.Zero(t, sessions, "refused before the dial: no backend a drain would find")
	require.ErrorIs(t, leader.Available(), leadership.ErrNotLeading)
	require.ErrorIs(t, leader.Ready(t.Context()), leadership.ErrNotLeading)

	testapplication.Send(t, leader.resumes, struct{}{}, leaderEvent, "leader.resumes")
	testapplication.Receive(t, leader.resumed, leaderEvent, "the resume")
	awaitState(t, leader.candidate, leadership.StateLeading)
	require.Equal(t, epoch, leader.Epoch(), "a resume keeps the epoch")
	require.NoError(t, pool.QueryRow(t.Context(), "SELECT 1").Scan(&one), "and admits the pool's sessions again")
	require.NoError(t, leader.Available())
	require.Equal(t, 1.0, metric(t, leader.candidate, "builder_leadership_pauses_total", "lock_session"))
}

// newPool is the leader's pool on its database, as the server opens it.
func newPool(t *testing.T, leader *candidate) *pgxpool.Pool {
	t.Helper()
	return newPoolDialing(t, leader, nil)
}

// newPoolDialing is newPool whose sockets wrap wraps, when not nil.
func newPoolDialing(t *testing.T, leader *candidate, wrap func(net.Conn) net.Conn) *pgxpool.Pool {
	t.Helper()
	configuration, err := database.PoolConfig(leader.url, 4, leader)
	require.NoError(t, err)
	leader.ConfigurePool(configuration)
	if wrap != nil {
		dial := configuration.ConnConfig.DialFunc
		configuration.ConnConfig.DialFunc = func(ctx context.Context, network, address string) (net.Conn, error) {
			connection, err := dial(ctx, network, address)
			if err != nil {
				return nil, err
			}
			return wrap(connection), nil
		}
	}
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
	testapplication.Receive(t, leader.paused, leaderEvent, "the pause")
	require.Equal(t, 1.0, metric(t, leader.candidate, "builder_leadership_pauses_total", "statement"), "any write's loss pauses (B81)")

	testapplication.Send(t, leader.resumes, struct{}{}, leaderEvent, "leader.resumes")
	testapplication.Receive(t, leader.resumed, leaderEvent, "the resume")
	awaitState(t, leader.candidate, leadership.StateLeading)
}

func TestAResumeWhoseReconciliationFailsStaysPausedAndTriesAgain(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	failures := make(chan error, 1)
	leader := lead(t, newCandidate(t, url, uuid.New(), ""), func(context.Context) error {
		select {
		case err := <-failures:
			return err
		default:
			return nil
		}
	})
	testapplication.Send(t, failures, errors.New("the reconciliation failed"), leaderEvent, "failures")
	test := administration(t, url)
	terminate(t, test, lockSession(t, test, leader.candidate))
	testapplication.Receive(t, leader.paused, leaderEvent, "the pause")

	testapplication.Send(t, leader.resumes, struct{}{}, leaderEvent, "leader.resumes")
	testapplication.Receive(t, leader.resumed, leaderEvent, "the resume")
	require.Equal(t, leadership.StatePaused, state(leader.candidate), "a failed reconciliation leads nothing")
	testapplication.Send(t, leader.resumes, struct{}{}, leaderEvent, "leader.resumes")
	testapplication.Receive(t, leader.resumed, leaderEvent, "the resume")
	awaitState(t, leader.candidate, leadership.StateLeading)
	require.NotZero(t, lockSession(t, test, leader.candidate), "on a lock session of its own")
}

func TestALockSessionLostWhileTheServerEstablishesLeadsNothing(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	test := administration(t, url)
	var attempts atomic.Int32
	held := make(chan context.Context, 1)
	release := make(chan struct{})
	leader := lead(t, newCandidate(t, url, uuid.New(), ""), func(ctx context.Context) error {
		if attempts.Add(1) != 2 { // the first resume; the start established at once
			return nil
		}
		held <- ctx
		<-release
		return nil // the reconciliation's own work succeeded, but the lock went meanwhile
	})
	terminate(t, test, lockSession(t, test, leader.candidate))
	testapplication.Receive(t, leader.paused, leaderEvent, "the pause")
	testapplication.Send(t, leader.resumes, struct{}{}, leaderEvent, "leader.resumes")
	testapplication.Receive(t, leader.resumed, leaderEvent, "the resume")
	establishing := testapplication.Receive(t, held, leaderEvent, "the establishing reconciliation")
	terminate(t, test, lockSession(t, test, leader.candidate)) // lost while it establishes
	testapplication.Receive(t, establishing.Done(), 30*time.Second, "the end of the establishing work")
	require.ErrorIs(t, context.Cause(establishing), leadership.ErrNotLeading, "the loss ends the attempt's work at once (B81)")
	close(release)
	testapplication.Receive(t, leader.paused, leaderEvent, "the pause")
	require.NotEqual(t, leadership.StateLeading, state(leader.candidate), "never leading without the lock")

	testapplication.Send(t, leader.resumes, struct{}{}, leaderEvent, "leader.resumes")
	testapplication.Receive(t, leader.resumed, leaderEvent, "the resume")
	awaitState(t, leader.candidate, leadership.StateLeading)
}

// holdCommits makes every commit that inserted into the test's table marks wait in the database
// for the advisory lock 4242, which the returned connection holds: a deferred trigger takes it at
// the commit, after the client sent it.
func holdCommits(t *testing.T, url string) *pgx.Conn {
	t.Helper()
	test := administration(t, url)
	_, err := test.Exec(t.Context(), `
		CREATE TABLE marks (id int);
		CREATE FUNCTION hold_the_commit() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN PERFORM pg_advisory_xact_lock(4242); RETURN NULL; END $$;
		CREATE CONSTRAINT TRIGGER hold_the_commit AFTER INSERT ON marks DEFERRABLE INITIALLY DEFERRED
			FOR EACH ROW EXECUTE FUNCTION hold_the_commit();
		SELECT pg_advisory_lock(4242);`)
	require.NoError(t, err)
	return test
}

func marks(t *testing.T, connection *pgx.Conn) int {
	t.Helper()
	var count int
	require.NoError(t, connection.QueryRow(t.Context(), "SELECT count(*) FROM marks").Scan(&count))
	return count
}

func TestACommitOfUnknownOutcomePausesKeepsTheLockAndIsSettledByTheDrain(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	test := holdCommits(t, url)
	leader := lead(t, newCandidate(t, url, uuid.New(), ""), nil)
	pool := newPool(t, leader.candidate)
	locking := lockSession(t, test, leader.candidate)
	fenced, release := leader.FenceContext(t.Context())
	defer release()

	transaction, err := pool.Begin(t.Context())
	require.NoError(t, err)
	_, err = transaction.Exec(t.Context(), "INSERT INTO marks VALUES (1)")
	require.NoError(t, err)
	committing, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	require.Error(t, transaction.Commit(committing), "the commit was sent and timed out: it may still land")
	require.Equal(t, leadership.StatePaused, state(leader.candidate), "paused before the commit's error reached its caller (B81)")
	testapplication.Receive(t, leader.paused, leaderEvent, "the pause")
	require.Equal(t, 1.0, metric(t, leader.candidate, "builder_leadership_pauses_total", "unsettled"))
	require.ErrorIs(t, context.Cause(fenced), leadership.ErrNotLeading, "the pause ends the work of the generation")
	require.Equal(t, locking, lockSession(t, test, leader.candidate), "a pause the lock session did not cause keeps it, and the lock")
	err = leadership.MigrateAlone(t.Context(), url, repository.NewLeadershipRepository(), func(context.Context, *sql.DB) error { return nil })
	require.ErrorIs(t, err, leadership.ErrLeaderRunning, "no migration while the paused server holds the lock")

	testapplication.Send(t, leader.resumes, struct{}{}, leaderEvent, "leader.resumes")
	testapplication.Receive(t, leader.resumed, leaderEvent, "the resume")
	awaitState(t, leader.candidate, leadership.StateLeading)
	require.Equal(t, locking, lockSession(t, test, leader.candidate), "the resume drained on the kept lock session")
	require.Zero(t, marks(t, test), "the drain ended the commit's session before the server led again: it never landed")
	resumed := leader.events.AwaitFields(t, map[string]string{"name": "leadership.resume", "outcome": "success"})
	require.Equal(t, true, resumed["leadership"].(map[string]any)["lock_kept"])
}

func TestATransactionBorrowedBeforeAWithdrawalCannotCommitAfterIt(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	test := administration(t, url)
	_, err := test.Exec(t.Context(), "CREATE TABLE marks (id int)")
	require.NoError(t, err)
	leader := lead(t, newCandidate(t, url, uuid.New(), ""), nil)
	pool := newPool(t, leader.candidate)
	// As livewire runs a REST mutation: on a context no withdrawal ends.
	detached := context.WithoutCancel(t.Context())
	transaction, err := pool.Begin(detached)
	require.NoError(t, err)
	_, err = transaction.Exec(detached, "INSERT INTO marks VALUES (1)")
	require.NoError(t, err)

	terminate(t, test, lockSession(t, test, leader.candidate))
	testapplication.Receive(t, leader.paused, leaderEvent, "the pause")
	require.ErrorIs(t, transaction.Commit(detached), leadership.ErrNotLeading, "the session sends nothing after the withdrawal (B81)")
	require.Zero(t, marks(t, test), "the write never committed")

	testapplication.Send(t, leader.resumes, struct{}{}, leaderEvent, "leader.resumes")
	testapplication.Receive(t, leader.resumed, leaderEvent, "the resume")
	awaitState(t, leader.candidate, leadership.StateLeading)
	require.Zero(t, marks(t, test))
	require.Equal(t, 1.0, metric(t, leader.candidate, "builder_leadership_pauses_total", "lock_session"), "a refused commit is no loss of its own")
}

func TestTheLockIsReleasedOnlyByCloseAfterTheServerStopped(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	test := administration(t, url)
	leader := lead(t, newCandidate(t, url, uuid.New(), ""), nil)
	pid := lockSession(t, test, leader.candidate)
	ctx, stop := context.WithCancel(t.Context())
	stop()
	require.NoError(t, leader.Run(ctx, leadership.Hooks{}), "a second Run that stops at once")
	require.Equal(t, pid, lockSession(t, test, leader.candidate), "a Run that ends keeps the lock: the writers drain first (LAY-003)")
	leader.stop()
	// The server ends the closed session's backend on its own time, so the test waits for the
	// lock itself: another session's pg_advisory_lock returns once Close released it.
	waiting, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	_, err := test.Exec(waiting, "SELECT pg_advisory_lock($1)", leadership.LockKey)
	require.NoError(t, err, "Close releases it")
	_, err = test.Exec(t.Context(), "SELECT pg_advisory_unlock($1)", leadership.LockKey)
	require.NoError(t, err)
}

func TestMigrateRefusesWhileAServerLeadsAndRunsAlone(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	ran := 0
	count := func(context.Context, *sql.DB) error { ran++; return nil }
	leader := lead(t, newCandidate(t, url, uuid.New(), ""), nil)
	err := leadership.MigrateAlone(t.Context(), url, repository.NewLeadershipRepository(), count)
	require.ErrorIs(t, err, leadership.ErrLeaderRunning, "one serialisation for both (DAT-005)")
	require.Zero(t, ran)
	leader.stop()
	// The server ends the closed lock session's backend on its own time: wait until another session
	// takes the lock (and lets it go), as TestTheLockIsReleasedOnlyByCloseAfterTheServerStopped does,
	// so the migration finds it free.
	administrator := administration(t, url)
	waiting, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	_, err = administrator.Exec(waiting, "SELECT pg_advisory_lock($1)", leadership.LockKey)
	require.NoError(t, err, "the stopped leader released the lock")
	_, err = administrator.Exec(t.Context(), "SELECT pg_advisory_unlock($1)", leadership.LockKey)
	require.NoError(t, err)
	require.NoError(t, leadership.MigrateAlone(t.Context(), url, repository.NewLeadershipRepository(), database.MigrateSession))
	require.NoError(t, leadership.MigrateAlone(t.Context(), url, repository.NewLeadershipRepository(), count))
	require.Equal(t, 1, ran)
}

func TestAStartWhoseReconciliationFailsPausesInsteadOfExiting(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	leader := newCandidate(t, url, uuid.New(), "")
	require.NoError(t, leader.Acquire(t.Context()))
	t.Cleanup(leader.Close)
	attempts := make(chan struct{}, 4)
	paused := make(chan struct{}, 4)
	ctx, stop := context.WithCancel(context.WithoutCancel(t.Context()))
	ended := make(chan error, 1)
	go func() {
		ended <- leader.Run(ctx, leadership.Hooks{
			Pause: func() { paused <- struct{}{} },
			Establish: func(context.Context) error {
				attempts <- struct{}{}
				if len(attempts) == 1 {
					return errors.New("the database went during the start's reconciliation")
				}
				return nil
			},
		})
	}()
	testapplication.Receive(t, paused, leaderEvent, "the pause")
	require.Equal(t, leadership.StatePaused, state(leader), "the start pauses like any loss (B81), the server does not exit")
	testapplication.Send(t, leader.resumes, struct{}{}, leaderEvent, "leader.resumes")
	awaitState(t, leader, leadership.StateLeading)
	require.Len(t, attempts, 2)
	stop()
	require.NoError(t, testapplication.Receive(t, ended, leaderEvent, "the leader's end"))
}

func TestATransactionBorrowedBeforeAPauseCommitsNothingAfterIt(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	leader := lead(t, newCandidate(t, url, uuid.New(), ""), nil)
	pool := newPool(t, leader.candidate)
	work, release := leader.FenceContext(t.Context())
	defer release()
	transaction, err := pool.Begin(work)
	require.NoError(t, err)
	_, err = transaction.Exec(work, `INSERT INTO api_keys (name, role, key_hash) VALUES ('borrowed', 'member', decode(repeat('cd', 32), 'hex'))`)
	require.NoError(t, err)

	test := administration(t, url)
	terminate(t, test, lockSession(t, test, leader.candidate))
	testapplication.Receive(t, leader.paused, leaderEvent, "the pause")
	require.Error(t, transaction.Commit(work), "the pause ended the work: its commit is never sent (B81)")
	var rows int
	require.NoError(t, test.QueryRow(t.Context(), "SELECT count(*) FROM api_keys WHERE name = 'borrowed'").Scan(&rows))
	require.Zero(t, rows)
}

// The lock session runs with exactly the settings host proof 13 measured (B81): a lost leader's
// session ends within 10 s, also while it is inside a query; other values are not covered.
func TestTheLockSessionRunsWithTheProvenSettings(t *testing.T) {
	t.Parallel()
	url := testdatabase.NewRestartable(t).URL() // over TCP: on a Unix socket the database ignores the TCP settings
	shown, err := leadership.LockSessionSettings(t.Context(), url, []string{
		"tcp_keepalives_idle", "tcp_keepalives_interval", "tcp_keepalives_count", "tcp_user_timeout", "client_connection_check_interval",
	})
	require.NoError(t, err)
	userTimeout := "8000" // milliseconds, as current_setting shows it
	if runtime.GOOS != "linux" {
		userTimeout = "0" // PostgreSQL applies TCP_USER_TIMEOUT on Linux only, where the servers run
	}
	require.Equal(t, map[string]string{
		"tcp_keepalives_idle": "5", "tcp_keepalives_interval": "1", "tcp_keepalives_count": "3",
		"tcp_user_timeout": userTimeout, "client_connection_check_interval": "1s",
	}, shown, "as the database applies them to the session")
	require.Equal(t, net.KeepAliveConfig{Enable: true, Idle: 5 * time.Second, Interval: time.Second, Count: 3}, leadership.LockKeepAlive(),
		"the client's socket probes alike")
}

// commitCutter cuts the commit its test armed, as a caller that goes during the commit: the
// socket's reads end with a passed deadline from the moment the commit goes out (as pgx's deadline
// handler ends them), so its answer never arrives, and the caller's context ends.
type commitCutter struct {
	cancel atomic.Pointer[context.CancelFunc]
}

func (c *commitCutter) arm(cancel context.CancelFunc) { c.cancel.Store(&cancel) }

func (c *commitCutter) wrap(connection net.Conn) net.Conn {
	return &cuttingConnection{Conn: connection, cutter: c}
}

type cuttingConnection struct {
	net.Conn
	cutter *commitCutter
}

func (c *cuttingConnection) Write(message []byte) (int, error) {
	if len(message) == 0 || message[0] != 'Q' || !strings.Contains(string(message), "commit\x00") {
		return c.Conn.Write(message)
	}
	cancel := c.cutter.cancel.Swap(nil)
	if cancel == nil {
		return c.Conn.Write(message)
	}
	if err := c.SetReadDeadline(time.Now()); err != nil {
		return 0, err
	}
	written, err := c.Conn.Write(message)
	(*cancel)()
	return written, err
}

func TestACommitItsCallerCutPausesUnlessTheTransactionWasReadOnly(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	test := administration(t, url)
	_, err := test.Exec(t.Context(), "CREATE TABLE marks (id int)")
	require.NoError(t, err)
	leader := lead(t, newCandidate(t, url, uuid.New(), ""), nil)
	var cutter commitCutter
	pool := newPoolDialing(t, leader.candidate, cutter.wrap)
	cutCommit := func(options pgx.TxOptions) error {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		transaction, err := pool.BeginTx(ctx, options)
		require.NoError(t, err)
		_, err = transaction.Exec(ctx, "SELECT count(*) FROM marks")
		require.NoError(t, err)
		cutter.arm(cancel)
		return transaction.Commit(ctx)
	}

	require.Error(t, cutCommit(pgx.TxOptions{AccessMode: pgx.ReadOnly}), "a read whose client went during its commit")
	require.Equal(t, leadership.StateLeading, state(leader.candidate), "a READ ONLY transaction decides nothing (B81)")
	require.Zero(t, metric(t, leader.candidate, "builder_leadership_pauses_total", "unsettled"))

	require.Error(t, cutCommit(pgx.TxOptions{}), "a transaction that may write")
	require.Equal(t, leadership.StatePaused, state(leader.candidate), "what it changed is not read from its statements: it may have written")
	testapplication.Receive(t, leader.paused, leaderEvent, "the pause")
	testapplication.Send(t, leader.resumes, struct{}{}, leaderEvent, "leader.resumes")
	testapplication.Receive(t, leader.resumed, leaderEvent, "the resume")
	awaitState(t, leader.candidate, leadership.StateLeading)
}

// The repositories' and livewire's transactions commit on database.CommitContext: a caller that
// goes (a dropped request, a closed socket, the server's stop) does not cut the commit, so its
// outcome stays known and the server keeps leading.
func TestACommitOnCommitContextOutlivesItsCaller(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	test := holdCommits(t, url)
	leader := lead(t, newCandidate(t, url, uuid.New(), ""), nil)
	pool := newPool(t, leader.candidate)
	ctx, cancel := context.WithCancel(t.Context())
	committed := make(chan error, 1)
	go func() {
		committed <- database.InTransaction(ctx, pool, func(transaction pgx.Tx) error {
			_, err := transaction.Exec(ctx, "INSERT INTO marks VALUES (1)")
			return err
		})
	}()
	awaitHeldCommit(t, test)

	cancel() // the caller goes while the commit is in flight
	require.Equal(t, leadership.StateLeading, state(leader.candidate), "its outcome stays known")
	leader.stop() // and the server stops meanwhile (SIGTERM)
	_, err := test.Exec(t.Context(), "SELECT pg_advisory_unlock(4242)")
	require.NoError(t, err)
	require.NoError(t, testapplication.Receive(t, committed, 30*time.Second, "the commit's answer"), "the commit ran on to its answer")
	require.Equal(t, 1, marks(t, test))
	require.Empty(t, leader.events.Matching("name", "leadership.lost"), "a clean stop with a commit in flight loses nothing")
	require.Zero(t, metric(t, leader.candidate, "builder_leadership_pauses_total", "unsettled"))
}

// awaitHeldCommit waits until a commit waits for the advisory lock 4242 of holdCommits in the
// test's database (pg_locks shows every database's locks, and parallel tests take 4242 too).
func awaitHeldCommit(t *testing.T, test *pgx.Conn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second) // the look's queries too
	defer cancel()
	for {
		var waiting bool
		require.NoError(t, test.QueryRow(ctx, `SELECT EXISTS (SELECT FROM pg_locks WHERE locktype = 'advisory' AND objid = 4242 AND NOT granted
			AND database = (SELECT oid FROM pg_database WHERE datname = current_database()))`).Scan(&waiting), "no commit waits within 30 s")
		if waiting {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal("no commit waits")
		case <-time.After(10 * time.Millisecond): //nolint:forbidigo // the database has no event for a lock wait
		}
	}
}

// A SIGTERM keeps the leadership while the server drains (B81, LAY-003): a commit of unknown
// outcome that the stop leaves (the jobs library's own transactions commit on the worker's
// context, which the stop ends) neither pauses nor counts as a loss; the next start's drain
// settles it before that server reads the record.
func TestAStoppingServerPausesForNoCommitOfUnknownOutcome(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	test := holdCommits(t, url)
	installation := uuid.New()
	leader := lead(t, newCandidate(t, url, installation, ""), nil)
	pool := newPool(t, leader.candidate)
	worker, cutWorker := context.WithCancel(t.Context()) // the jobs worker's context
	transaction, err := pool.Begin(worker)
	require.NoError(t, err)
	_, err = transaction.Exec(worker, "INSERT INTO marks VALUES (1)")
	require.NoError(t, err)
	committed := make(chan error, 1)
	go func() { committed <- transaction.Commit(worker) }() // as the library commits: on its own context
	awaitHeldCommit(t, test)

	leader.stopRun() // SIGTERM
	cutWorker()      // the stop ends the worker's context, and the commit with it
	require.Error(t, testapplication.Receive(t, committed, 30*time.Second, "the commit's answer"), "the commit's outcome is unknown")
	require.NotEqual(t, leadership.StatePaused, state(leader.candidate), "a stopping server keeps its leadership while it drains")
	require.Empty(t, leader.events.Matching("name", "leadership.lost"))
	require.Zero(t, metric(t, leader.candidate, "builder_leadership_pauses_total", "unsettled"))
	leader.stop()

	lead(t, newCandidate(t, url, installation, ""), nil) // the next start, which leads once it drained
	var sessions int
	require.NoError(t, test.QueryRow(t.Context(), "SELECT count(*) FROM pg_stat_activity WHERE application_name = $1", leader.ApplicationName()).Scan(&sessions))
	require.Zero(t, sessions, "no session of the stopped server is left: the commit's outcome is settled")
	require.Zero(t, marks(t, test), "and the write never landed (its lock was never granted)")
}

// A write a command tag does not show (a function's, a DDL statement's, a COPY's, a batch's) is
// a write all the same: a commit of such a transaction, cut by its caller, pauses the server.
func TestACommitOfAHiddenWriteItsCallerCutPauses(t *testing.T) {
	t.Parallel()
	writes := map[string]func(ctx context.Context, transaction pgx.Tx) error{
		"function": func(ctx context.Context, transaction pgx.Tx) error {
			_, err := transaction.Exec(ctx, "SELECT mark()")
			return err
		},
		"ddl": func(ctx context.Context, transaction pgx.Tx) error {
			_, err := transaction.Exec(ctx, "CREATE TABLE more_marks (id int)")
			return err
		},
		"copy": func(ctx context.Context, transaction pgx.Tx) error {
			_, err := transaction.CopyFrom(ctx, pgx.Identifier{"marks"}, []string{"id"}, pgx.CopyFromRows([][]any{{1}}))
			return err
		},
		"batch": func(ctx context.Context, transaction pgx.Tx) error {
			batch := &pgx.Batch{}
			batch.Queue("INSERT INTO marks VALUES (1)")
			return transaction.SendBatch(ctx, batch).Close()
		},
	}
	for name, write := range writes {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			url := postgres.Database(t)
			_, err := administration(t, url).Exec(t.Context(), `CREATE TABLE marks (id int);
				CREATE FUNCTION mark() RETURNS void LANGUAGE sql AS 'INSERT INTO marks VALUES (1)'`)
			require.NoError(t, err)
			leader := lead(t, newCandidate(t, url, uuid.New(), ""), nil)
			var cutter commitCutter
			pool := newPoolDialing(t, leader.candidate, cutter.wrap)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			transaction, err := pool.Begin(ctx)
			require.NoError(t, err)
			require.NoError(t, write(ctx, transaction))
			cutter.arm(cancel)

			require.Error(t, transaction.Commit(ctx))
			require.Equal(t, leadership.StatePaused, state(leader.candidate), "its commit without an answer may have landed")
			testapplication.Receive(t, leader.paused, leaderEvent, "the pause")
			testapplication.Send(t, leader.resumes, struct{}{}, leaderEvent, "leader.resumes")
			testapplication.Receive(t, leader.resumed, leaderEvent, "the resume")
			awaitState(t, leader.candidate, leadership.StateLeading)
		})
	}
}

// commitDropper loses the connection of the commit its test armed right after the commit went
// out: the database may commit, the client never hears.
type commitDropper struct {
	armed atomic.Bool
}

func (d *commitDropper) wrap(connection net.Conn) net.Conn {
	return &droppingConnection{Conn: connection, dropper: d}
}

type droppingConnection struct {
	net.Conn
	dropper *commitDropper
}

func (c *droppingConnection) Write(message []byte) (int, error) {
	written, err := c.Conn.Write(message)
	if len(message) > 0 && message[0] == 'Q' && strings.Contains(string(message), "commit\x00") && c.dropper.armed.Swap(false) {
		_ = c.Close()
	}
	return written, err
}

// The facts of finished runs are written in one transaction (B41, B81): a connection lost after
// the commit went out fails the write and pauses the server, so the drain settles the facts before
// anything reads them back; none vanishes silently.
func TestAFactWriteWhoseConnectionIsLostAfterItsCommitPausesTheServer(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	leader := lead(t, newCandidate(t, url, uuid.New(), ""), nil)
	var dropper commitDropper
	pool := newPoolDialing(t, leader.candidate, dropper.wrap)
	facts, err := repository.NewFactRepository(&repository.FactRepositoryOptions{Pool: pool})
	require.NoError(t, err)
	finishedAt := time.Now()
	run := model.Run{
		ID: uuid.New(), ProjectID: uuid.New(), Project: "builder", Recipe: model.Recipe{Name: "check", Kind: model.RecipeKindCheck},
		RequestedBy: uuid.New(), State: model.RunStateFinished, Verdict: model.VerdictGreen, CreatedAt: finishedAt, FinishedAt: &finishedAt,
	}

	dropper.armed.Store(true)
	_, err = facts.Record(t.Context(), []model.Run{run}, nil)
	require.Error(t, err, "the write's outcome is unknown, never a success")
	require.Equal(t, leadership.StatePaused, state(leader.candidate), "paused before the write's error returned")
	testapplication.Receive(t, leader.paused, leaderEvent, "the pause")
	testapplication.Send(t, leader.resumes, struct{}{}, leaderEvent, "leader.resumes")
	testapplication.Receive(t, leader.resumed, leaderEvent, "the resume")
	awaitState(t, leader.candidate, leadership.StateLeading)
}

// Work that starts only after the server's stop began is not started, and WhileLeading ends: a
// leading server's Await answers at once, so an ended context must end the loop itself.
func TestWhileLeadingEndsWhenItsContextEndedBeforeTheWorkStarts(t *testing.T) {
	t.Parallel()
	leader := lead(t, newCandidate(t, postgres.Database(t), uuid.New(), ""), nil)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	ended := make(chan error, 1)
	go func() {
		ended <- leader.WhileLeading(ctx, func(context.Context) error {
			t.Error("work started after its context ended")
			return nil
		})
	}()

	select {
	case err := <-ended:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("WhileLeading went on after its context ended")
	}
}

// AcquiredAt is when the lock was taken, and after a lost lock when the server resumed: the
// agents' graces count from it (B85).
func TestAcquiredAtMovesWithEveryAcquisition(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	candidate := newCandidate(t, url, uuid.New(), "")
	require.Zero(t, candidate.AcquiredAt())
	before := time.Now()
	leader := lead(t, candidate, nil)
	first := leader.AcquiredAt()
	require.WithinRange(t, first, before, time.Now())
	test := administration(t, url)

	terminate(t, test, lockSession(t, test, leader.candidate))
	testapplication.Receive(t, leader.paused, leaderEvent, "the pause")
	testapplication.Send(t, leader.resumes, struct{}{}, leaderEvent, "leader.resumes")
	testapplication.Receive(t, leader.resumed, leaderEvent, "the resume")
	awaitState(t, leader.candidate, leadership.StateLeading)

	require.True(t, leader.AcquiredAt().After(first))
}

// A withdrawal is told as it happens, a hook that hangs or not, and a restoration before any
// later one: the server's bounds of a pause hang on neither (B85).
func TestAWithdrawalIsToldWhileAHookHangs(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	leader := newCandidate(t, url, uuid.New(), "")
	require.NoError(t, leader.Acquire(t.Context()))
	t.Cleanup(leader.Close)
	told := make(chan string, 8)
	hanging, release := make(chan struct{}), make(chan struct{})
	ctx, stop := context.WithCancel(context.WithoutCancel(t.Context()))
	ended := make(chan error, 1)
	go func() {
		ended <- leader.Run(ctx, leadership.Hooks{
			Withdrawn: func() { told <- "withdrawn" },
			Restored:  func() { told <- "restored" },
			Led: func() {
				close(hanging)
				<-release
			},
		})
	}()
	require.Equal(t, "restored", testapplication.Receive(t, told, leaderEvent, "the start"))
	testapplication.Receive(t, hanging, leaderEvent, "the hook")
	test := administration(t, url)

	terminate(t, test, lockSession(t, test, leader))

	require.Equal(t, "withdrawn", testapplication.Receive(t, told, leaderEvent, "the loss under the hanging hook"))
	stop()
	close(release)
	require.NoError(t, testapplication.Receive(t, ended, leaderEvent, "the leader's end"))
}

// The acquisition is the moment the lock was taken: a read that is slow after it moves no grace
// back (B85).
func TestAcquiredAtIsTakenWithTheLock(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	installation := uuid.New()
	former := newCandidate(t, url, installation, "")
	require.NoError(t, former.Acquire(t.Context())) // creates the leadership's table
	former.Close()
	test := administration(t, url)
	held, err := test.Begin(t.Context())
	require.NoError(t, err)
	_, err = held.Exec(t.Context(), "LOCK TABLE leadership IN ACCESS EXCLUSIVE MODE")
	require.NoError(t, err)
	leader := newCandidate(t, url, installation, "")
	t.Cleanup(leader.Close)
	acquired := make(chan error, 1)
	ctx := t.Context()
	go func() { acquired <- leader.Acquire(ctx) }()
	require.Eventually(t, func() bool { return !leader.AcquiredAt().IsZero() }, leaderEvent, 5*time.Millisecond,
		"noted while the ownership read still waits")
	read := time.Now()

	require.NoError(t, held.Rollback(t.Context()))

	require.NoError(t, testapplication.Receive(t, acquired, leaderEvent, "the acquisition"))
	require.True(t, leader.AcquiredAt().Before(read))
}

// Establishing commits, so its bound is no deadline, which a commit would take for its own.
func TestEstablishingIsBoundedWithoutADeadline(t *testing.T) {
	t.Parallel()
	leader := newStandby(t, testdatabase.NewRestartable(t).URL(), uuid.New(), quick())
	require.NoError(t, leader.Acquire(t.Context()))
	ctx, stop := context.WithCancel(context.WithoutCancel(t.Context()))
	established, ended := make(chan context.Context, 1), make(chan error, 1)
	go func() {
		ended <- leader.Run(ctx, leadership.Hooks{Establish: func(ctx context.Context) error {
			established <- ctx
			return nil
		}})
	}()
	t.Cleanup(func() {
		stop()
		require.NoError(t, testapplication.Receive(t, ended, leaderEvent, "the leader's end"))
		leader.Close()
	})

	given := testapplication.Receive(t, established, leaderEvent, "the establishment")

	_, deadline := given.Deadline()
	require.False(t, deadline)
	_, bounded := database.BoundOf(given)
	require.True(t, bounded)
}
