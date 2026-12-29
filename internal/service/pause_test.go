package service_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/auth"
	"github.com/govengers/livewire"
	"github.com/govengers/livewire/client"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/actor"
	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/controller"
	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/internal/testdatabase"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// The tests of this file take the database away from a leading server under a running run and
// show the pause of design B81: the run goes on, nothing is written while the database is away,
// and once it is back the leader drains and reconciles and the run ends with its verdict, neither
// lost nor executed twice.

// gate is a leader's Wait the test opens: each attempt to resume waits for it.
type gate chan struct{}

func (g gate) wait(ctx context.Context, _ int) error {
	select {
	case <-g:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func awaitLeaderState(t *testing.T, leader *leadership.Leader, state leadership.State) {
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

// heldCommand is a command that prints, tells the test it runs, and ends with exit 0 once the
// test releases it; it counts how often it ran.
type heldCommand struct {
	started  chan uuid.UUID
	release  chan struct{}
	executed atomic.Int32
}

func newHeldCommand() *heldCommand {
	return &heldCommand{started: make(chan uuid.UUID, 1), release: make(chan struct{})}
}

func (c *heldCommand) script(ctx context.Context, job model.Job, log io.Writer) model.Termination {
	c.executed.Add(1)
	_, _ = io.WriteString(log, "before the database went\n") // the runlog writer fails only when closed
	c.started <- job.Run
	select {
	case <-c.release:
	case <-ctx.Done():
		return model.Termination{Kind: model.TerminationCancelled}
	}
	_, _ = io.WriteString(log, "after the database went\n")
	return model.Termination{Kind: model.TerminationExited, ExitCode: 0}
}

func TestARunningRunSurvivesARestartOfTheDatabase(t *testing.T) {
	t.Parallel()
	restartUnderARun(t, 0)
}

// restartUnderARun restarts the database under a running run, which decides its verdict while
// the database is away, a waiting run whose deadline falls into the absence, and a reader of the
// running run's log; the database stays away for absence once the leader paused. The run keeps
// its execution and gets its verdict after the resume, the log's reader keeps waiting for its end
// and gets it, the deadline cancels its run only after the resume (B66, B72, B81).
// restartDeadline is the waiting deadline of restartUnderARun's application: no backoff of a
// retry comes near it.
const restartDeadline = time.Hour

func restartUnderARun(t *testing.T, absence time.Duration) {
	t.Helper()
	database := testdatabase.NewRestartable(t)
	resumes := make(gate)
	deadlines := make(chan func(), 4)
	application := testapplication.NewLeading(t, testapplication.LeadingOptions{
		URL: database.URL(), Events: &testapplication.Events{}, Wait: resumes.wait,
		Execution: testapplication.ExecutionOptions{WaitingDeadline: restartDeadline, AfterFunc: func(delay time.Duration, work func()) func() bool {
			// A waiting deadline is due within restartDeadline of its run's request, the outage and
			// however long the test's steps take on a loaded host taken off: more than half of it is
			// left, and the test fires it. Any other timer (a failed read's retry, at most 36 s; a
			// leftover's removal, at most 6 min) runs as a real one.
			if delay > restartDeadline/2 {
				deadlines <- work
				return func() bool { return true }
			}
			return time.AfterFunc(delay, work).Stop
		}},
	})
	command := newHeldCommand()
	application.Execution.Sandboxes.SetScript(command.script)
	_, commit := project(t, application)
	// The waiting run first: it is the only run, so the first deadline captured is its own.
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	expire := testapplication.Receive(t, deadlines, 30*time.Second, "the waiting run's deadline")
	run := requestRef(t, application, commit)
	require.Equal(t, run, testapplication.Receive(t, command.started, 30*time.Second, "the run's start"))
	select { // the run with ref's, if the dispatcher saw it waiting before its intake queued it
	case <-deadlines:
	default:
	}
	reader, err := application.Execution.LogService.Follow(t.Context(), run)
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()

	// The database restarts under the running run: every session ends, the leader pauses.
	database.Stop(t)
	awaitLeaderState(t, application.Leader, leadership.StatePaused)
	expire() // the deadline falls into the absence: it writes nothing (B81)
	// Joined before the resume: its event must not be counted as the resumed expiry's.
	// The pause ended it, or had disarmed its deadline by then.
	application.Events.AwaitFields(t, map[string]string{"name": "run.expire", "run.id": requested.ID.String()})
	close(command.release) // the command ends and its log becomes whole while the database is away
	whole := int64(len("before the database went\nafter the database went\n"))
	var size int64
	whileAway, cancelWhileAway := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancelWhileAway()
	for size < whole { // each wait ends with more bytes of the log, an event of the log
		// A wait answers at once once the log is complete, whatever its context: the loop checks
		// the bound itself, and a log complete short of whole fails at once.
		require.NoError(t, whileAway.Err(), "the log never became whole while the database was away")
		var complete bool
		size, complete, err = reader.Wait(whileAway, size)
		require.NoError(t, err, "the log never became whole while the database was away")
		require.False(t, complete && size < whole, "the log completed at %d bytes, short of %d", size, whole)
	}
	time.Sleep(absence) //nolint:forbidigo // the outage itself, not a synchronisation: nothing of the pause may count time
	database.Start(t)
	observer := connect(t, database.URL())
	var state string
	require.NoError(t, observer.QueryRow(t.Context(), "SELECT state FROM runs WHERE id = $1", run).Scan(&state))
	require.Equal(t, string(model.RunStateRunning), state, "no verdict was written while paused")
	require.NoError(t, observer.QueryRow(t.Context(), "SELECT state FROM runs WHERE id = $1", requested.ID).Scan(&state))
	require.Equal(t, string(model.RunStateWaiting), state, "no deadline fired while paused")

	close(resumes) // every attempt to resume may go now
	awaitLeaderState(t, application.Leader, leadership.StateLeading)
	finished := awaitExecution(t, application, run)
	require.Equal(t, model.RunStateFinished, finished.State, "the run kept its execution across the restart")
	require.Equal(t, model.VerdictGreen, finished.Verdict, "with the verdict it decided while the database was away")
	require.Equal(t, int32(1), command.executed.Load(), "executed once")
	require.Len(t, application.Execution.Sandboxes.Jobs(), 1)
	require.NoFileExists(t, filepath.Join(application.Execution.Logs.Directory(run), "outcome.json"), "the record holds it now")
	ending, cancelEnding := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancelEnding()
	for complete := false; !complete; { // the log ends with the verdict in the record
		require.NoError(t, ending.Err(), "the log never ended with the verdict")
		size, complete, err = reader.Wait(ending, size)
		require.NoError(t, err, "the log never ended with the verdict")
	}
	ended, err := reader.Ended(ending)
	require.NoError(t, err)
	require.Equal(t, model.VerdictGreen, ended.Verdict, "the reader's end frame")
	log := readLog(t, application, run)
	require.Contains(t, log, "before the database went\nafter the database went\n", "with its whole log")
	reconciled := application.Events.AwaitFields(t, map[string]string{"name": "leadership.reconcile", "reconcile.first": "false"})
	require.Equal(t, 1, reconciled["reconcile"].(map[string]any)["executing"], "the reconciliation left the executing run alone")

	// The resume armed the waiting run's deadline again; it is due. A capture before it can only be
	// the run with ref's, whose dispatcher armed it late: fired, it ends nothing (that run waits no more).
	for fired := 0; ; fired++ {
		require.Less(t, fired, 3, "the waiting run's deadline was never armed again")
		expiries := len(application.Events.Matching("name", "run.expire"))
		select {
		case work := <-deadlines:
			work()
		case <-time.After(30 * time.Second):
			t.Fatal("the resume armed no deadline")
		}
		require.Eventually(t, func() bool { return len(application.Events.Matching("name", "run.expire")) > expiries }, 30*time.Second, 10*time.Millisecond)
		if len(application.Events.Matching("run.expire", model.SummaryNoPush)) > 0 {
			break
		}
	}
	application.Events.AwaitFields(t, map[string]string{"name": "run.expire", "run.id": requested.ID.String(), "run.expire": model.SummaryNoPush})
}

func TestAnAssignmentInFlightAcrossAPauseHasEndedBeforeTheResumedLeaderReconciles(t *testing.T) {
	t.Parallel()
	url := maintained.Database(t)
	// Sessions of no server, which the drain leaves: test holds the run's row in a transaction,
	// observer reads pg_stat_activity outside it (a transaction keeps its first snapshot of it).
	test, observer := connect(t, url), connect(t, url)

	var mutex sync.Mutex
	armed := false
	inFlight := make(chan uint32, 1)
	resumes := make(gate)
	application := testapplication.NewLeading(t, testapplication.LeadingOptions{
		URL: url, Events: &testapplication.Events{}, Wait: resumes.wait,
		BeforeStatement: func(connection *pgx.Conn, statement string) {
			mutex.Lock()
			defer mutex.Unlock()
			if armed && strings.HasPrefix(statement, "-- name: MoveRun") {
				armed = false
				inFlight <- connection.PgConn().PID() // the assignment's guarded move to running (B62)
			}
		},
	})
	command := newHeldCommand()
	application.Execution.Sandboxes.SetScript(command.script)
	var holding pgx.Tx
	application.Execution.Sandboxes.OnCreate(func(job model.Job) {
		// The test holds the run's row, so the move to running that follows the sandbox's
		// creation stays in flight in the database.
		var err error
		holding, err = test.Begin(t.Context())
		require.NoError(t, err)
		_, err = holding.Exec(t.Context(), "SELECT 1 FROM runs WHERE id = $1 FOR UPDATE", job.Run)
		require.NoError(t, err)
		mutex.Lock()
		armed = true
		mutex.Unlock()
	})
	_, commit := project(t, application)
	run := requestRef(t, application, commit)
	assignment := testapplication.Receive(t, inFlight, 30*time.Second, "the assignment's commit in flight")

	// The leader loses its lock session while the assignment's commit is in flight.
	terminateLockSession(t, observer, application.Leader)
	awaitLeaderState(t, application.Leader, leadership.StatePaused)
	testapplication.Send(t, resumes, struct{}{}, time.Minute, "resumes")
	awaitLeaderState(t, application.Leader, leadership.StateLeading)

	// Resumed, hence reconciled: the in-flight statement's session is gone, and the record shows
	// that it never committed.
	var sessions int
	require.NoError(t, observer.QueryRow(t.Context(), "SELECT count(*) FROM pg_stat_activity WHERE pid = $1", int32(assignment)).Scan(&sessions)) //nolint:gosec // G115: a backend pid fits
	require.Zero(t, sessions, "the drain ended the session of the in-flight assignment before the reconciliation")
	var state string
	require.NoError(t, observer.QueryRow(t.Context(), "SELECT state FROM runs WHERE id = $1", run).Scan(&state))
	require.Equal(t, string(model.RunStateQueued), state, "its move never committed")
	require.NoError(t, holding.Rollback(t.Context()))

	require.Equal(t, run, testapplication.Receive(t, command.started, time.Minute, "the run's start after the resume"), "the assignment is made again")
	close(command.release)
	finished := awaitExecution(t, application, run)
	require.Equal(t, model.VerdictGreen, finished.Verdict, "the run is not lost")
	require.Equal(t, int32(1), command.executed.Load(), "nor executed twice")
	require.Len(t, application.Execution.Sandboxes.Jobs(), 1, "its one sandbox waited for the assignment")
	attempts := application.Events.AwaitFields(t, map[string]string{"name": "run.execute", "run.id": run.String()})
	require.GreaterOrEqual(t, attempts["run"].(map[string]any)["start_attempts"], 2)
}

func connect(t *testing.T, url string) *pgx.Conn {
	t.Helper()
	connection, err := pgx.Connect(t.Context(), url)
	require.NoError(t, err)
	t.Cleanup(func() { _ = connection.Close(context.WithoutCancel(t.Context())) })
	return connection
}

// terminateLockSession ends the leader's lock session from the database's side, as its loss does.
// With standbys that session's name ends in the lock role.
func terminateLockSession(t *testing.T, connection *pgx.Conn, leader *leadership.Leader) {
	t.Helper()
	var ended bool
	require.NoError(t, connection.QueryRow(t.Context(), `SELECT pg_terminate_backend(a.pid, 5000) FROM pg_stat_activity a JOIN pg_locks l ON l.pid = a.pid
		WHERE a.application_name IN ($1, $1 || ':k') AND l.locktype = 'advisory' AND l.granted
		  AND l.classid = ($2::bigint >> 32)::oid AND l.objid = ($2::bigint & 4294967295)::oid`,
		leader.ApplicationName(), leadership.LockKey).Scan(&ended))
	require.True(t, ended)
}

func TestAnAssignmentWhoseCommitLandedButWhoseAnswerWasLostIsReadBackNotRunTwice(t *testing.T) {
	t.Parallel()
	url := maintained.Database(t)
	observer := connect(t, url)
	_, err := observer.Exec(t.Context(), "LISTEN livewire") // the runs' changes, as livewire's triggers send them
	require.NoError(t, err)
	var mutex sync.Mutex
	armed := false
	var starting *pgx.Conn // the session that wrote the assignment's move, whose commit is held
	held := make(chan *withholding, 1)
	resumes := make(gate)
	close(resumes)
	application := testapplication.NewLeading(t, testapplication.LeadingOptions{
		URL: url, Events: &testapplication.Events{}, Wait: resumes.wait, WrapDial: withholdingConnections,
		BeforeStatement: func(connection *pgx.Conn, statement string) {
			mutex.Lock()
			defer mutex.Unlock()
			switch {
			case armed && strings.HasPrefix(statement, "-- name: MoveRun "):
				// The run's first move after its sandbox's creation is the assignment's; any other
				// session's commit (a fact's, a figure's) goes through untouched.
				armed, starting = false, connection
			case statement == "commit" && connection == starting:
				// The assignment's commit goes out; its answer is held back from the client.
				starting = nil
				socket := connection.PgConn().Conn().(*withholding) //nolint:forcetypeassert // the test's dialer made every connection
				socket.hold()
				held <- socket
			case statement == "rollback" && connection == starting:
				starting = nil // the move rolled back: no commit of it to hold
			}
		},
	})
	command := newHeldCommand()
	application.Execution.Sandboxes.SetScript(command.script)
	application.Execution.Sandboxes.OnCreate(func(model.Job) {
		mutex.Lock()
		defer mutex.Unlock()
		armed = true // the run's next move is the assignment's
	})
	_, commit := project(t, application)
	run := requestRef(t, application, commit)

	socket := testapplication.Receive(t, held, 30*time.Second, "the assignment's commit on the held socket")
	awaitRunState(t, observer, run, model.RunStateRunning) // the commit landed, seen from outside
	socket.fail()                                          // and only now the client loses its answer

	require.Equal(t, run, testapplication.Receive(t, command.started, time.Minute, "the run's start after the resume"), "the assignment that committed is read back once the server leads again")
	close(command.release)
	finished := awaitExecution(t, application, run)
	require.Equal(t, model.VerdictGreen, finished.Verdict)
	require.Equal(t, int32(1), command.executed.Load(), "executed once")
	require.Len(t, application.Execution.Sandboxes.Jobs(), 1)
	application.Events.AwaitFields(t, map[string]string{"name": "leadership.resume", "outcome": "success"}) // the loss paused, the drain settled
	execute := application.Events.AwaitFields(t, map[string]string{"name": "run.execute", "run.id": run.String()})
	require.Equal(t, 2, execute["run"].(map[string]any)["start_attempts"])
}

// awaitRunState waits on the observer's LISTEN for the run's changes until the record shows it in
// state: an event of the database, not a poll.
func awaitRunState(t *testing.T, observer *pgx.Conn, run uuid.UUID, state model.RunState) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second) // the read and the wait share it
	defer cancel()
	for {
		var current string
		require.NoError(t, observer.QueryRow(ctx, "SELECT state FROM runs WHERE id = $1", run).Scan(&current), "run %s never %s within 30 s", run, state)
		if current == string(state) {
			return
		}
		_, err := observer.WaitForNotification(ctx)
		require.NoError(t, err, "run %s stayed %s, never %s within 30 s", run, current, state)
	}
}

// withholdingConnections dials connections a test can make withhold the database's answers.
func withholdingConnections(dial pgconn.DialFunc) pgconn.DialFunc {
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		connection, err := dial(ctx, network, address)
		if err != nil {
			return nil, err
		}
		return &withholding{Conn: connection, failed: make(chan struct{})}, nil
	}
}

// withholding is a connection whose reads, once held, wait until the test fails them, and so does
// a read that was under way then: pgx leaves one behind on a connection whose write was slow (its
// background reader), which would hand the client the answer the test holds back.
type withholding struct {
	net.Conn
	held   atomic.Bool
	failed chan struct{}
}

func (c *withholding) hold() { c.held.Store(true) }

func (c *withholding) fail() { close(c.failed) }

func (c *withholding) Read(buffer []byte) (int, error) {
	if !c.held.Load() {
		if read, err := c.Conn.Read(buffer); !c.held.Load() {
			return read, err
		}
	}
	<-c.failed
	return 0, io.ErrUnexpectedEOF
}

// enteredReads says when a read of the connection begins.
type enteredReads struct {
	net.Conn
	entered chan struct{}
}

func (c enteredReads) Read(buffer []byte) (int, error) {
	c.entered <- struct{}{}
	return c.Conn.Read(buffer)
}

func TestAReadUnderWayWhenTheHoldBeginsHandsNothingOut(t *testing.T) {
	t.Parallel()
	client, database := net.Pipe()
	t.Cleanup(func() { _, _ = client.Close(), database.Close() })
	entered := make(chan struct{}, 1)
	connection := &withholding{Conn: enteredReads{Conn: client, entered: entered}, failed: make(chan struct{})}
	type answer struct {
		read int
		err  error
	}
	read := make(chan answer, 1)
	go func() {
		n, err := connection.Read(make([]byte, 16))
		read <- answer{n, err}
	}()
	<-entered

	connection.hold()
	_, err := database.Write([]byte("committed")) // returns once the read under way has taken it
	require.NoError(t, err)
	connection.fail()

	got := testapplication.Receive(t, read, time.Minute, "the read's end")
	require.ErrorIs(t, got.err, io.ErrUnexpectedEOF)
	require.Zero(t, got.read)
}

func TestAStartWhoseCommitTimedOutIsSettledByTheDrainBeforeItIsReadBack(t *testing.T) {
	t.Parallel()
	url := maintained.Database(t)
	test := connect(t, url)
	// The commit of the move to running is held in the database. The client's attempt runs into
	// its bound and its cancel request is lost, as on a network that dropped it, so the commit may
	// still land: its outcome is unknown, which is a loss (B81).
	holdCommits(t, test, "AFTER UPDATE ON runs", "NEW.state = 'running'")

	var mutex sync.Mutex
	created, moves := false, 0
	// waiters is what pg_locks showed of the held commit at the retry's move, before the lock went:
	// a session still waiting for lock 4242 is the held commit's, which the drain must have ended.
	waiters, looked := -1, error(nil)
	var unlocked error
	application := testapplication.NewLeading(t, testapplication.LeadingOptions{
		URL: url, Events: &testapplication.Events{}, WrapDial: dropCancelRequests,
		BeforeStatement: func(_ *pgx.Conn, statement string) {
			if !strings.HasPrefix(statement, "-- name: MoveRun") {
				return
			}
			mutex.Lock()
			defer mutex.Unlock()
			if !created {
				return // the intake's move to queued
			}
			moves++
			if moves == 2 {
				// The retry moves the run again, after the drain: whatever the first attempt's
				// session would have done is settled, so the lock may go now. Asserted on the test's
				// goroutine below, not here, on the server's.
				ctx := context.WithoutCancel(t.Context())
				waiters, looked = heldCommitWaiters(ctx, test)
				_, unlocked = test.Exec(ctx, "SELECT pg_advisory_unlock(4242)")
			}
		},
		// The bound ends the held commit's attempt; every other attempt (the retry's move and its
		// read back, the verdict) must fit it on a busy runner too, or it pauses the server once more
		// and the start takes a third attempt: 3 s, not the 300 ms that a loaded host overran.
		Execution: testapplication.ExecutionOptions{RecordAttemptTimeout: 3 * time.Second},
	})
	command := newHeldCommand()
	application.Execution.Sandboxes.SetScript(command.script)
	application.Execution.Sandboxes.OnCreate(func(model.Job) {
		mutex.Lock()
		defer mutex.Unlock()
		created = true // the moves from here on are the start's
	})
	_, commit := project(t, application)
	run := requestRef(t, application, commit)

	require.Equal(t, run, testapplication.Receive(t, command.started, time.Minute, "the run's start after the resume"))
	close(command.release)
	finished := awaitExecution(t, application, run)
	require.Equal(t, model.VerdictGreen, finished.Verdict, "not left running without an executor")
	require.Equal(t, int32(1), command.executed.Load())
	lost := application.Events.AwaitFields(t, map[string]string{"name": "leadership.lost", "leadership.cause": "unsettled"})
	require.Contains(t, fmt.Sprint(lost["leadership"]), "deadline exceeded", "a timed-out commit is a loss: the server pauses")
	mutex.Lock()
	defer mutex.Unlock()
	require.NoError(t, looked)
	require.NoError(t, unlocked)
	require.Zero(t, waiters, "the drain ended the unsettled commit's session before the start was read back and made again; the resumes: %v",
		application.Events.Matching("name", "leadership.resume"))
	execute := application.Events.AwaitFields(t, map[string]string{"name": "run.execute", "run.id": run.String()})
	require.Equal(t, 2, execute["run"].(map[string]any)["start_attempts"], "the move read back after the drain, then made again")
}

// dropCancelRequests loses every cancel request on its way to the database.
func dropCancelRequests(dial pgconn.DialFunc) pgconn.DialFunc {
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		connection, err := dial(ctx, network, address)
		if err != nil {
			return nil, err
		}
		return &cancelDropping{Conn: connection}, nil
	}
}

// cancelDropping is a connection that swallows a cancel request (code 80877102) and then reads
// the end the database would have answered.
type cancelDropping struct {
	net.Conn
	dropped bool
}

func (c *cancelDropping) Write(message []byte) (int, error) {
	if len(message) >= 8 && binary.BigEndian.Uint32(message[4:8]) == 80877102 {
		c.dropped = true
		return len(message), nil
	}
	return c.Conn.Write(message)
}

func (c *cancelDropping) Read(buffer []byte) (int, error) {
	if c.dropped {
		return 0, io.EOF
	}
	return c.Conn.Read(buffer)
}

// holdCommits makes the commit of every transaction that fired event on a row matching when wait
// in the database for the advisory lock 4242, which connection takes: a deferred trigger takes it
// at the commit, after the client sent it. Unlocking 4242 on connection lets them go.
func holdCommits(t *testing.T, connection *pgx.Conn, event, when string) {
	t.Helper()
	_, err := connection.Exec(t.Context(), `
		CREATE FUNCTION hold_the_commit() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN PERFORM pg_advisory_xact_lock(4242); RETURN NULL; END $$;
		CREATE CONSTRAINT TRIGGER hold_the_commit `+event+` DEFERRABLE INITIALLY DEFERRED
			FOR EACH ROW WHEN (`+when+`) EXECUTE FUNCTION hold_the_commit();
		SELECT pg_advisory_lock(4242);`)
	require.NoError(t, err)
}

// commitCanceller dials connections that end a context the test armed right after they sent a
// commit: a client whose context ends while the database has not answered, so the commit's
// outcome is unknown.
type commitCanceller struct {
	cancel atomic.Pointer[context.CancelFunc]
}

// arm makes the next commit sent end cancel's context.
func (c *commitCanceller) arm(cancel context.CancelFunc) { c.cancel.Store(&cancel) }

func (c *commitCanceller) wrap(dial pgconn.DialFunc) pgconn.DialFunc {
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		connection, err := dial(ctx, network, address)
		if err != nil {
			return nil, err
		}
		return &cancellingConnection{Conn: connection, owner: c}, nil
	}
}

type cancellingConnection struct {
	net.Conn
	owner *commitCanceller
}

func (c *cancellingConnection) Write(message []byte) (int, error) {
	written, err := c.Conn.Write(message)
	if len(message) > 0 && message[0] == 'Q' && bytes.Contains(message, []byte("commit\x00")) {
		if cancel := c.owner.cancel.Swap(nil); cancel != nil {
			(*cancel)()
		}
	}
	return written, err
}

// neverFires is an AfterFunc whose deadlines never fall due: a waiting run keeps waiting.
func neverFires(time.Duration, func()) func() bool { return func() bool { return true } }

// requestPushed requests a run without a ref: it waits for its push.
func requestPushed(t *testing.T, application *testapplication.Application) *api.RequestedRunItem {
	t.Helper()
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	return requested
}

// The establishment's reconciliation runs before the server leads (B81): a waiting run whose push
// landed but was never taken is queued by it, on its own admitted and fenced context, without a
// wait for the leader it is establishing (B66).
func TestAWaitingRunWhosePushLandedIsQueuedByTheResume(t *testing.T) {
	t.Parallel()
	url := maintained.Database(t)
	observer := connect(t, url)
	resumes := make(gate)
	// What the record says at each confirmation: the dispatcher confirms after it read the record
	// and wrote what follows from it, so no confirmation of the resume finds a waiting run (B162).
	confirming, waiting := connect(t, url), atomic.Int64{}
	application := testapplication.NewLeading(t, testapplication.LeadingOptions{
		URL: url, Events: &testapplication.Events{}, Wait: resumes.wait, Execution: testapplication.ExecutionOptions{AfterFunc: neverFires, Confirm: func(ctx context.Context) error {
			var count int64
			if err := confirming.QueryRow(ctx, "SELECT count(*) FROM runs WHERE state = 'waiting'").Scan(&count); err != nil {
				return err
			}
			waiting.Store(count)
			return nil
		}},
	})
	projectID, _ := project(t, application)
	requested := requestPushed(t, application)
	pushDirectly(t, application, projectID, requested.RefName)

	terminateLockSession(t, observer, application.Leader)
	awaitLeaderState(t, application.Leader, leadership.StatePaused)
	testapplication.Send(t, resumes, struct{}{}, time.Minute, "resumes")
	awaitLeaderState(t, application.Leader, leadership.StateLeading)
	require.Equal(t, model.VerdictGreen, awaitExecution(t, application, requested.ID).Verdict, "the resume queued the run, then it ran")
	reconciled := application.Events.AwaitFields(t, map[string]string{"name": "leadership.reconcile", "reconcile.first": "false"})
	require.Equal(t, 1, reconciled["reconcile"].(map[string]any)["waiting_queued"])
	require.Zero(t, waiting.Load(), "confirmed only after the read")
}

func TestAWaitingRunWhosePushLandedIsQueuedAtTheStart(t *testing.T) {
	t.Parallel()
	options := testapplication.LeadingOptions{
		URL: maintained.Database(t), Events: &testapplication.Events{}, Installation: uuid.New(),
		Execution: testapplication.ExecutionOptions{AfterFunc: neverFires, DataDirectory: t.TempDir()},
	}
	first := testapplication.NewLeading(t, options)
	projectID, _ := project(t, first)
	requested := requestPushed(t, first)
	pushDirectly(t, first, projectID, requested.RefName)
	first.Stop() // the server ends before it took the push

	options.Events = &testapplication.Events{}
	restarted := testapplication.NewLeading(t, options) // it leads once its start's reconciliation completed
	require.Equal(t, model.VerdictGreen, awaitExecution(t, restarted, requested.ID).Verdict, "the start queued the run, then it ran")
	reconciled := restarted.Events.AwaitFields(t, map[string]string{"name": "startup.reconcile"})
	require.Equal(t, 1, reconciled["reconcile"].(map[string]any)["waiting_queued"])
}

// pausingAccept takes the server's database away once the push is accepted, before its run is
// queued.
type pausingAccept struct {
	*git.Repositories
	pause func()
}

func (r pausingAccept) Accept(ctx context.Context, project, run uuid.UUID, snapshot model.Snapshot, base bool) error {
	err := r.Repositories.Accept(ctx, project, run, snapshot, base)
	r.pause()
	return err
}

func TestAClientPushThatMeetsAPauseWaitsForTheResume(t *testing.T) {
	t.Parallel()
	url := maintained.Database(t)
	observer := connect(t, url)
	resumes := make(gate)
	var application *testapplication.Application
	var armed atomic.Bool
	paused := make(chan struct{})
	application = testapplication.NewLeading(t, testapplication.LeadingOptions{
		URL: url, Events: &testapplication.Events{}, Wait: resumes.wait,
		Execution: testapplication.ExecutionOptions{Idle: true, IntakeRemote: func(remote *git.Repositories) service.Remote {
			return pausingAccept{Repositories: remote, pause: func() {
				if armed.Swap(false) {
					terminateLockSession(t, observer, application.Leader)
					awaitLeaderState(t, application.Leader, leadership.StatePaused)
					close(paused)
				}
			}}
		}},
	})
	project(t, application)
	requested := requestPushed(t, application)
	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", "package main\n")
	armed.Store(true)
	pushed := make(chan error, 1)
	go func() {
		output, err := caller.Push(application.Server.URL+"/git/builder.git", requested.ID.String(), *requested.PushToken, caller.Snapshot()+":"+requested.RefName)
		pushed <- errors.Join(err, errorOf(err, output))
	}()

	testapplication.Receive(t, paused, time.Minute, "the pause")
	var state string
	require.NoError(t, observer.QueryRow(t.Context(), "SELECT state FROM runs WHERE id = $1", requested.ID).Scan(&state))
	require.Equal(t, string(model.RunStateWaiting), state, "a paused server writes nothing (B81)")
	testapplication.Send(t, resumes, struct{}{}, time.Minute, "resumes")
	require.NoError(t, testapplication.Receive(t, pushed, time.Minute, "the push's answer"), "the push waited for the resume")
	queued, err := application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateQueued, queued.State)
}

// errorOf is git's output as an error when the push failed.
func errorOf(err error, output string) error {
	if err == nil {
		return nil
	}
	return errors.New(output)
}

// A commit of the intake that runs into its bound has an unknown outcome and pauses the server like
// the executor's (B81):
// the resume's drain settles it before anything reads it back.
func TestAQueueWhoseCommitHasNoAnswerPausesTheServer(t *testing.T) {
	t.Parallel()
	url := maintained.Database(t)
	observer := connect(t, url)
	resumes := make(gate)
	application := testapplication.NewLeading(t, testapplication.LeadingOptions{
		URL: url, Events: &testapplication.Events{}, Wait: resumes.wait, Execution: testapplication.ExecutionOptions{Idle: true},
	})
	projectID, _ := project(t, application)
	requested := requestPushed(t, application)
	pushDirectly(t, application, projectID, requested.RefName)
	run, err := application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	holdCommits(t, observer, "AFTER UPDATE ON runs", "NEW.state = 'queued'")

	// The commit runs into the taking's bound (its caller's deadline): its outcome is unknown.
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, err = application.Execution.Intake.Reconcile(ctx, *run)
	require.Error(t, err)
	require.Equal(t, leadership.StatePaused, leaderState(application.Leader), "paused before the queue's error returned")
	application.Events.AwaitFields(t, map[string]string{"name": "leadership.lost", "leadership.cause": "unsettled"})

	testapplication.Send(t, resumes, struct{}{}, time.Minute, "resumes")
	awaitLeaderState(t, application.Leader, leadership.StateLeading)
	var state string
	require.NoError(t, observer.QueryRow(t.Context(), "SELECT state FROM runs WHERE id = $1", run.ID).Scan(&state))
	require.Equal(t, string(model.RunStateWaiting), state, "the drain ended the held commit before the server led again")
	_, err = observer.Exec(t.Context(), "SELECT pg_advisory_unlock(4242)")
	require.NoError(t, err)
	taken, err := application.Execution.Intake.Reconcile(t.Context(), *run)
	require.NoError(t, err)
	require.True(t, taken.Decided(), "the push is taken again, its ref kept")
}

// A mutation of the API whose commit runs into its bound pauses the server too (B81).
func TestAMutationWhoseCommitRunsIntoItsBoundPausesTheServer(t *testing.T) {
	t.Parallel()
	url := maintained.Database(t)
	observer := connect(t, url)
	resumes := make(gate)
	application := testapplication.NewLeading(t, testapplication.LeadingOptions{
		URL: url, Events: &testapplication.Events{}, Wait: resumes.wait, Execution: testapplication.ExecutionOptions{Idle: true},
	})
	holdCommits(t, observer, "AFTER INSERT ON projects", "true")
	// The mutation's bound starts at its commit: a second from whenever the commit asks, so a loaded
	// host's slow insert never ends the mutation before the commit it must run into (B81).
	// Under a real bound of 30 s: a hang before the commit fails the call, not go test's alarm.
	parent, cancel := context.WithTimeout(adminContext(t, application), 30*time.Second)
	defer cancel()
	ctx := boundAtCommit{Context: parent, bound: time.Second}

	_, _, err := application.Engine.Call(ctx, createProject())
	require.Error(t, err)
	require.Equal(t, leadership.StatePaused, leaderState(application.Leader), "paused before the mutation's error returned")
	application.Events.AwaitFields(t, map[string]string{"name": "leadership.lost", "leadership.cause": "unsettled"})

	testapplication.Send(t, resumes, struct{}{}, time.Minute, "resumes")
	awaitLeaderState(t, application.Leader, leadership.StateLeading)
	var projects int
	require.NoError(t, observer.QueryRow(t.Context(), "SELECT count(*) FROM projects").Scan(&projects))
	require.Zero(t, projects, "the drain ended the held commit before the server led again")
}

// boundAtCommit is a context whose deadline lies bound after whenever it is asked, never past its
// parent's: the commit's bound (database.CommitContext reads the deadline at the commit) starts
// with the commit, and the steps before it run under the parent's real bound only. A context
// derived from it asks the deadline too, so a later bound it asks for is cut to the parent's.
type boundAtCommit struct {
	context.Context //nolint:containedctx // a context that answers its own deadline
	bound           time.Duration
}

func (b boundAtCommit) Deadline() (time.Time, bool) {
	deadline := time.Now().Add(b.bound)
	if parent, bounded := b.Context.Deadline(); bounded && parent.Before(deadline) {
		deadline = parent
	}
	return deadline, true
}

// A socket's unit runs on the socket's context, which its close ends; a mutation whose socket
// closes during its commit still commits (database.CommitContext), and the server keeps leading.
func TestAMutationWhoseSocketClosesDuringItsCommitLeavesTheServerLeading(t *testing.T) {
	t.Parallel()
	url := maintained.Database(t)
	observer := connect(t, url)
	var canceller commitCanceller
	application := testapplication.NewLeading(t, testapplication.LeadingOptions{
		URL: url, Events: &testapplication.Events{}, WrapDial: canceller.wrap, Execution: testapplication.ExecutionOptions{Idle: true},
	})
	holdCommits(t, observer, "AFTER INSERT ON projects", "true")
	// the start's rollup pass commits a transaction per day of the retention (B118): the canceller
	// is armed after it, so the commit it catches is the mutation's
	application.Events.Await(t, "name", "facts.roll_up")
	ctx, cancel := context.WithCancel(adminContext(t, application))
	defer cancel()
	canceller.arm(cancel) // the socket closes once the commit went out
	called := make(chan error, 1)
	go func() {
		_, _, err := application.Engine.Call(ctx, createProject())
		called <- err
	}()
	awaitCancelled(ctx, t)
	_, err := observer.Exec(t.Context(), "SELECT pg_advisory_unlock(4242)")
	require.NoError(t, err)

	require.NoError(t, testapplication.Receive(t, called, 30*time.Second, "the mutation's answer"), "the mutation answers: its commit landed")
	var projects int
	require.NoError(t, observer.QueryRow(t.Context(), "SELECT count(*) FROM projects").Scan(&projects))
	require.Equal(t, 1, projects, "the commit ran on to its answer")
	require.Equal(t, leadership.StateLeading, leaderState(application.Leader))
	require.Empty(t, application.Events.Matching("name", "leadership.lost"))
}

// A read runs on the request's context, which a client that drops the request ends; a read cut
// during its commit leaves the server leading.
func TestAReadWhoseClientGoesDuringItsCommitLeavesTheServerLeading(t *testing.T) {
	t.Parallel()
	var canceller commitCanceller
	application := testapplication.NewLeading(t, testapplication.LeadingOptions{
		URL: maintained.Database(t), Events: &testapplication.Events{}, WrapDial: canceller.wrap, Execution: testapplication.ExecutionOptions{Idle: true},
	})
	application.Events.Await(t, "name", "facts.roll_up") // its day commits are not the read's (B118)
	ctx, cancel := context.WithCancel(adminContext(t, application))
	defer cancel()
	canceller.arm(cancel) // the client goes once the read's commit went out

	_, _ = application.Engine.Read(ctx, livewire.ReadRequest{Target: "projects", Source: livewire.MapSource{}})
	require.Error(t, ctx.Err(), "the read's commit was sent")
	require.Equal(t, leadership.StateLeading, leaderState(application.Leader))
	require.Empty(t, application.Events.Matching("name", "leadership.lost"))
}

func adminContext(t *testing.T, application *testapplication.Application) context.Context {
	t.Helper()
	admin, err := application.Keys.Authenticate(t.Context(), testapplication.AdminKey)
	require.NoError(t, err)
	return auth.WithIdentity(t.Context(), actor.IdentityOf(*admin))
}

func createProject() livewire.CallRequest {
	return livewire.CallRequest{
		Target: "createProject", Source: livewire.MapSource{},
		Body: []byte(`{"name":"builder","image":"example.com/sandbox:1","recipes":[{"name":"check","command":["true"],"timeoutSeconds":60,"kind":"check"}]}`),
	}
}

// awaitCancelled waits until ctx ended.
func awaitCancelled(ctx context.Context, t *testing.T) {
	t.Helper()
	select {
	case <-ctx.Done():
	case <-time.After(30 * time.Second):
		t.Fatal("the commit never went out")
	}
}

func leaderState(leader *leadership.Leader) leadership.State {
	current, _ := leader.State()
	return current
}

func TestAPausedDispatcherLooksNothingUpUntilItResumes(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	answers := newAnswerProject(t, application)
	commit := answers.commit("package main\n")
	require.Equal(t, model.VerdictGreen, answers.executed("check", commit).Verdict)

	dispatcher := application.Execution.Dispatcher
	dispatcher.Pause()
	run := answers.request("check", commit, false)
	queued, err := application.Runs.ByID(t.Context(), run)
	require.NoError(t, err)
	dispatcher.OfferQueued(t.Context(), *queued) // as its change does, whenever the feed brings it
	waiting, started := dispatcher.LookupOf(run)
	require.True(t, waiting, "the lookup waits in its order")
	require.False(t, started, "no lookup reads or writes the record while paused (B81)")

	application.Resume(t, application.Execution.Dispatcher)
	answered := awaitAnswer(t, application, run)
	require.Equal(t, model.RunStateFinished, answered.State)
	require.NotNil(t, answered.AnsweredFrom, "the resume starts the lookup that waited")
	require.Zero(t, jobsOf(application, run))
}

func TestTheEndOfALogWhoseVerdictCommittedBeforeAPauseWaitsForTheResume(t *testing.T) {
	t.Parallel()
	url := maintained.Database(t)
	observer := connect(t, url)
	resumes := make(gate)
	application := testapplication.NewLeading(t, testapplication.LeadingOptions{URL: url, Events: &testapplication.Events{}, Wait: resumes.wait})
	_, commit := project(t, application)
	run := requestRef(t, application, commit)
	require.Equal(t, model.VerdictGreen, awaitExecution(t, application, run).Verdict) // the verdict committed
	reader, err := application.Execution.LogService.Follow(t.Context(), run)
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()

	terminateLockSession(t, observer, application.Leader)
	awaitLeaderState(t, application.Leader, leadership.StatePaused)
	bounded, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	_, err = reader.Ended(bounded)
	require.ErrorIs(t, err, context.DeadlineExceeded, "the end frame waits for the resume; its socket stays (B72, B81)")

	ended := make(chan service.LogEnding, 1)
	go func() {
		current, err := reader.Ended(context.WithoutCancel(t.Context()))
		assert.NoError(t, err)
		ended <- current
	}()
	testapplication.Send(t, resumes, struct{}{}, time.Minute, "resumes")
	require.Equal(t, model.VerdictGreen, testapplication.Receive(t, ended, time.Minute, "the reader's end after the resume").Verdict, "and gets the verdict once the server leads again")
}

func TestAResumeWhoseAttemptEndedLeavesTheDispatcherPaused(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	_, commit := project(t, application)
	dispatcher := application.Execution.Dispatcher
	dispatcher.Pause()
	given, giveUp := context.WithCancel(t.Context())
	giveUp() // the leadership's attempt ended: its bound, or the lock session went
	require.ErrorIs(t, dispatcher.Resume(given), context.Canceled, "Resume answers once the attempt's work stopped")

	run := requestRef(t, application, commit)
	queued, err := application.Runs.ByID(t.Context(), run)
	require.NoError(t, err)
	dispatcher.OfferQueued(t.Context(), *queued)
	_, started := dispatcher.LookupOf(run)
	require.False(t, started, "a given-up attempt dispatches nothing (B81)")

	application.Resume(t, dispatcher)
	require.Equal(t, model.VerdictGreen, awaitExecution(t, application, run).Verdict)
}

// A subscribe with an inline filter saves the filter in a transaction of livewire's own, on the
// socket's context; a socket that closes during that commit leaves the server leading
// (database.NewFilterStore, B81).
func TestAFilteredSubscribeWhoseSocketClosesDuringItsCommitLeavesTheServerLeading(t *testing.T) {
	t.Parallel()
	url := maintained.Database(t)
	observer := connect(t, url)
	application := testapplication.NewLeading(t, testapplication.LeadingOptions{
		URL: url, Events: &testapplication.Events{}, Execution: testapplication.ExecutionOptions{Idle: true},
	})
	holdCommits(t, observer, "AFTER INSERT ON livewire_filters", "true")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	_, err := application.Client(t, testapplication.AdminKey).SubscribeRuns(ctx, apiclient.RunsListQuery{Filter: &apiclient.RunsFilter{Search: "builder"}})
	require.NoError(t, err)
	awaitHeldCommit(t, observer)

	cancel() // the only subscription ends: the client closes its socket
	application.Events.AwaitFields(t, map[string]string{"livewire.kind": "close"})
	_, err = observer.Exec(t.Context(), "SELECT pg_advisory_unlock(4242)")
	require.NoError(t, err)
	awaitFilters(t, observer, 1)
	require.Equal(t, leadership.StateLeading, leaderState(application.Leader))
	require.Empty(t, application.Events.Matching("name", "leadership.lost"))
}

// heldCommitWaiters counts the sessions of connection's database that wait for holdCommits'
// advisory lock 4242. pg_locks shows the locks of every database of the server, and the tests that
// hold commits in parallel each wait on 4242 in a database of their own: only the database's own
// waiters count, and only the one-key lock (classid 0, objid 4242, objsubid 1), not the two-key
// lock (0, 4242), which pg_locks shows with objsubid 2.
func heldCommitWaiters(ctx context.Context, connection *pgx.Conn) (int, error) {
	var waiters int
	err := connection.QueryRow(ctx, `SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted
		AND classid = 0 AND objid = 4242 AND objsubid = 1
		AND database = (SELECT oid FROM pg_database WHERE datname = current_database())`).Scan(&waiters)
	return waiters, err
}

// The held commit's waiters are the test's database's own: a waiter on 4242 in another database of
// the shared server, on the two-key lock (0, 4242) or on the one-key lock 1<<32 + 4242 in its own,
// is none.
func TestTheHeldCommitsWaitersAreTheDatabasesOwn(t *testing.T) {
	t.Parallel()
	own, other := maintained.Database(t), maintained.Database(t)
	observer := connect(t, own)
	wait(t, other, "pg_advisory_lock(4242)")
	wait(t, own, "pg_advisory_lock(0, 4242)")
	wait(t, own, "pg_advisory_lock(4294971538)") // 1<<32 + 4242: classid 1, objid 4242
	waiters, err := heldCommitWaiters(t.Context(), observer)
	require.NoError(t, err)
	require.Zero(t, waiters)

	wait(t, own, "pg_advisory_lock(4242)")
	waiters, err = heldCommitWaiters(t.Context(), observer)
	require.NoError(t, err)
	require.Equal(t, 1, waiters)
}

// wait takes lock in url's database on one session and lets another wait for it until the test
// ends, and returns once that session waits.
func wait(t *testing.T, url, lock string) {
	t.Helper()
	holder, waiter := connect(t, url), connect(t, url)
	_, err := holder.Exec(t.Context(), "SELECT "+lock)
	require.NoError(t, err)
	var pid int
	require.NoError(t, waiter.QueryRow(t.Context(), "SELECT pg_backend_pid()").Scan(&pid))
	waited := make(chan error, 1)
	go func() {
		_, err := waiter.Exec(context.WithoutCancel(t.Context()), "SELECT "+lock)
		waited <- err
	}()
	t.Cleanup(func() {
		_, err := holder.Exec(context.WithoutCancel(t.Context()), "SELECT pg_advisory_unlock_all()")
		require.NoError(t, err)
		require.NoError(t, <-waited)
	})
	require.Eventually(t, func() bool {
		var waiting bool
		err := holder.QueryRow(t.Context(), "SELECT EXISTS (SELECT FROM pg_locks WHERE locktype = 'advisory' AND NOT granted AND pid = $1)", pid).Scan(&waiting)
		return assert.NoError(t, err) && waiting
	}, 30*time.Second, 10*time.Millisecond, "no session waits for %s", lock)
}

// awaitHeldCommit waits until a commit waits for the advisory lock 4242 of holdCommits in the
// test's database (pg_locks shows every database's locks).
func awaitHeldCommit(t *testing.T, observer *pgx.Conn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second) // the look's queries too
	defer cancel()
	for {
		waiters, err := heldCommitWaiters(ctx, observer)
		require.NoError(t, err, "no commit waits within 30 s")
		if waiters > 0 {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal("no commit waits")
		case <-time.After(10 * time.Millisecond): //nolint:forbidigo // the database has no event for a lock wait
		}
	}
}

// awaitFilters waits until the record holds count stored filters.
func awaitFilters(t *testing.T, observer *pgx.Conn, count int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second) // the look's queries too
	defer cancel()
	for {
		var stored int
		require.NoError(t, observer.QueryRow(ctx, "SELECT count(*) FROM livewire_filters").Scan(&stored), "%d filters not stored within 30 s", count)
		if stored == count {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("%d filters stored, not %d", stored, count)
		case <-time.After(10 * time.Millisecond): //nolint:forbidigo // a commit of another session has no event here
		}
	}
}

// A REST save of a filter runs on the request's context, which a client that drops the request
// ends; one dropped during the save's commit leaves the server leading (database.NewFilterStore).
func TestAFilterSaveWhoseClientGoesDuringItsCommitLeavesTheServerLeading(t *testing.T) {
	t.Parallel()
	url := maintained.Database(t)
	observer := connect(t, url)
	application := testapplication.NewLeading(t, testapplication.LeadingOptions{
		URL: url, Events: &testapplication.Events{}, Execution: testapplication.ExecutionOptions{Idle: true},
	})
	holdCommits(t, observer, "AFTER INSERT ON livewire_filters", "true")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	client, gone := droppedRequests(t, application)
	saved := make(chan error, 1)
	go func() {
		_, err := client.SaveFilter(ctx, &livewire.FilterRequest{
			Resource: "runs", Name: "mine", Filter: []byte(`{"search":"builder"}`),
		})
		saved <- err
	}()
	awaitHeldCommit(t, observer)

	cancel() // the client drops the request
	require.Error(t, testapplication.Receive(t, saved, 30*time.Second, "the dropped save's answer"))
	// The server notices the dropped connection by its own read of it, and then ends the request.
	testapplication.Receive(t, gone, testapplication.AwaitDeadline, "the server's end of the dropped request")
	time.Sleep(200 * time.Millisecond) //nolint:forbidigo // a commit bound to the request would react now, and nothing says it did not
	_, err := observer.Exec(t.Context(), "SELECT pg_advisory_unlock(4242)")
	require.NoError(t, err)
	awaitFilters(t, observer, 1)
	require.Equal(t, leadership.StateLeading, leaderState(application.Leader))
	require.Empty(t, application.Events.Matching("name", "leadership.lost"))
}

// A paused leader keeps its agents' connections (B81) and closes a new dial with 4503: it is not
// the leader now (B82).
func TestAPausedLeaderKeepsItsAgentsAndRefusesANewDialWith4503(t *testing.T) {
	t.Parallel()
	url := maintained.Database(t)
	observer := connect(t, url)
	resumes := make(gate)
	application := testapplication.NewLeading(t, testapplication.LeadingOptions{
		URL: url, Events: &testapplication.Events{}, Wait: resumes.wait, Execution: testapplication.ExecutionOptions{Idle: true},
	})
	keyID, key := application.IssueAgentKey(t, "agent-1")
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	welcome := agent.Hello(testapplication.NewHello())
	require.Equal(t, application.Leader.Epoch(), welcome.Epoch)

	terminateLockSession(t, observer, application.Leader)
	awaitLeaderState(t, application.Leader, leadership.StatePaused)
	require.Equal(t, protocol.CloseNotLeader, application.DialAgent(t, testapplication.AgentDial{Key: key}).AwaitClose())
	require.Equal(t, protocol.CloseNotLeader, application.DialAgent(t, testapplication.AgentDial{Key: "bld_unknown", Subprotocols: []string{"builder-agent.1"}}).AwaitClose(),
		"the leadership is checked first, before the key and the version")
	require.True(t, application.Agents.Current(keyID, welcome.Generation), "the connection stays through the pause")

	testapplication.Send(t, resumes, struct{}{}, time.Minute, "resumes")
	awaitLeaderState(t, application.Leader, leadership.StateLeading)
	again := application.DialAgent(t, testapplication.AgentDial{Key: key})
	require.Equal(t, welcome.Generation+1, again.Hello(testapplication.NewHello()).Generation, "admitted again once the server leads")
}

// A disconnect during a pause is lost to the record; the resume marks every agent without a
// current connection disconnected, so the live resource agents does not show it connected for
// good (B82).
func TestAnAgentThatLeftDuringAPauseIsMarkedDisconnectedAtTheResume(t *testing.T) {
	t.Parallel()
	url := maintained.Database(t)
	observer := connect(t, url)
	resumes := make(gate)
	application := testapplication.NewLeading(t, testapplication.LeadingOptions{
		URL: url, Events: &testapplication.Events{}, Wait: resumes.wait, Execution: testapplication.ExecutionOptions{Idle: true},
	})
	keyID, key := application.IssueAgentKey(t, "agent-1")
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(testapplication.NewHello())

	terminateLockSession(t, observer, application.Leader)
	awaitLeaderState(t, application.Leader, leadership.StatePaused)
	require.NoError(t, agent.Connection.Close()) // the agent goes while the record is out of reach
	require.Eventually(t, func() bool { return !application.Agents.Current(keyID, 1) }, 10*time.Second, 10*time.Millisecond)
	var disconnected *time.Time
	require.NoError(t, observer.QueryRow(t.Context(), "SELECT disconnected_at FROM agents WHERE key_id = $1", keyID).Scan(&disconnected))
	require.Nil(t, disconnected, "the paused server wrote nothing")

	testapplication.Send(t, resumes, struct{}{}, time.Minute, "resumes")
	awaitLeaderState(t, application.Leader, leadership.StateLeading)
	application.Events.AwaitFields(t, map[string]string{"name": "agent.reconcile", "outcome": "success", "agents.marked_disconnected": "1"})
	require.NoError(t, observer.QueryRow(t.Context(), "SELECT disconnected_at FROM agents WHERE key_id = $1", keyID).Scan(&disconnected))
	require.NotNil(t, disconnected, "the resume marked it")
	var audited int
	require.NoError(t, observer.QueryRow(t.Context(), "SELECT count(*) FROM livewire_audit WHERE mutation = 'disconnectAgent' AND parameters->>'agent' = $1", keyID.String()).Scan(&audited))
	require.Equal(t, 1, audited, "with its audit row")
}

// The dispatcher confirms the leadership after it read the record and before it dispatches: a
// confirmation that fails fails the resume, and the next one tries again (B162).
func TestAResumeDispatchesOnlyAfterItsConfirmation(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	application := testapplication.NewLeading(t, testapplication.LeadingOptions{
		URL: maintained.Database(t), Events: &testapplication.Events{},
		Wait: func(context.Context, int) error { return nil },
		Execution: testapplication.ExecutionOptions{Confirm: func(context.Context) error {
			if calls.Add(1) == 1 {
				return errors.New("no second instance")
			}
			return nil
		}},
	})
	require.NoError(t, application.Leader.Available())
	require.Equal(t, int32(2), calls.Load(), "the first establishment failed with it")
}

// droppedRequests serves application's handler on a server of the test's own, and answers its
// client and what hears that the context of a request that saves ended: with its handler held, only
// its client's going ends it.
func droppedRequests(t *testing.T, application *testapplication.Application) (*apiclient.Client, <-chan struct{}) {
	t.Helper()
	gone := make(chan struct{})
	var once sync.Once
	served := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodGet {
			defer context.AfterFunc(request.Context(), func() { once.Do(func() { close(gone) }) })()
		}
		application.Handler.ServeHTTP(writer, request)
	}))
	t.Cleanup(served.Close)
	dropped, err := apiclient.New(&client.Options{BaseURL: served.URL + controller.BasePath, APIKey: testapplication.AdminKey, HTTP: served.Client()})
	require.NoError(t, err)
	return dropped, gone
}
