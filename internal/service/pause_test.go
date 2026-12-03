package service_test

import (
	"context"
	"io"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/internal/testdatabase"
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
	database := testdatabase.NewRestartable(t)
	resumes := make(gate)
	application := testapplication.NewLeading(t, testapplication.LeadingOptions{URL: database.URL(), Events: &testapplication.Events{}, Wait: resumes.wait})
	command := newHeldCommand()
	application.Execution.Sandboxes.SetScript(command.script)
	_, commit := project(t, application)
	run := requestRef(t, application, commit)
	require.Equal(t, run, <-command.started)

	// The database restarts under the running run: every session ends, the leader pauses.
	database.Stop(t)
	awaitLeaderState(t, application.Leader, leadership.StatePaused)
	database.Start(t)
	close(resumes) // every attempt to resume may go now
	awaitLeaderState(t, application.Leader, leadership.StateLeading)
	// The leader reconciled while the command still ran; it ends now, with its verdict.
	close(command.release)

	finished := awaitExecution(t, application, run)
	require.Equal(t, model.RunStateFinished, finished.State, "the run kept its execution across the restart")
	require.Equal(t, model.VerdictGreen, finished.Verdict)
	require.Equal(t, int32(1), command.executed.Load(), "executed once")
	require.Len(t, application.Execution.Sandboxes.Jobs(), 1)
	log := readLog(t, application, run)
	require.Contains(t, log, "before the database went\nafter the database went\n", "with its whole log")
	reconciled := application.Events.Await(t, "name", "leadership.reconcile")
	require.Equal(t, 1, reconciled["reconcile"].(map[string]any)["executing"], "the reconciliation left the executing run alone")
}

func TestAnAssignmentInFlightAcrossAPauseHasEndedBeforeTheResumedLeaderReconciles(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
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
	assignment := <-inFlight

	// The leader loses its lock session while the assignment's commit is in flight.
	terminateLockSession(t, observer, application.Leader)
	awaitLeaderState(t, application.Leader, leadership.StatePaused)
	resumes <- struct{}{}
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

	require.Equal(t, run, <-command.started, "the assignment is made again")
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
func terminateLockSession(t *testing.T, connection *pgx.Conn, leader *leadership.Leader) {
	t.Helper()
	var ended bool
	require.NoError(t, connection.QueryRow(t.Context(), `SELECT pg_terminate_backend(a.pid, 5000) FROM pg_stat_activity a JOIN pg_locks l ON l.pid = a.pid
		WHERE a.application_name = $1 AND l.locktype = 'advisory' AND l.granted
		  AND l.classid = ($2::bigint >> 32)::oid AND l.objid = ($2::bigint & 4294967295)::oid`,
		leader.ApplicationName(), leadership.LockKey).Scan(&ended))
	require.True(t, ended)
}

// readLog is the run's log file as the server keeps it.
func readLog(t *testing.T, application *testapplication.Application, run uuid.UUID) string {
	t.Helper()
	content, err := os.ReadFile(application.Execution.Logs.Path(run))
	require.NoError(t, err)
	return string(content)
}

func TestAnAssignmentWhoseCommitWasLostIsReadBackNotRunTwice(t *testing.T) {
	t.Parallel()
	var mutex sync.Mutex
	armed := false
	resumes := make(gate)
	close(resumes)
	application := testapplication.NewLeading(t, testapplication.LeadingOptions{
		URL: postgres.Database(t), Events: &testapplication.Events{}, Wait: resumes.wait,
		BeforeStatement: func(connection *pgx.Conn, statement string) {
			mutex.Lock()
			defer mutex.Unlock()
			if statement == "commit" && armed {
				// The move to running commits in the database, and its answer is lost: the socket
				// reads nothing more, as when the database's host goes after the commit.
				armed = false
				require.NoError(t, connection.PgConn().Conn().SetReadDeadline(time.Now()))
			}
		},
	})
	command := newHeldCommand()
	application.Execution.Sandboxes.SetScript(command.script)
	application.Execution.Sandboxes.OnCreate(func(model.Job) {
		mutex.Lock()
		defer mutex.Unlock()
		armed = true // the next commit is the assignment's
	})
	_, commit := project(t, application)
	run := requestRef(t, application, commit)

	require.Equal(t, run, <-command.started, "the assignment that committed is read back once the leader leads again")
	close(command.release)
	finished := awaitExecution(t, application, run)
	require.Equal(t, model.VerdictGreen, finished.Verdict)
	require.Equal(t, int32(1), command.executed.Load(), "executed once")
	require.Len(t, application.Execution.Sandboxes.Jobs(), 1)
	application.Events.Await(t, "name", "leadership.lost") // the lost answer paused the server (B81: any write)
}
