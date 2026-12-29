package service_test

import (
	"bytes"
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
)

// dialled are the pool's connections, for a test to break them.
type dialled struct {
	mutex       sync.Mutex
	connections []net.Conn
	refusing    bool
}

func (d *dialled) wrap(dial pgconn.DialFunc) pgconn.DialFunc {
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		d.mutex.Lock()
		refusing := d.refusing
		d.mutex.Unlock()
		if refusing {
			return nil, net.ErrClosed
		}
		connection, err := dial(ctx, network, address)
		if err == nil {
			d.mutex.Lock()
			d.connections = append(d.connections, connection)
			d.mutex.Unlock()
			connection = lateToHearOfAWarning{connection}
		}
		return connection, err
	}
}

// noConfirmation is what the database warns of while the second instance confirms nothing.
const noConfirmation = "the standby did not confirm"

// lateToHearOfAWarning is a connection whose client reads a warned commit's answer late. The
// database has committed by then, so the change feed reads the row and asks to have it told before
// the leader knows of the doubt: what a busy machine does now and then, here each time. A server
// that told it without a confirmation would be caught; a right one passes however late this is.
type lateToHearOfAWarning struct{ net.Conn }

func (c lateToHearOfAWarning) Read(buffer []byte) (int, error) {
	read, err := c.Conn.Read(buffer)
	if bytes.Contains(buffer[:read], []byte(noConfirmation)) {
		time.Sleep(700 * time.Millisecond) //nolint:forbidigo // the fault injected: a slow client, not a wait for anything
	}
	return read, err
}

// cut breaks them all and refuses new ones until again: pgx asks the database over a connection of
// its own to cancel a statement whose connection broke, which would end the commit a test holds.
func (d *dialled) cut() {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	for _, connection := range d.connections {
		_ = connection.Close() // one that closed before stays so
	}
	d.connections, d.refusing = nil, true
}

func (d *dialled) again() {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	d.refusing = false
}

// How a commit's outcome gets lost: answered with a warning, or its connection breaking while the
// database still ends it.
const (
	warned = "warned"
	broken = "broken"
)

const doubtLock = 4848

// doubted is a leader with standbys and an agent, one of whose commits a test leaves in doubt.
type doubted struct {
	rejoining
	connections *dialled
	armed       chan armedTimer
}

func leadingToDoubt(t *testing.T) *doubted {
	t.Helper()
	doubt := unwelcomedToDoubt(t)
	doubt.agent = doubt.application.DialAgent(t, testapplication.AgentDial{Key: doubt.key})
	doubt.agent.Hello(doubt.hello)
	doubt.agent.Capacity(1, 1, 0)
	return doubt
}

// unwelcomedToDoubt is leadingToDoubt before its agent's first connection.
func unwelcomedToDoubt(t *testing.T) *doubted {
	t.Helper()
	url := maintained.Database(t)
	resumes := make(gate)
	connections := &dialled{}
	afterFunc, armed := deadlines()
	application := testapplication.NewLeading(t, testapplication.LeadingOptions{
		URL: url, Events: &testapplication.Events{}, Wait: resumes.wait, WrapDial: connections.wrap,
		Execution: testapplication.ExecutionOptions{OnAgents: true, AgentStandbys: true, AgentAfterFunc: afterFunc},
	})
	_, key := application.IssueAgentKey(t, "agent-1")
	doubt := &doubted{
		rejoining:   rejoining{application: application, observer: connect(t, url), resumes: resumes, key: key, hello: testapplication.NewHello()},
		connections: connections, armed: armed,
	}
	return doubt
}

// commitInDoubt has write's commit, the first that leaves a row of table as condition says, end in
// doubt as how does, and returns once the leader paused and the row reads as written. From that
// commit on the second instance confirms nothing, so no commit of the leadership made to tell an
// agent of the row counts (B162); it confirms again once this returns.
func (d *doubted) commitInDoubt(t *testing.T, how, table, condition string, write func()) {
	t.Helper()
	d.execute(t, "CREATE TABLE unconfirmed (since bigint NOT NULL DEFAULT txid_current())")
	d.execute(t, `CREATE FUNCTION unconfirm() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
		IF EXISTS (SELECT 1 FROM unconfirmed WHERE since <> txid_current()) THEN RAISE WARNING '`+noConfirmation+`'; END IF; RETURN NULL; END $$`)
	d.execute(t, `CREATE CONSTRAINT TRIGGER unconfirm AFTER UPDATE ON leadership
		DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION unconfirm()`)
	// The commit in doubt itself is not warned by unconfirm: one held for a broken connection would
	// be aborted by a message it cannot send.
	body := `RAISE WARNING '` + noConfirmation + `';`
	if how == broken {
		body = `PERFORM pg_advisory_xact_lock(4848);`
		d.execute(t, "SELECT pg_advisory_lock($1)", doubtLock)
	}
	d.execute(t, `CREATE FUNCTION doubt() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO unconfirmed DEFAULT VALUES; `+body+` RETURN NULL; END $$`)
	d.execute(t, `CREATE CONSTRAINT TRIGGER doubt AFTER INSERT OR UPDATE ON `+table+
		` DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (`+condition+`) EXECUTE FUNCTION doubt()`)
	written := make(chan struct{})
	go func() { // a write in the caller's own goroutine ends only once the commit does
		defer close(written)
		write()
	}()
	defer func() { <-written }()
	if how == broken {
		require.Eventually(t, func() bool {
			var held bool
			err := d.observer.QueryRow(t.Context(), `SELECT EXISTS (SELECT 1 FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid
				WHERE l.locktype = 'advisory' AND l.objid = 4848 AND NOT l.granted AND a.datname = current_database())`).Scan(&held)
			return err == nil && held
		}, testapplication.AwaitDeadline, 10*time.Millisecond, "the commit that is held")
		d.connections.cut()
		awaitLeaderState(t, d.application.Leader, leadership.StatePaused)
		d.connections.again()
		d.execute(t, "SELECT pg_advisory_unlock($1)", doubtLock)
	}
	awaitLeaderState(t, d.application.Leader, leadership.StatePaused)
	require.Eventually(t, func() bool {
		var shown bool
		err := d.observer.QueryRow(t.Context(), "SELECT EXISTS (SELECT 1 FROM "+table+" AS new WHERE "+condition+")").Scan(&shown)
		return err == nil && shown
	}, testapplication.AwaitDeadline, 10*time.Millisecond, "the row in doubt")
	d.execute(t, "DROP TRIGGER doubt ON "+table)
	d.execute(t, "DROP TRIGGER unconfirm ON leadership")
}

func (d *doubted) execute(t *testing.T, statement string, arguments ...any) {
	t.Helper()
	_, err := d.observer.Exec(t.Context(), statement, arguments...)
	require.NoError(t, err)
}

// nothingUntilConfirmed requires that the agent gets no frame while the leader is paused, then has
// it resume and requires that its connection ends with nothing about the assignment sent. It returns
// once the server leads: the connections are closed before it does, and a dial in between is
// refused.
func (d *doubted) nothingUntilConfirmed(t *testing.T) {
	t.Helper()
	for {
		frame, err := d.agent.Next(noEventWait) // no event says that no frame is still to come
		if err != nil {
			break
		}
		requireNothingOfAnAssignment(t, frame)
	}
	d.resumes <- struct{}{}
	for {
		frame, err := d.agent.Next(time.Minute)
		if err != nil {
			var closed *websocket.CloseError
			require.True(t, errors.As(err, &closed), "the connection ended with %v", err)
			require.Equal(t, protocol.CloseNotLeader, closed.Code)
			awaitLeaderState(t, d.application.Leader, leadership.StateLeading)
			return
		}
		requireNothingOfAnAssignment(t, frame)
	}
}

// requireNothingOfAnAssignment requires that frame tells nothing the record decides of one.
func requireNothingOfAnAssignment(t *testing.T, frame []byte) {
	t.Helper()
	kind, err := protocol.TypeOf(frame)
	require.NoError(t, err)
	require.NotContains(t, []string{protocol.TypeSettled, protocol.TypeAssign}, kind, "sent on a commit in doubt: %s", frame)
}

// queued has a run wait for a slot of the agent.
func (d *doubted) queued(t *testing.T) {
	t.Helper()
	d.agent.Capacity(1, 0, 0)
	_, commit := project(t, d.application)
	d.run = requestRef(t, d.application, commit)
	awaitRun(t, d.application, d.run, func(run model.Run) bool { return run.State == model.RunStateQueued })
}

// assignment has the agent take a run and answers its assign.
func (d *doubted) assignment(t *testing.T) {
	t.Helper()
	_, commit := project(t, d.application)
	d.run = requestRef(t, d.application, commit)
	d.agent.Read(protocol.TypeAssign, &d.assign)
}

// Nothing is told to an agent on a commit that was not acknowledged, whichever way it would be told
// (B162): the row reads as written while the leader is paused, and nothing goes out on it.
func TestNothingIsToldOnACommitInDoubt(t *testing.T) {
	t.Parallel()
	ways := map[string]func(t *testing.T, doubt *doubted, how string){
		"an assignment": func(t *testing.T, doubt *doubted, how string) {
			doubt.queued(t)
			doubt.commitInDoubt(t, how, "assignments", "new.state = 'assigned'", func() { doubt.agent.Capacity(1, 1, 0) })
		},
		"a moved image": func(t *testing.T, doubt *doubted, how string) {
			doubt.assignment(t)
			doubt.commitInDoubt(t, how, "assignments", "new.fence = 2", func() { doubt.agent.Send(movedImage(doubt.assign)) })
		},
		"a verdict's end": func(t *testing.T, doubt *doubted, how string) {
			doubt.assignment(t)
			doubt.send(t, 0)
			doubt.commitInDoubt(t, how, "assignments", "new.state = 'finished'", doubt.finish)
		},
		"a give-up": func(t *testing.T, doubt *doubted, how string) {
			doubt.assignment(t)
			backstop := awaitTimer(t, doubt.armed, isBackstop)
			doubt.commitInDoubt(t, how, "assignments", "new.state = 'given_up'", backstop.work)
		},
	}
	for name, way := range ways {
		for _, how := range []string{warned, broken} {
			t.Run(name+", "+how, func(t *testing.T) {
				t.Parallel()
				doubt := leadingToDoubt(t)

				way(t, doubt, how)

				doubt.nothingUntilConfirmed(t)
			})
		}
	}
}

// A welcome's own commit is the promise of its grace, which the first hello of an installation
// writes: in doubt, no welcome goes out (B162).
func TestNoWelcomeGoesOutOnItsOwnCommitInDoubt(t *testing.T) {
	t.Parallel()
	for _, how := range []string{warned, broken} {
		t.Run(how, func(t *testing.T) {
			t.Parallel()
			doubt := unwelcomedToDoubt(t)

			doubt.commitInDoubt(t, how, "leadership", "new.promised_grace_seconds > 0", func() {
				doubt.agent = doubt.application.DialAgent(t, testapplication.AgentDial{Key: doubt.key})
				doubt.agent.Send(doubt.hello)
			})

			_, err := doubt.agent.Next(time.Minute)
			var closed *websocket.CloseError
			require.True(t, errors.As(err, &closed), "told a welcome, or ended with %v", err)
		})
	}
}

// A row in doubt that did get lost leaves no trace in the dispatch: after the resume the run is
// assigned as if it never had been (B162).
func TestARowInDoubtThatGotLostLeavesNoTrace(t *testing.T) {
	t.Parallel()
	doubt := leadingToDoubt(t)
	doubt.queued(t) // its row as it is queued is kept first
	var columns, queued string
	require.NoError(t, doubt.observer.QueryRow(t.Context(), `SELECT string_agg(quote_ident(column_name), ', ') FROM information_schema.columns
		WHERE table_name = 'runs' AND table_schema = current_schema() AND is_generated = 'NEVER'`).Scan(&columns))
	require.NoError(t, doubt.observer.QueryRow(t.Context(), "SELECT row_to_json(runs)::text FROM runs WHERE id = $1", doubt.run).Scan(&queued))
	doubt.commitInDoubt(t, warned, "assignments", "new.state = 'assigned'", func() { doubt.agent.Capacity(1, 1, 0) })
	_, err := doubt.observer.Exec(t.Context(), "UPDATE runs SET ("+columns+") = (SELECT "+columns+" FROM json_populate_record(NULL::runs, $2::json)) WHERE id = $1", doubt.run, queued)
	require.NoError(t, err)
	doubt.execute(t, "DELETE FROM assignments WHERE run_id = $1", doubt.run)
	doubt.nothingUntilConfirmed(t)

	doubt.agent = doubt.application.DialAgent(t, testapplication.AgentDial{Key: doubt.key})
	welcome := doubt.agent.Hello(doubt.hello)
	require.Empty(t, welcome.Assignments)
	doubt.agent.Capacity(1, 1, 0)
	doubt.agent.Read(protocol.TypeAssign, &doubt.assign)

	require.Equal(t, int64(1), doubt.assign.Fence)
	doubt.send(t, 0)
	doubt.finish()
	ended := awaitRun(t, doubt.application, doubt.run, func(run model.Run) bool { return run.State.Ended() })
	require.Equal(t, model.VerdictGreen, ended.Verdict, ended.Summary)
	require.Equal(t, fullLog, doubt.log())
}
