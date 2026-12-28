package service_test

import (
	"bytes"
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
)

// The move's commit lands before the dispatch forgets the first assignment, so the change of the
// record finds the run still held: it is offered again all the same, also where the commit's
// answer comes late or not at all. A lost answer pauses the leader besides, whose resume reads the
// record again: that case shows the move is taken as made, the late one that it is announced.

// moveCommit holds back or loses the answer of the first commit of a move off an agent.
type moveCommit struct {
	answer      func(net.Conn) error
	hit, seen   atomic.Bool
	application atomic.Pointer[testapplication.Application]
	before      atomic.Int64 // the reads of the queued run before the move's commit
}

// watch has the commit's answer know the reads of a queued run that application's dispatcher makes.
func (m *moveCommit) watch(application *testapplication.Application) {
	m.application.Store(application)
}

func (m *moveCommit) queuedReads() (reads int64) {
	application := m.application.Load()
	if application == nil {
		return 0
	}
	for _, event := range application.Events.Matching("run.state", string(model.RunStateQueued)) {
		if event["name"] == "run.change" {
			reads++
		}
	}
	return reads
}

// awaitChange holds the commit's answer until the dispatcher has read the change the commit made
// and done with it, while it still holds the run. It gives up well within the write's bound, and
// the test sees that in seen.
func (m *moveCommit) awaitChange() {
	application := m.application.Load()
	for deadline := time.Now().Add(changeAwait); time.Now().Before(deadline); {
		if m.queuedReads() > m.before.Load() && application.Execution.Dispatcher.ChangesHandled() {
			m.seen.Store(true)
			time.Sleep(time.Second) //nolint:forbidigo // whatever the change sets off besides has this long, which nothing says
			return
		}
		time.Sleep(time.Millisecond) //nolint:forbidigo // the pace of a loop
	}
}

// changeAwait is below the bound of one write of the record, which the held answer is part of.
const changeAwait = 3 * time.Second

func (m *moveCommit) wrap(dial pgconn.DialFunc) pgconn.DialFunc {
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		connection, err := dial(ctx, network, address)
		if err != nil {
			return nil, err
		}
		return &moveConnection{Conn: connection, commit: m}, nil
	}
}

type moveConnection struct {
	net.Conn
	commit             *moveCommit
	moving, committing atomic.Bool
}

func (c *moveConnection) Write(data []byte) (int, error) {
	switch {
	case bytes.Contains(data, []byte("moveRunOff")): // the move's audit row names it
		c.moving.Store(true)
	case c.moving.Load() && bytes.Contains(data, []byte("commit")):
		c.moving.Store(false)
		c.committing.Store(true)
		c.commit.before.Store(c.commit.queuedReads())
	}
	return c.Conn.Write(data)
}

func (c *moveConnection) Read(data []byte) (int, error) {
	read, err := c.Conn.Read(data)
	if err == nil && c.committing.CompareAndSwap(true, false) && c.commit.hit.CompareAndSwap(false, true) {
		c.commit.awaitChange()
		if failed := c.commit.answer(c.Conn); failed != nil {
			return 0, failed
		}
	}
	return read, err
}

func TestAMovedRunIsOfferedAgainWhateverBecomesOfTheCommitsAnswer(t *testing.T) {
	t.Parallel()
	for name, answer := range map[string]func(net.Conn) error{
		"late": func(net.Conn) error {
			return nil
		},
		"lost": func(connection net.Conn) error {
			_ = connection.Close()
			return net.ErrClosed
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			commit := &moveCommit{answer: answer}
			application := testapplication.NewLeading(t, testapplication.LeadingOptions{
				URL: maintained.Database(t), Events: &testapplication.Events{}, WrapDial: commit.wrap,
				Execution: testapplication.ExecutionOptions{OnAgents: true, AgentVerdictBackoff: func(int) time.Duration { return 10 * time.Millisecond }},
			})
			commit.watch(application)
			first, second, assign := twoAgents(t, application)
			second.Capacity(1, 1, 0)
			first.Send(unprepared(assign, model.PreparationContainer, "it failed"))
			var again protocol.Assign
			second.Read(protocol.TypeAssign, &again)
			require.Equal(t, assign.Assignment, again.Assignment)
			require.True(t, commit.hit.Load(), "the answer was held")
			require.True(t, commit.seen.Load(), "and the change was read while the run was still held")
		})
	}
}

// An announcement its bound cut is made again: nothing else reads the queued run, so it would wait
// for the next leading period.
func TestAMovedRunsCutAnnouncementIsMadeAgain(t *testing.T) {
	t.Parallel()
	// the move's answer is late, so the change of the record finds the run still held and only the
	// announcement offers it
	commit := &moveCommit{answer: func(net.Conn) error { return nil }}
	application := testapplication.NewLeading(t, testapplication.LeadingOptions{
		URL: maintained.Database(t), Events: &testapplication.Events{}, WrapDial: commit.wrap,
		Execution: testapplication.ExecutionOptions{
			OnAgents: true, RecordAttemptTimeout: time.Minute, AgentVerdictBackoff: func(int) time.Duration { return 10 * time.Millisecond },
		},
	})
	// the test itself ends the first announcement's bound, never a later one's
	done := make(chan struct{})
	var bounds atomic.Int32
	application.Execution.Dispatcher.BoundAnnouncements(func(ctx context.Context, bound time.Duration) (context.Context, context.CancelFunc) {
		assert.Equal(t, time.Minute, bound, "the bound of one write of the record")
		bounded, cancel := database.BoundContext(ctx, time.Hour)
		if bounds.Add(1) == 1 {
			return outOfTime{bounded, done}, cancel
		}
		return bounded, cancel
	})
	// the first announcement is held in its statement
	const lock = 4911228
	_, err := application.Pool.Exec(t.Context(), `CREATE SEQUENCE announcements;
CREATE FUNCTION linger() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
IF current_query() LIKE '%AnnounceQueuedRun%' THEN IF nextval('announcements') = 1 THEN PERFORM pg_advisory_xact_lock(4911228); END IF; END IF; RETURN NEW; END $$;
CREATE TRIGGER linger BEFORE UPDATE ON runs FOR EACH ROW WHEN (OLD.* IS NOT DISTINCT FROM NEW.*) EXECUTE FUNCTION linger()`)
	require.NoError(t, err)
	holder := connect(t, application.Pool.Config().ConnString())
	_, err = holder.Exec(t.Context(), "SELECT pg_advisory_lock($1)", lock)
	require.NoError(t, err)
	commit.watch(application)
	first, second, assign := twoAgents(t, application)
	second.Capacity(1, 1, 0)

	first.Send(unprepared(assign, model.PreparationContainer, "it failed"))
	require.Eventually(t, func() bool {
		var waiting bool
		scanned := holder.QueryRow(context.WithoutCancel(t.Context()), `SELECT EXISTS (SELECT FROM pg_locks WHERE locktype = 'advisory' AND NOT granted
			AND database = (SELECT oid FROM pg_database WHERE datname = current_database()))`).Scan(&waiting)
		return scanned == nil && waiting
	}, testapplication.AwaitDeadline, 10*time.Millisecond, "the first announcement is held")
	close(done)

	var again protocol.Assign
	second.Read(protocol.TypeAssign, &again)
	require.Equal(t, assign.Assignment, again.Assignment)
	var announced int
	require.NoError(t, application.Pool.QueryRow(t.Context(), "SELECT last_value FROM announcements").Scan(&announced))
	require.Greater(t, announced, 1, "the first was cut")
	require.True(t, commit.seen.Load(), "and the change was read while the run was still held")
}
