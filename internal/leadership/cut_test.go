package leadership_test

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/internal/testwait"
)

// point is where a server's connection is cut: before a statement on its sessions of one role.
type point struct{ role, statement string }

// cut ends such a session's backend right before the statement, as a restart of the database does,
// at most times. It answers when it did, each time.
func cut(t *testing.T, url string, server *candidate, where point, times int32) <-chan time.Time {
	t.Helper()
	test := administration(t, url)
	cuts := make(chan time.Time, times)
	var done atomic.Int32
	leadership.BeforeStatements(server.Leader, func(connection *pgx.Conn, sql string) {
		if !strings.HasSuffix(connection.Config().RuntimeParams["application_name"], where.role) || !strings.Contains(sql, where.statement) || done.Load() >= times {
			return
		}
		_, err := test.Exec(context.WithoutCancel(t.Context()), "SELECT pg_terminate_backend($1, 5000)", int64(connection.PgConn().PID()))
		require.NoError(t, err) //nolint:testifylint // the hook runs on the server's goroutine while the test waits for it
		done.Add(1)
		cuts <- time.Now()
	})
	return cuts
}

// Every connection of a standby that is lost with no answer counts as an outage of the database,
// wherever it happens: before it queues again it leaves the former leader its precedence.
func TestACutConnectionOfAStandbyIsAnOutageWhereverItHappens(t *testing.T) {
	t.Parallel()
	for name, where := range map[string]point{
		"the new lock session's judgement":   {":k", "GetSessionSettings"},
		"the new lock session's first query": {":k", "LeadershipTableExists"},
		"the report session's judgement":     {":r", "GetSessionSettings"},
		"the question whether it may lead":   {":r", "goose_db_version"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			url := postgres.Database(t)
			installation := uuid.New()
			lead(t, newStandby(t, url, installation, quick()), nil)
			timing := quick()
			timing.Precedence = time.Hour
			standby := newStandby(t, url, installation, timing)
			lost := cut(t, url, standby, where, 1)
			waiting(t, standby)
			testapplication.Receive(t, lost, leaderEvent, "the cut")

			test := administration(t, url)
			testwait.Never(t, func() bool { return lockSessionOf(t, test, standby) != 0 }, 2*time.Second, 50*time.Millisecond, "it queues without the precedence")
		})
	}
}

// A look swallows its failure, and the session it lost still tells: once the standby has to queue
// anew it leaves the former leader first.
func TestALookThatWasCutIsNotForgotten(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	installation := uuid.New()
	lead(t, newStandby(t, url, installation, quick()), nil)
	timing := quick()
	timing.Precedence = time.Hour
	var held atomic.Bool
	standby := newStandbyWith(t, url, installation, timing, func(options *leadership.Options) {
		options.MayLead = func() bool { return !held.Load() }
	})
	lost := cut(t, url, standby, point{":r", "ObserveLeader"}, 1)
	waiting(t, standby)
	testapplication.Receive(t, lost, leaderEvent, "the cut")
	test := administration(t, url)
	held.Store(true)
	awaitLockSession(t, test, standby, func(pid int32) bool { return pid == 0 }, "held back, it leaves the queue")
	held.Store(false)

	testwait.Never(t, func() bool { return lockSessionOf(t, test, standby) != 0 }, 2*time.Second, 50*time.Millisecond, "it queues without the precedence")
}

// A cut while a standby waits out the precedence, or right after it, starts the wait anew.
func TestACutDuringOrAfterThePrecedenceStartsItAnew(t *testing.T) {
	t.Parallel()
	for name, again := range map[string]func(t *testing.T, test *pgx.Conn, standby *candidate){
		"the report session, while it waits": func(t *testing.T, test *pgx.Conn, standby *candidate) {
			t.Helper()
			time.Sleep(time.Second) //nolint:forbidigo // into the wait, which has no event
			_, err := test.Exec(t.Context(), "SELECT pg_terminate_backend(pid, 5000) FROM pg_stat_activity WHERE application_name = $1", standby.ApplicationName()+":r")
			require.NoError(t, err)
		},
		"the next lock session's judgement": nil,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			url := postgres.Database(t)
			installation := uuid.New()
			lead(t, newStandby(t, url, installation, quick()), nil)
			timing := quick()
			// the second into the wait leaves a busy host room to still be in it
			timing.Precedence = 5 * time.Second
			standby := newStandby(t, url, installation, timing)
			cuts := int32(1)
			if again == nil {
				cuts = 2
			}
			lost := cut(t, url, standby, point{":k", "GetSessionSettings"}, cuts)
			waiting(t, standby)
			first := testapplication.Receive(t, lost, leaderEvent, "the cut")
			for range cuts - 1 {
				// a session shows while it is judged: only the one after the last cut queues
				testapplication.Receive(t, lost, leaderEvent, "the next cut")
			}
			test := administration(t, url)
			if again != nil {
				again(t, test, standby)
			}

			awaitLockSession(t, test, standby, func(pid int32) bool { return pid != 0 && time.Since(first) > timing.Precedence }, "it queues")
			require.GreaterOrEqual(t, time.Since(first), 2*timing.Precedence, "after the wait anew")
		})
	}
}

// A failure that cuts nothing, of the new session's first query after the wait, does not end the
// outage: only an answer does, so the standby waits again.
func TestAnOutageEndsOnlyWithANewSessionThatAnswered(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	installation := uuid.New()
	former := quick()
	former.Confirm = time.Hour // it must not wait for the row's table below
	lead(t, newStandby(t, url, installation, former), nil)
	timing := quick()
	timing.Precedence, timing.LookBound = 2*time.Second, leaderEvent/2
	standby := newStandby(t, url, installation, timing)
	lost := cut(t, url, standby, point{":k", "GetSessionSettings"}, 1)
	waiting(t, standby)
	testapplication.Receive(t, lost, leaderEvent, "the cut")

	test := administration(t, url)
	held := holding(t, url, "LOCK TABLE leadership")
	refused := awaitLockSessionWaiting(t, test, standby, "wait_event_type", "Lock")
	_, err := test.Exec(t.Context(), "SELECT pg_cancel_backend($1)", refused)
	require.NoError(t, err)
	cancelled := time.Now()
	require.NoError(t, held.Rollback(t.Context()))

	awaitLockSession(t, test, standby, func(pid int32) bool { return pid != 0 && pid != refused }, "it queues")
	require.GreaterOrEqual(t, time.Since(cancelled), timing.Precedence, "after the wait anew")
}
