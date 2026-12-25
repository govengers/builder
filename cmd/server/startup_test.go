package main

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/govengers/config/v2"
	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/testapplication"
)

// Each database call between the admission and the router has a bound: one that never answers, here
// a table another session holds, is cut. A task the server cannot do without runs again until it is
// answered; the facts' maintenance, which a lock alone holds for its lock timeout only, is left to
// its schedule. Not parallel: it sets the environment.
func TestACallOfTheStartThatNeverAnswersDoesNotKeepTheLeaderClosed(t *testing.T) {
	for _, hung := range []struct {
		event, table, mode string
		needed             bool
	}{
		{event: "startup.seal_keys", table: "projects", mode: "ACCESS EXCLUSIVE", needed: true},
		{event: "startup.bootstrap_admin", table: "api_keys", mode: "EXCLUSIVE", needed: true},
		{event: "startup.facts_maintain", table: "run_facts", mode: "ACCESS EXCLUSIVE"},
		{event: "startup.housekeeping", table: "govengers_jobs", mode: "EXCLUSIVE", needed: true},
	} {
		t.Run(hung.event, func(t *testing.T) {
			start := startOnAHeldTable(t, hung.table, hung.mode)
			start.front.startupBound = 500 * time.Millisecond
			start.serve(t)
			said := func() int { return len(start.events.Matching("name", hung.event)) }

			if hung.needed {
				require.Eventually(t, func() bool { return said() >= 2 }, time.Minute, 10*time.Millisecond, "cut and run again")
				require.Nil(t, start.front.current.Load(), "no router without it")
				require.NoError(t, start.held.Rollback(t.Context()))
			}
			start.leads(t)
			require.Contains(t, fmt.Sprint(start.events.Matching("name", hung.event)), context.DeadlineExceeded.Error(), "the bound cut it")
			require.Empty(t, start.events.Matching("name", "leadership.lost"), "a call the server cut itself is no lost session")
		})
	}
}

// A session that the database ends under a write of the maintenance is a lost one all the same,
// and pauses the leader. The maintenance, which would pause it again and again, is not run a second
// time. Not parallel: it sets the environment.
func TestASessionLostUnderTheStartsMaintenanceStillPausesTheLeader(t *testing.T) {
	start := startOnAHeldTable(t, "run_facts", "ACCESS EXCLUSIVE")
	observer, err := pgx.Connect(t.Context(), start.values.databaseURL)
	require.NoError(t, err)
	t.Cleanup(func() { _ = observer.Close(context.WithoutCancel(t.Context())) })
	start.serve(t)
	lost := func() []map[string]any { return start.events.Matching("name", "leadership.lost") }

	require.Eventually(t, func() bool {
		var ended int
		err := observer.QueryRow(context.WithoutCancel(t.Context()), `SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock' AND query ~ 'name: DeleteExpiredDefaultFacts '`).Scan(&ended)
		return err == nil && ended > 0
	}, time.Minute, 10*time.Millisecond, "the maintenance's write waits, then its session ends")
	require.Eventually(t, func() bool { return len(lost()) > 0 }, time.Minute, 10*time.Millisecond, "the leader pauses")
	require.Contains(t, fmt.Sprint(lost()[0]), "cause:statement")
	start.leads(t) // the table still held: the maintenance is not waited for again
	require.Len(t, start.events.Matching("name", "startup.facts_maintain"), 1, "once a start, the pause notwithstanding")
	require.NoError(t, start.held.Rollback(t.Context()))
}

// A commit that began late in its bound keeps its own time: a slow database is waited for, and
// the leader is not taken for one whose write may or may not have landed. Not parallel: it sets
// the environment.
func TestACommitOfTheStartThatOutlastsItsBoundIsNotCut(t *testing.T) {
	start := startOnAHeldTable(t, "govengers_jobs", "ACCESS SHARE")
	_, err := start.held.Exec(t.Context(), `CREATE FUNCTION linger() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN PERFORM pg_sleep(2); RETURN NULL; END';
		CREATE CONSTRAINT TRIGGER linger AFTER INSERT ON govengers_jobs DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION linger()`)
	require.NoError(t, err)
	require.NoError(t, start.held.Commit(t.Context()))
	start.front.startupBound = time.Second
	start.serve(t)

	start.leads(t)

	require.Empty(t, start.events.Matching("name", "leadership.lost"))
	requests := start.events.Matching("name", "startup.housekeeping")
	require.Len(t, requests, 1)
	require.Equal(t, "success", requests[0]["outcome"])
	require.GreaterOrEqual(t, requests[0]["duration"], 2*time.Second, "the commit outlasted the bound")
}

// heldStart is a server, not yet serving, on a migrated database of its own, one table of which
// another session's transaction holds.
type heldStart struct {
	front  *front
	values *configuration
	events *testapplication.Events
	held   pgx.Tx
}

func startOnAHeldTable(t *testing.T, table, mode string) *heldStart {
	t.Helper()
	url := postgres.Database(t)
	pool, err := database.NewPool(t.Context(), url, 1)
	require.NoError(t, err)
	require.NoError(t, database.Migrate(t.Context(), pool))
	pool.Close()
	holder, err := pgx.Connect(t.Context(), url)
	require.NoError(t, err)
	t.Cleanup(func() { _ = holder.Close(context.WithoutCancel(t.Context())) })
	held, err := holder.Begin(t.Context())
	require.NoError(t, err)
	_, err = held.Exec(t.Context(), "LOCK TABLE "+pgx.Identifier{table}.Sanitize()+" IN "+mode+" MODE")
	require.NoError(t, err)
	for variable, value := range map[string]string{
		"DATABASE_URL": url, "DATA_DIRECTORY": t.TempDir(), "READINESS_DELAY_SECONDS": "0",
		"BOOTSTRAP_ADMIN_KEY": "a-bootstrap-key-of-thirty-two-bytes-and-more",
	} {
		t.Setenv(variable, value)
	}
	values, err := loadConfiguration(&config.LoadConfigOptions{DisableDotEnv: true})
	require.NoError(t, err)
	events := &testapplication.Events{}
	server, err := newFront(values, events, prometheus.NewRegistry())
	require.NoError(t, err)
	return &heldStart{front: server, values: values, events: events, held: held}
}

// serve runs the server until the test ends.
func (s *heldStart) serve(t *testing.T) {
	t.Helper()
	listen := func() net.Listener {
		listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
		require.NoError(t, err)
		return listener
	}
	bound := listeners{api: listen(), metrics: listen()}
	ctx, stop := context.WithCancel(context.WithoutCancel(t.Context()))
	ended := make(chan error, 1)
	go func() { ended <- serve(ctx, s.front, s.values, bound) }()
	t.Cleanup(func() {
		stop()
		require.NoError(t, testapplication.Receive(t, ended, time.Minute, "the server's end"))
	})
}

// leads waits for the API's router.
func (s *heldStart) leads(t *testing.T) {
	t.Helper()
	require.Eventually(t, func() bool { return s.front.current.Load() != nil }, time.Minute, 10*time.Millisecond, "the router is there")
}
