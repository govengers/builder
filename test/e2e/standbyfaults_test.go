//go:build e2e

package e2e

import (
	"errors"
	"net"
	"net/http"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/pkg/api"
)

// beforeAssignmentsEnded takes a migrated database back to the schema before 00070, whose index
// is built concurrently, and before the standbys' columns: the database the first release with
// standbys is switched on over.
const beforeAssignmentsEnded = `
	ALTER TABLE leadership DROP COLUMN process, DROP COLUMN confirmed_at, DROP COLUMN forced_at, DROP COLUMN forced_by,
		DROP COLUMN promised_grace_seconds;
	DROP TABLE server_processes;
	ALTER TABLE run_files DROP COLUMN blobs_removed_at;
	DROP TRIGGER runs_refused_pushed_pack ON runs;
	DROP FUNCTION builder_forget_pushed_pack();
	DROP TABLE pushed_packs, pushed_pack_chunks;
	ALTER TABLE runs DROP COLUMN first_in_project;
	ALTER TABLE runs DROP COLUMN last_of_all;
	ALTER TABLE api_keys DROP COLUMN projects;
	DELETE FROM goose_db_version WHERE version_id >= 70;`

// A standby waits while the leader migrates the database of an installation: an index built
// concurrently waits for every older snapshot, so a standby that waits for the lock inside a
// statement deadlocks the build.
func TestTakeoverSparesTheLeadersMigration(t *testing.T) {
	t.Parallel()
	database := emptyDatabases.Database(t) + replicating // every migration, from nothing
	before := startWith(t, launch{database: database, data: t.TempDir(), until: "startup.lead", environment: standbys})
	before.stop(t)
	execute(t, database, beforeAssignmentsEnded)
	// A write of our own on the table holds the migration until the standby waits, within the 5 s
	// of the migration's lock timeout; the build's snapshot is then younger than the standby's.
	holder, watcher := connect(t, database), connect(t, database)
	writing, err := holder.Begin(t.Context())
	require.NoError(t, err)
	_, err = writing.Exec(t.Context(), "LOCK TABLE assignments IN ROW EXCLUSIVE MODE")
	require.NoError(t, err)

	leader := startWith(t, launch{database: database, data: t.TempDir(), until: "startup.listen", environment: standbys})
	awaitCount(t, watcher, 1, `SELECT count(*) FROM pg_stat_activity
		WHERE datname = current_database() AND query LIKE '%INDEX CONCURRENTLY%' AND wait_event_type = 'Lock'`)
	standby := startWith(t, launch{database: database, data: t.TempDir(), until: "startup.listen", environment: standbys})
	// The standby has tried for the lock. One that waits for it inside a statement is let be
	// until the database has looked for a deadlock of its wait, which it does once, 1 s after
	// the wait began: so the build's own look finds the cycle.
	awaitCount(t, watcher, 1, `SELECT count(*) FROM pg_stat_activity
		WHERE datname = current_database() AND application_name LIKE 'builder:%:k' AND query ILIKE '%advisory_lock%'
		AND (wait_event_type IS DISTINCT FROM 'Lock' OR clock_timestamp() - query_start > interval '1100 ms')`)
	require.NoError(t, writing.Commit(t.Context()))

	leader.events.await(t, takeover, leads)
	var invalid int
	require.NoError(t, watcher.QueryRow(t.Context(), "SELECT count(*) FROM pg_index WHERE NOT indisvalid").Scan(&invalid))
	require.Zero(t, invalid, "indexes left invalid")
	require.Nil(t, standby.event("startup.lead"), "the standby waits")
	standby.awaitCopies(t) // only a standby with complete copies follows a leader that stops
	leader.stop(t)
	standby.events.await(t, takeover, leads)
}

// The database is slow for the standby for a while after the leader stopped: the standby ends
// nobody meanwhile, and still takes over once it has been fast again for as long as it waits.
func TestTakeoverAfterASlowPhaseOfTheDatabase(t *testing.T) {
	t.Parallel()
	database := maintained.Database(t) + replicating
	link := newDatabaseLink(t, database)
	leader := startWith(t, launch{database: database, data: t.TempDir(), until: "startup.lead", environment: standbys})
	standby := startWith(t, launch{database: link.url, data: t.TempDir(), until: "startup.listen", environment: standbys})
	standby.awaitCopies(t)
	freeze(t, leader)
	time.Sleep(5 * time.Second) // the standby has seen the leader stand still
	// Above the 2 s within which a report counts as fast, far below what would fail it; two
	// reports, 5 s apart, fall into the phase.
	link.slow.Store(int64(2500 * time.Millisecond))
	time.Sleep(12 * time.Second)
	link.slow.Store(0)
	fast := time.Now()
	require.Nil(t, standby.event("startup.lead"), "no takeover while its database is slow")

	standby.events.await(t, takeover, leads)
	// B162: only reports of a fast database count, for 30 s
	require.GreaterOrEqual(t, standby.events.readAt(t, leads).Sub(fast), 30*time.Second, "the standby waits out a fast database")
	require.NoError(t, leader.process.Process.Signal(syscall.SIGCONT))
	requireDeposed(t, leader)
}

// A frozen process keeps its lock and its connections: the standby ends its session, and once it
// runs again it finds another epoch and exits.
func TestTakeoverEndsTheSessionOfALeaderThatStandsStill(t *testing.T) {
	t.Parallel()
	leader, standby := startStandbys(t)
	require.NoError(t, leader.process.Process.Signal(syscall.SIGSTOP))
	t.Cleanup(func() { _ = leader.process.Process.Signal(syscall.SIGCONT) })
	stopped := time.Now()
	standby.events.await(t, takeover, leads)
	require.Less(t, time.Since(stopped), standstillBudget)
	require.Equal(t, http.StatusOK, standby.status(t, "/api/v1/projects"))

	require.NoError(t, leader.process.Process.Signal(syscall.SIGCONT))
	select {
	case <-leader.exited:
	case <-time.After(takeover):
		t.Fatal("the former leader goes on")
	}
	require.Error(t, *leader.exit, "it fails: another server raised the epoch")
	require.Contains(t, leader.events.text(), "another server raised the epoch")
	*leader.exit = nil // ended as it should
}

// A follower of a log on a leader cut off from its database is let go of, 20 s after the pause,
// so that it asks again and reaches whoever leads by then.
func TestTakeoverLetsALogFollowerOfACutOffLeaderGo(t *testing.T) {
	t.Parallel()
	link := newDatabaseLink(t, maintained.Database(t)+replicating)
	server := startWith(t, launch{database: link.url, data: t.TempDir(), until: "startup.lead", environment: standbys})
	admin := server.client(t, adminKey)
	_, err := admin.CreateProject(t.Context(), api.CreateProjectRequest{Name: "builder", Image: "example.com/sandbox:1", Recipes: []api.Recipe{
		recipe("green", 60, "true"),
	}}, nil)
	require.NoError(t, err)
	stream := server.openLog(t, server.submit(t, admin, "green").ID.String()) // queued: no agent takes it

	cut := time.Now()
	link.proxy.cut.Store(true)
	server.blackHoled = true
	require.NoError(t, stream.connection.SetReadDeadline(cut.Add(takeover*2)))
	for err == nil {
		_, _, err = stream.connection.ReadMessage()
	}

	var timeout net.Error
	require.False(t, errors.As(err, &timeout) && timeout.Timeout(), "the follower is still held: %v", err)
	require.Greater(t, time.Since(cut), 25*time.Second, "not before the pause lasted its 20 s: %v", err)
}
