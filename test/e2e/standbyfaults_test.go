//go:build e2e

package e2e

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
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
	DELETE FROM goose_db_version WHERE version_id >= 70;`

// A standby waits while the leader migrates the database of an installation: an index built
// concurrently waits for every older snapshot, so a standby that waits for the lock inside a
// statement deadlocks the build.
func TestTakeoverSparesTheLeadersMigration(t *testing.T) {
	t.Parallel()
	database := postgres.Database(t) + replicating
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
	awaitCount(t, watcher, 1, `SELECT count(*) FROM pg_stat_activity
		WHERE datname = current_database() AND application_name LIKE 'builder:%:k' AND query ILIKE '%advisory_lock%'`)
	// The database looks for a deadlock once, 1 s after a wait began: the standby's look has to
	// lie behind it, so that the build's own finds the cycle.
	time.Sleep(2 * time.Second)
	require.NoError(t, writing.Commit(t.Context()))

	leader.events.await(t, takeover, leads)
	var invalid int
	require.NoError(t, watcher.QueryRow(t.Context(), "SELECT count(*) FROM pg_index WHERE NOT indisvalid").Scan(&invalid))
	require.Zero(t, invalid, "indexes left invalid")
	require.Nil(t, standby.event("startup.lead"), "the standby waits")
}

// The database is slow for the standby for a while after the leader stopped: the standby ends
// nobody meanwhile, and still takes over once it has been fast again for as long as it waits.
func TestTakeoverAfterASlowPhaseOfTheDatabase(t *testing.T) {
	t.Parallel()
	database := postgres.Database(t) + replicating
	link := newDatabaseLink(t, database)
	leader := startWith(t, launch{database: database, data: t.TempDir(), until: "startup.lead", environment: standbys})
	data := t.TempDir()
	standby := startWith(t, launch{database: link.url, data: data, until: "startup.listen", environment: standbys})
	require.Eventually(t, func() bool { // a standby that never had complete copies ends no leader
		_, err := os.Stat(filepath.Join(data, "copied-until"))
		return err == nil
	}, takeover, 100*time.Millisecond, "the standby's copies are complete")
	freeze(t, leader)
	time.Sleep(5 * time.Second) // the standby has seen the leader stand still
	// Above the 2 s within which a report counts as fast, far below what would fail it; two
	// reports, 5 s apart, fall into the phase.
	link.slow.Store(int64(2500 * time.Millisecond))
	time.Sleep(12 * time.Second)
	link.slow.Store(0)
	require.Nil(t, standby.event("startup.lead"), "no takeover while its database is slow")

	standby.events.await(t, takeover, leads)
	require.NoError(t, leader.process.Process.Signal(syscall.SIGCONT))
	requireDeposed(t, leader)
}
