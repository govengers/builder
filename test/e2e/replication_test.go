//go:build e2e

package e2e

import (
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/pkg/api"
	"github.com/jackc/pgx/v5"
)

// copied bounds a standby's first complete copy.
const copied = time.Minute

// A standby copies the leader's repositories while it waits, says so on its metrics, and takes
// over a killed leader with them (B166).
func TestAStandbyCopiesTheLeaderAndTakesOverWithItsRepositories(t *testing.T) {
	t.Parallel()
	leader, standby := startStandbys(t)
	admin := leader.client(t, adminKey)
	_, err := admin.CreateProject(t.Context(), api.CreateProjectRequest{Name: "builder", Image: "example.com/sandbox:1", Recipes: []api.Recipe{
		recipe("green", 60, "true"),
	}}, nil)
	require.NoError(t, err)
	run := leader.submit(t, admin, "green") // queued: no agent takes it
	refs := func(server *builder) string {
		repositories, err := filepath.Glob(filepath.Join(server.data, "git", "*.git"))
		if err != nil || len(repositories) != 1 {
			return ""
		}
		output, err := exec.Command("git", "-C", repositories[0], "for-each-ref", "--format=%(objectname) %(refname)").Output() //nolint:noctx // ends by itself
		if err != nil {
			return ""
		}
		return strings.TrimSpace(string(output))
	}
	held := refs(leader)
	require.Contains(t, held, run.ID.String())
	require.Eventually(t, func() bool {
		return refs(standby) == held && standby.hasCopies()
	}, copied, 100*time.Millisecond, "the standby's copy")

	require.NoError(t, leader.process.Process.Kill())
	<-leader.exited
	*leader.exit = nil // killed on purpose
	standby.events.await(t, takeover, leads)

	require.Equal(t, http.StatusOK, standby.status(t, "/api/v1/projects"))
	require.Equal(t, held, refs(standby))
	require.Contains(t, standby.metrics(t), "builder_replica_complete 0")
}

// A leader that is told to stop waits for its standby's word that it has everything (B166).
func TestALeaderThatStopsIsAcknowledgedByItsStandby(t *testing.T) {
	t.Parallel()
	leader, standby := startStandbys(t)
	require.Eventually(t, standby.hasCopies, copied, 100*time.Millisecond, "the standby's copy")

	leader.stop(t)

	handover := leader.events.await(t, takeover, func(event map[string]any) bool { return event["name"] == "replica.handover" })
	require.Equal(t, map[string]any{"acknowledged": true}, handover["replica"])
	standby.events.await(t, takeover, leads)
}

// A leader that pauses, its sessions ended as by a restart of the database, leads again: the check
// of its data directory runs for as long as the server does (B166).
func TestAPausedLeaderWithStandbysLeadsAgain(t *testing.T) {
	t.Parallel()
	database := postgres.Database(t) + replicating
	server := startWith(t, launch{database: database, data: t.TempDir(), until: "startup.lead", environment: standbys})
	// A check that ended with the follower would be too old by now.
	time.Sleep(10 * time.Second) //nolint:forbidigo // the check's age is what is tested
	terminate(t, database)
	require.Eventually(t, func() bool { return server.status(t, "/api/ready") != http.StatusOK }, takeover, 50*time.Millisecond, "it paused")

	require.Eventually(t, func() bool { return server.status(t, "/api/ready") == http.StatusOK }, takeover, 200*time.Millisecond)
}

// terminate ends every session of the database, as a restart of the database does.
func terminate(t *testing.T, database string) {
	t.Helper()
	connection, err := pgx.Connect(t.Context(), database)
	require.NoError(t, err)
	defer func() { _ = connection.Close(t.Context()) }()
	_, err = connection.Exec(t.Context(), "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid()")
	require.NoError(t, err)
}

// The standby of a leader that took over, after a kill as after a stop, is complete again: the new
// leader was, by the time on its disk (B166).
func TestAStandbyIsCompleteAfterATakeover(t *testing.T) {
	t.Parallel()
	for name, end := range map[string]func(t *testing.T, leader *builder){
		"killed": func(t *testing.T, leader *builder) {
			require.NoError(t, leader.process.Process.Kill())
			<-leader.exited
			*leader.exit = nil // killed on purpose
		},
		"stopped": func(t *testing.T, leader *builder) { leader.stop(t) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			database := postgres.Database(t) + replicating
			leader := startWith(t, launch{database: database, data: t.TempDir(), until: "startup.lead", environment: standbys})
			standby := startWith(t, launch{database: database, data: t.TempDir(), until: "startup.listen", environment: standbys})
			standby.awaitCopies(t)

			end(t, leader)

			takenOver := standby.events.await(t, takeover, named("replica.takeover"))
			require.Equal(t, true, takenOver["replica"].(map[string]any)["complete"], "%v", takenOver) //nolint:forcetypeassert // the event's own
			third := startWith(t, launch{database: database, data: t.TempDir(), until: "startup.listen", environment: standbys})
			third.awaitCopies(t)
		})
	}
}

// The only server, stopped and started again, leads at once and is complete: it wrote the time on
// its own disk as it led (B166).
func TestTheOnlyServerIsCompleteAfterARestart(t *testing.T) {
	t.Parallel()
	database := postgres.Database(t) + replicating
	data := t.TempDir()
	server := startWith(t, launch{database: database, data: data, until: "startup.lead", environment: standbys})
	require.Eventually(t, func() bool {
		_, err := os.Stat(filepath.Join(data, "copied-until"))
		return err == nil
	}, takeover, 100*time.Millisecond, "its first confirmation as a complete leader")
	server.stop(t)

	again := startWith(t, launch{database: database, data: data, until: "startup.lead", environment: standbys})

	takenOver := again.events.await(t, takeover, named("replica.takeover"))
	require.Equal(t, true, takenOver["replica"].(map[string]any)["complete"], "%v", takenOver) //nolint:forcetypeassert // the event's own
}

// named matches the events of one name.
func named(name string) func(event map[string]any) bool {
	return func(event map[string]any) bool { return event["name"] == name }
}

// The routes between replicas have their own port and are not on the API's, a standby's too; the
// address a leader reports, which a standby dials, is that port (B166).
func TestTheRoutesBetweenReplicasAreOnTheirOwnPort(t *testing.T) {
	t.Parallel()
	database := postgres.Database(t) + replicating
	leader := startWith(t, launch{database: database, data: t.TempDir(), until: "startup.lead", environment: standbys})
	standby := startWith(t, launch{database: database, data: t.TempDir(), until: "startup.listen", environment: standbys})
	standby.awaitCopies(t)

	for _, server := range []*builder{leader, standby} {
		require.Equal(t, http.StatusNotFound, server.status(t, "/api/v1/replicas/state"), "the API's port")
		require.NotEmpty(t, server.replicas)
	}
	// the standby's copies are complete: it got them from the address the leader reports
	var reported string
	require.NoError(t, connect(t, database).QueryRow(t.Context(),
		"SELECT p.address FROM leadership l JOIN server_processes p ON p.process = l.process").Scan(&reported))
	require.Equal(t, leader.replicas, reported)
}

// Without STANDBYS there are no routes between replicas (B166).
func TestWithoutStandbysThereAreNoRoutesBetweenReplicas(t *testing.T) {
	t.Parallel()
	server := start(t)

	require.Equal(t, http.StatusNotFound, server.status(t, "/api/v1/replicas/state"))
	require.Empty(t, server.replicas, "and no port for them")
	_, err := os.Stat(filepath.Join(server.data, "copied-until"))
	require.ErrorIs(t, err, os.ErrNotExist)
}

// The switch: the first server with STANDBYS after one without takes over under a later epoch,
// with no copied-until and no other server's report. It finds nothing missing and is complete.
func TestTheFirstServerWithStandbysAfterOneWithoutIsComplete(t *testing.T) {
	t.Parallel()
	database, data := postgres.Database(t)+replicating, t.TempDir()
	alone := startWith(t, launch{database: database, data: data, until: "startup.lead"})
	alone.stop(t)

	first := startWith(t, launch{database: database, data: data, until: "startup.lead", environment: standbys})

	takenOver := first.events.await(t, takeover, named("replica.takeover"))
	require.Equal(t, true, takenOver["replica"].(map[string]any)["complete"], "%v", takenOver) //nolint:forcetypeassert // the event's own
}

// A stop's drain is still a leading time: the server goes on confirming, and so goes on writing
// until when its disk holds what the record says (B166). A request that never ends holds the drain
// to its cut.
func TestALeaderThatStopsGoesOnMarkingItsCopies(t *testing.T) {
	t.Parallel()
	database, data := postgres.Database(t)+replicating, t.TempDir()
	server := startWith(t, launch{database: database, data: data, until: "startup.lead", environment: standbys})
	mark := filepath.Join(data, "copied-until")
	require.Eventually(t, func() bool {
		_, err := os.Stat(mark)
		return err == nil
	}, takeover, 100*time.Millisecond)
	held := hold(t, server)
	began := time.Now()

	server.stop(t)

	held.neverASuccess(t)

	written, err := os.ReadFile(mark) //nolint:gosec // G304: a file of this test's server
	require.NoError(t, err)
	until, err := time.Parse(time.RFC3339Nano, string(written))
	require.NoError(t, err)
	require.Greater(t, until.Sub(began), time.Second, "confirmations of the drain")
}
