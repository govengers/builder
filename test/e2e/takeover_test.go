//go:build e2e

package e2e

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/builder/pkg/apiclient"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/internal/testwait"
	"github.com/govengers/builder/pkg/api"
)

// How long after a fault the standby leads, and after that the agent is back (plan 2.5).
const (
	killedTakeover  = 10 * time.Second
	killedAgentBack = 18 * time.Second
	frozenTakeover  = 40 * time.Second
	frozenAgentBack = 15 * time.Second
	cutTakeover     = 40 * time.Second
	// cutBack is by when the agent and the followers of a cut leader are at the next one, from
	// the cut on.
	cutBack = 45 * time.Second
	// withoutTree is for how long a run is watched that a new leader must not give out yet.
	withoutTree = 10 * time.Second
	// A process that is killed closes its sockets; one that stands still is given up by the
	// agent after 15 s without a frame; one cut off from its database pauses after 20 s without
	// a confirmation (B162).
	killedLost = 5 * time.Second
	frozenLost = 20 * time.Second
	cutPause   = 21 * time.Second
	// frozenFor is when the frozen leader runs again at the latest; a full run wakes it only then.
	frozenFor = 60 * time.Second
)

// A run on the installation as it is, no server lost: what the takeover cases are judged against.
func TestTakeoverBaselineRun(t *testing.T) {
	t.Parallel()
	command := held(t, 0)
	installed := startInstallation(t, command.recipe("count"), recipe("green", 60, "true"))
	run := installed.front.submit(t, installed.admin, "count").ID.String()
	followed := installed.follow(t, run, heldMarker)
	followed.awaitMarker(t)
	command.release(t)
	installed.requireSound(t, run, command, followed)
}

// The leader's process is killed while the agent runs a command and a caller follows its log
// (plan 2.5, timeline c): the command goes on, the standby leads, and the log is whole.
func TestTakeoverOfAKilledLeader(t *testing.T) {
	t.Parallel()
	command := held(t, 3)
	waiting := newBacklog(t)
	installed := startInstallation(t, append(waiting.recipes(), command.recipe("count"), recipe("green", 60, "true"))...)
	former, epoch := leading(t, installed.leader)
	run := installed.front.submit(t, installed.admin, "count").ID.String()
	followed := installed.follow(t, run, heldMarker)
	followed.awaitMarker(t)
	waiting.fill(t, installed)

	fault := time.Now()
	require.NoError(t, installed.leader.process.Process.Kill())
	<-installed.leader.exited
	*installed.leader.exit = nil // killed on purpose
	raised, led := installed.requireTakeover(t, fault, killedTakeover, epoch)
	installed.agent.requireLost(t, "the agent's socket", fault, killedLost)
	installed.callers.requireLost(t, "the follower's stream", fault, killedLost)
	installed.agent.requireBack(t, comeback{"the agent", fault, led, killedAgentBack, installed.standby, raised})
	command.release(t)
	waiting.release(t)
	installed.requireSound(t, run, command, followed)
	installed.requireNoWriteAfter(t, former, raised)
	waiting.requireRun(t, installed)
}

// The leader stands still for longer than a standby waits (timeline d): it is ended by the
// standby, and once it runs again it writes nothing.
func TestTakeoverOfALeaderThatStandsStill(t *testing.T) {
	t.Parallel()
	command := held(t, 0)
	waiting := newBacklog(t)
	installed := startInstallation(t, append(waiting.recipes(), command.recipe("count"), recipe("green", 60, "true"), recipe("done", 60, "echo", "done"))...)
	former, epoch := leading(t, installed.leader)
	done := installed.finish(t)
	run := installed.front.submit(t, installed.admin, "count").ID.String()
	followed := installed.follow(t, run, heldMarker)
	followed.awaitMarker(t)
	waiting.fill(t, installed)

	underWay := installed.writeUnderWay(t, former)

	fault := time.Now()
	freeze(t, installed.leader)
	// whatever the takeover does, the frozen leader runs again frozenFor after the fault at the latest
	thaw := time.AfterFunc(frozenFor, func() { _ = installed.leader.process.Process.Signal(syscall.SIGCONT) })
	t.Cleanup(func() { thaw.Stop() })
	before := filesOf(t, installed.leader.data)
	done.requireHeld(t, before)
	underWay.release(t, epoch+1, fault)
	raised, led := installed.requireTakeover(t, fault, frozenTakeover, epoch)
	// The leader wakes once the takeover is done. A full run (FULL=true, the nightly one) wakes it
	// long after instead: what it still believes must be refused then as well.
	if os.Getenv("FULL") == "true" {
		time.Sleep(time.Until(fault.Add(frozenFor)))
	}
	require.NoError(t, installed.leader.process.Process.Signal(syscall.SIGCONT))
	requireDeposed(t, installed.leader)
	copies := requireUnchanged(t, before, installed.leader.data, installed.raisedAt(t), run, waiting.running)
	copied := copies[0]
	waiting.copied = copies[1]
	installed.agent.requireLost(t, "the agent's socket", fault, frozenLost)
	installed.agent.requireBack(t, comeback{"the agent", fault, led, frozenAgentBack, installed.standby, raised})
	command.release(t)
	waiting.release(t)
	log := installed.requireSound(t, run, command, followed)
	require.True(t, strings.HasPrefix(log, copied), "the former leader's copy of the log:\n%s", copied)
	installed.requireNoWriteAfter(t, former, raised)
	waiting.requireRun(t, installed)
}

// A run is pushed while the standby stands still, and the leader is killed before the standby has
// copied it: the next leader has its tree only from the push kept in the database (B167), and
// gives the run out only once that is replayed into its repository (B166).
func TestTakeoverGivesARunOutOnlyWithItsTree(t *testing.T) {
	t.Parallel()
	command := held(t, 0)
	waiting := newBacklog(t)
	installed := startInstallation(t, append(waiting.recipes(), command.recipe("count"), recipe("green", 60, "true"))...)
	run := installed.front.submit(t, installed.admin, "count").ID.String()
	followed := installed.follow(t, run, heldMarker)
	followed.awaitMarker(t)
	installed.standby.awaitCopies(t)

	freeze(t, installed.standby)
	waiting.fill(t, installed)
	require.NoError(t, installed.leader.process.Process.Kill())
	<-installed.leader.exited
	*installed.leader.exit = nil // killed on purpose

	// The replay waits for the table of the pushes' bytes: the test's hold on it keeps the next
	// leader without the tree while the agent comes back with free slots.
	holder := connect(t, installed.database)
	holding, err := holder.Begin(t.Context())
	require.NoError(t, err)
	_, err = holding.Exec(t.Context(), "LOCK TABLE pushed_pack_chunks IN ACCESS EXCLUSIVE MODE")
	require.NoError(t, err)
	require.NoError(t, installed.standby.process.Process.Signal(syscall.SIGCONT))
	installed.standby.events.await(t, takeover, leads)
	command.release(t)
	waiting.release(t)
	testwait.Never(t, func() bool {
		stored, err := installed.admin.GetRunsItem(t.Context(), apiclient.RunsItemParameters{ID: uuid.MustParse(waiting.queued)})
		return err == nil && stored.State != api.RunState("queued")
	}, withoutTree, 100*time.Millisecond, "the run was given out without its tree")
	require.NoError(t, holding.Commit(t.Context()))
	waiting.requireRun(t, installed)
}

// The leader is killed between a run's verdict and the standby's copy of its log: the agent was
// not told to forget the log, so the new leader gets it (design B166).
func TestTakeoverOfALeaderKilledBeforeAStandbyHasTheLog(t *testing.T) {
	t.Parallel()
	command := held(t, 0)
	installed := startInstallation(t, command.recipe("count"), recipe("green", 60, "true"))
	_, epoch := leading(t, installed.leader)
	installed.standby.awaitCopies(t)
	run := installed.front.submit(t, installed.admin, "count").ID.String()
	followed := installed.follow(t, run, heldMarker)
	followed.awaitMarker(t)

	freeze(t, installed.standby) // connected, and it takes no copy
	command.release(t)
	log, _ := followed.ended(t) // the verdict is told; the settled waits 5 s for the standby
	fault := time.Now()
	require.NoError(t, installed.leader.process.Process.Kill())
	<-installed.leader.exited
	*installed.leader.exit = nil // killed on purpose
	copied := filepath.Join(installed.standby.data, "runs", run, "log")
	require.NoFileExists(t, copied)
	require.NoError(t, installed.standby.process.Process.Signal(syscall.SIGCONT))

	installed.requireTakeover(t, fault, killedTakeover, epoch)
	require.EventuallyWithT(t, func(check *assert.CollectT) {
		kept, err := os.ReadFile(copied) //nolint:gosec // G304: a file of this test's server
		assert.NoError(check, err)
		assert.Equal(check, log, string(kept))
	}, takeover, 100*time.Millisecond, "the new leader got the log from the agent")
	installed.requireSound(t, run, command, followed)
}

// A run that asked to go first takes the free slot before an earlier one of its project, and one
// that asked to go last only after one asked later (B174), also from the next leader, which has the
// order only from the record.
func TestTakeoverKeepsARunThatGoesFirstAhead(t *testing.T) {
	t.Parallel()
	command, other := held(t, 0), held(t, 0)
	installed := startInstallation(t, command.recipe("count"), other.recipe("other"), recipe("green", 60, "true"))
	_, epoch := leading(t, installed.leader)
	running := installed.front.submit(t, installed.admin, "count").ID.String()
	installed.follow(t, running, heldMarker).awaitMarker(t)
	kept := installed.front.submit(t, installed.admin, "other").ID.String() // holds the second slot
	installed.follow(t, kept, heldMarker).awaitMarker(t)
	yielding := installed.front.submitAs(t, installed.admin, api.RequestRunRequest{Project: "builder", Recipe: "green", Last: new(true)}).ID
	earlier := installed.front.submit(t, installed.admin, "green").ID
	first := installed.front.submitAs(t, installed.admin, api.RequestRunRequest{Project: "builder", Recipe: "green", First: new(true)}).ID
	installed.standby.awaitCopies(t)

	fault := time.Now()
	require.NoError(t, installed.leader.process.Process.Kill())
	<-installed.leader.exited
	*installed.leader.exit = nil // killed on purpose
	installed.requireTakeover(t, fault, killedTakeover, epoch)
	command.release(t) // one slot, for the three that wait

	read := func(id uuid.UUID) api.RunItem {
		log, ended := installed.follow(t, id.String(), "").ended(t)
		installed.requireVerdict(t, id.String(), ended, log, 0)
		stored, err := installed.admin.GetRunsItem(t.Context(), apiclient.RunsItemParameters{ID: id})
		require.NoError(t, err)
		return *stored
	}
	ahead, behind, last := read(first), read(earlier), read(yielding)
	other.release(t)

	require.True(t, ahead.First)
	require.False(t, behind.First)
	require.True(t, ahead.StartedAt.Before(*behind.StartedAt), "first at %s, the earlier one at %s", ahead.StartedAt, behind.StartedAt)
	require.True(t, last.Last)
	require.True(t, behind.StartedAt.Before(*last.StartedAt), "the later one at %s, the one that goes last at %s", behind.StartedAt, last.StartedAt)
}

// A key bound to projects by the API keeps its agent to them, also at the next leader, which has
// the list only from the record (B175).
func TestTakeoverKeepsAKeyBoundToItsProjects(t *testing.T) {
	t.Parallel()
	database := maintained.Database(t) + replicating
	leader := startWith(t, launch{database: database, data: t.TempDir(), until: "startup.lead", environment: standbys})
	next := startWith(t, launch{database: database, data: t.TempDir(), until: "startup.listen", environment: standbys})
	admin := leader.client(t, adminKey)
	for _, name := range []string{"builder", "other"} {
		_, err := admin.CreateProject(t.Context(), api.CreateProjectRequest{Name: name, Image: unitsImage, Recipes: []api.Recipe{recipe("check", 60, "true")}}, nil)
		require.NoError(t, err)
	}
	key, err := admin.CreateKey(t.Context(), api.CreateKeyRequest{Name: "agent-1", Role: api.RoleAgent}, nil)
	require.NoError(t, err)
	_, err = admin.SetKeyProjects(t.Context(), apiclient.SetKeyProjectsParameters{ID: key.ID}, api.SetKeyProjectsRequest{Projects: []string{"other"}}, nil)
	require.NoError(t, err)
	next.awaitCopies(t)

	require.NoError(t, leader.process.Process.Kill())
	<-leader.exited
	*leader.exit = nil // killed on purpose
	leadingWithin(t, next, lateTakeover)
	agent := testapplication.DialAgentAt(t, next.serverURL, testapplication.AgentDial{Key: key.Key})

	targets := agent.Hello(testapplication.NewHello()).PoolTargets
	require.Len(t, targets, 1)
	require.Equal(t, "other", targets[0].ProjectName)
	listed, err := next.client(t, adminKey).GetAgents(t.Context())
	require.NoError(t, err)
	require.Equal(t, []string{"other"}, listed.Items[0].KeyProjects)
}

// freeze stops the server's process where it stands.
func freeze(t *testing.T, server *builder) {
	t.Helper()
	require.NoError(t, server.process.Process.Signal(syscall.SIGSTOP))
	t.Cleanup(func() { _ = server.process.Process.Signal(syscall.SIGCONT) })
}

// requireDeposed waits for a former leader's end: it fails because another server raised the
// epoch.
func requireDeposed(t *testing.T, server *builder) {
	t.Helper()
	select {
	case <-server.exited:
	case <-time.After(takeover):
		t.Fatal("the former leader goes on")
	}
	require.Error(t, *server.exit)
	require.Contains(t, server.events.text(), "another server raised the epoch")
	*server.exit = nil // ended as it should
}

// heldWrites are writes of the leader that wait for a lock of the test's own.
type heldWrites struct {
	database string
	lock     pgx.Tx
}

// writeUnderWay has the leader, whose sessions are named former, in the middle of writing: run
// requests whose audit entries wait for a lock the test holds. A leader with nothing under way
// writes nothing late whatever ends its sessions.
func (i *installation) writeUnderWay(t *testing.T, former string) heldWrites {
	t.Helper()
	lock, err := connect(t, i.database).Begin(t.Context())
	require.NoError(t, err)
	_, err = lock.Exec(t.Context(), "LOCK TABLE livewire_audit IN EXCLUSIVE MODE")
	require.NoError(t, err)
	admin := i.leader.client(t, adminKey)
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	var requests sync.WaitGroup
	for range 3 {
		requests.Go(func() {
			// no answer comes while it stands still, and what comes later is of no interest
			_, _ = admin.RequestRun(ctx, api.RequestRunRequest{Project: "builder", Recipe: "green"}, nil)
		})
	}
	t.Cleanup(func() {
		cancel()
		requests.Wait()
	})
	awaitCount(t, connect(t, i.database), 3, "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND application_name = '"+former+"'")
	return heldWrites{database: i.database, lock: lock}
}

// release lets the lock go once the epoch is raised, late enough for the new leader to have
// ended the former one's sessions, and before it is long held up itself. A raise later than a
// frozen leader's takeover may take fails here: by then the leader may run again and keep it.
func (w heldWrites) release(t *testing.T, raised int64, fault time.Time) {
	t.Helper()
	connection := connect(t, w.database)
	for epoch := int64(0); epoch < raised; time.Sleep(20 * time.Millisecond) {
		require.NoError(t, connection.QueryRow(t.Context(), "SELECT epoch FROM leadership").Scan(&epoch))
		require.Less(t, time.Since(fault), frozenTakeover, "the standby leads: it has not raised the epoch")
	}
	time.Sleep(time.Second)
	require.NoError(t, w.lock.Commit(t.Context()))
}

// The switch: the first server with STANDBYS after one without takes over under a later epoch,
// with no copied-until and no other server's report. It finds nothing missing and is complete.
func TestTakeoverByTheFirstServerWithStandbysIsComplete(t *testing.T) {
	t.Parallel()
	database, data := maintained.Database(t)+replicating, t.TempDir()
	alone := startWith(t, launch{database: database, data: data, until: "startup.lead"})
	alone.stop(t)

	first := startWith(t, launch{database: database, data: data, until: "startup.lead", environment: standbys})

	takenOver := first.events.await(t, takeover, named("replica.takeover"))
	require.Equal(t, true, takenOver["replica"].(map[string]any)["complete"], "%v", takenOver) //nolint:forcetypeassert // the event's own
}
