//go:build e2e

package e2e

import (
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// The leader dies, the agent is gone, the new leader has the log half and a third server has more
// of it: the reader gets the longer one (B163).
func TestATakeoverReadsTheLongerCopyOfALogFromAnotherServer(t *testing.T) {
	t.Parallel()
	database := maintained.Database(t) + replicating
	leader := startWith(t, launch{database: database, data: t.TempDir(), until: "startup.lead", environment: standbys})
	next := startWith(t, launch{database: database, data: t.TempDir(), until: "startup.listen", environment: standbys})
	other := startWith(t, launch{database: database, data: t.TempDir(), until: "startup.listen", environment: standbys})
	admin, agent := dialBuilder(t, leader, recipe("check", 60, "true"))

	const first, second = "one line\n", "and another\n"
	const whole = first + second + "and the last\n"
	run := judgedGreen(t, leader, admin, agent, whole)
	next.awaitCopies(t)
	other.awaitCopies(t)

	// what a disk has of a log, as a standby's copy or a former leader's part
	holding := func(data, content string) {
		directory := filepath.Join(data, "runs", run)
		require.NoError(t, os.MkdirAll(directory, 0o750))
		require.NoError(t, os.WriteFile(filepath.Join(directory, "log"), []byte(content), 0o600))
	}
	holding(next.data, first)
	holding(other.data, first+second)

	require.NoError(t, agent.Connection.Close())
	// The third server is held while the leader is chosen: it must not be the one that leads.
	require.NoError(t, other.process.Process.Signal(syscall.SIGSTOP))
	t.Cleanup(func() { _ = other.process.Process.Signal(syscall.SIGCONT) }) // before it is stopped
	require.NoError(t, leader.process.Process.Kill())
	<-leader.exited
	*leader.exit = nil // killed on purpose
	// Held no longer than until the lock is won: the new leader asks for the log as it takes over,
	// and waits two seconds at most.
	next.events.await(t, takeover, func(event map[string]any) bool { return event["name"] == "leadership.acquire" })
	require.NoError(t, other.process.Process.Signal(syscall.SIGCONT))
	next.events.await(t, takeover, leads)

	// The log is claimed until its agent's time runs out: what is read is what has come so far.
	stream := next.openLog(t, run)
	for stream.log.Len() < len(first+second) {
		kind, data := stream.read(t)
		require.Equal(t, websocket.BinaryMessage, kind, "%s", data)
		stream.log.Write(data)
	}
	require.Equal(t, first+second, stream.log.String())
}

// dialBuilder creates the project builder with the recipe and dials an agent that has its
// image and two free slots.
func dialBuilder(t *testing.T, leader *builder, check api.Recipe) (*apiclient.Client, unitAgent) {
	t.Helper()
	admin := leader.client(t, adminKey)
	created, err := admin.CreateProject(t.Context(), api.CreateProjectRequest{Name: "builder", Image: unitsImage, Recipes: []api.Recipe{check}}, nil)
	require.NoError(t, err)
	key, err := admin.CreateKey(t.Context(), api.CreateKeyRequest{Name: "agent-1", Role: api.RoleAgent}, nil)
	require.NoError(t, err)
	agent := unitAgent{FakeAgent: testapplication.DialAgentAt(t, leader.serverURL, testapplication.AgentDial{Key: key.Key})}
	agent.Hello(testapplication.NewHello())
	agent.Send(protocol.Pool{Type: protocol.TypePool, Projects: []protocol.PoolProject{{
		Project: created.ID, Digests: map[string]string{unitsImage: "sha256:" + strings.Repeat("a", 64)},
	}}})
	agent.Capacity(2, 2, 0)
	return admin, agent
}

// judgedGreen has the agent run the check of a new run, send its log and its verdict, and answers
// the run's id.
func judgedGreen(t *testing.T, leader *builder, admin *apiclient.Client, agent unitAgent, log string) string {
	t.Helper()
	requested := leader.submit(t, admin, "check")
	assign := agent.assigned(t)
	require.NoError(t, agent.Connection.WriteMessage(websocket.BinaryMessage,
		protocol.EncodeLog(protocol.LogBytes{Assignment: assign.Assignment, Fence: assign.Fence, Data: []byte(log)})))
	exit := 0
	agent.Send(protocol.Finished{
		Type: protocol.TypeFinished, Assignment: assign.Assignment, Fence: assign.Fence,
		Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit}, LogBytes: int64(len(log)),
	})
	agent.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: assign.Assignment, Fence: assign.Fence, Bytes: int64(len(log))})
	_, judged := leader.follow(t, requested.ID.String())
	require.Equal(t, "green", *judged.Verdict)
	return requested.ID.String()
}

// A standby that follows gets an ended log a moment after the run's end, without a new
// connection (B166).
func TestAStandbyCopiesALogAsItsRunEnds(t *testing.T) {
	t.Parallel()
	database := maintained.Database(t) + replicating
	leader := startWith(t, launch{database: database, data: t.TempDir(), until: "startup.lead", environment: standbys})
	next := startWith(t, launch{database: database, data: t.TempDir(), until: "startup.listen", environment: standbys})
	admin, agent := dialBuilder(t, leader, recipe("check", 60, "true"))
	next.awaitCopies(t) // connected and following: what comes now is told as it happens

	run := judgedGreen(t, leader, admin, agent, "one line\n")

	require.EventuallyWithT(t, func(collected *assert.CollectT) {
		content, err := os.ReadFile(filepath.Join(next.data, "runs", run, "log")) //nolint:gosec // the test's own directory
		assert.NoError(collected, err)
		assert.Equal(collected, "one line\n", string(content))
	}, copied, 100*time.Millisecond)
}

// A former leader that leads again holds an old part of a running split run's log, longer than what
// is written so far: the raise removes it before anything is served, and the reader gets the new
// writing (B163).
func TestARaiseWritesAFormerLeadersPartOfASplitRunsLogAnew(t *testing.T) {
	t.Parallel()
	database := maintained.Database(t) + replicating
	leader := startWith(t, launch{database: database, data: t.TempDir(), until: "startup.lead", environment: standbys})
	next := startWith(t, launch{database: database, data: t.TempDir(), until: "startup.listen", environment: standbys})
	split := recipe("check", 60, "true")
	split.Command, split.Parts = nil, []api.RecipePart{{Name: "one", Command: []string{"one"}}, {Name: "two", Command: []string{"two"}}}
	admin, agent := dialBuilder(t, leader, split)
	run := leader.submit(t, admin, "check").ID.String()
	part := agent.assigned(t)
	for part.Command[0] != "one" {
		part = agent.assigned(t)
	}
	const line = "one line\n"
	require.NoError(t, agent.Connection.WriteMessage(websocket.BinaryMessage,
		protocol.EncodeLog(protocol.LogBytes{Assignment: part.Assignment, Fence: part.Fence, Data: []byte(line)})))
	exit := 0
	agent.Send(protocol.Finished{
		Type: protocol.TypeFinished, Assignment: part.Assignment, Fence: part.Fence,
		Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit}, LogBytes: int64(len(line)),
	})
	agent.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: part.Assignment, Fence: part.Fence, Bytes: int64(len(line))})
	// the run's own log says that the first part is over, and the standby has that part's log
	const said = "[builder] ok one" // what the server writes into the run's log of a green part
	require.EventuallyWithT(t, func(collected *assert.CollectT) {
		written, err := os.ReadFile(filepath.Join(leader.data, "runs", run, "log")) //nolint:gosec // the test's own directory
		assert.NoError(collected, err)
		assert.Contains(collected, string(written), said)
		copied, err := os.ReadFile(filepath.Join(next.data, "runs", part.Run.String(), "log"))
		assert.NoError(collected, err)
		assert.Equal(collected, line, string(copied))
	}, copied, 100*time.Millisecond)
	// what the other one kept of the run's log from a time it led
	const former = "written by a former leader\n"
	directory := filepath.Join(next.data, "runs", run)
	require.NoError(t, os.MkdirAll(directory, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(directory, "log"), []byte(strings.Repeat(former, 1000)), 0o600))

	require.NoError(t, agent.Connection.Close())
	require.NoError(t, leader.process.Process.Kill())
	<-leader.exited
	*leader.exit = nil // killed on purpose
	next.events.await(t, takeover, leads)
	require.Eventually(t, func() bool { return ready(next) }, takeover, 100*time.Millisecond)

	stream := next.openLog(t, run)
	for !strings.Contains(stream.log.String(), said) {
		kind, data := stream.read(t)
		require.Equal(t, websocket.BinaryMessage, kind, "%s", data)
		stream.log.Write(data)
		require.NotContains(t, stream.log.String(), former)
	}
	require.Equal(t, 1, strings.Count(stream.log.String(), said))
}
