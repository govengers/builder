//go:build e2e

package e2e

import (
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
)

// The leader dies, the agent is gone, the new leader has the log half and a third server has more
// of it: the reader gets the longer one (B163).
func TestATakeoverReadsTheLongerCopyOfALogFromAnotherServer(t *testing.T) {
	t.Parallel()
	database := postgres.Database(t) + replicating
	leader := startWith(t, launch{database: database, data: t.TempDir(), until: "startup.lead", environment: standbys})
	next := startWith(t, launch{database: database, data: t.TempDir(), until: "startup.listen", environment: standbys})
	other := startWith(t, launch{database: database, data: t.TempDir(), until: "startup.listen", environment: standbys})
	admin := leader.client(t, adminKey)
	created, err := admin.CreateProject(t.Context(), api.CreateProjectRequest{Name: "builder", Image: unitsImage, Recipes: []api.Recipe{
		recipe("check", 60, "true"),
	}}, nil)
	require.NoError(t, err)
	key, err := admin.CreateKey(t.Context(), api.CreateKeyRequest{Name: "agent-1", Role: api.RoleAgent}, nil)
	require.NoError(t, err)
	agent := unitAgent{FakeAgent: testapplication.DialAgentAt(t, leader.serverURL, testapplication.AgentDial{Key: key.Key})}
	agent.Hello(testapplication.NewHello())
	agent.Send(protocol.Pool{Type: protocol.TypePool, Projects: []protocol.PoolProject{{
		Project: created.ID, Digests: map[string]string{unitsImage: "sha256:" + strings.Repeat("a", 64)},
	}}})
	agent.Capacity(2, 2, 0)

	const first, second = "one line\n", "and another\n"
	const whole = first + second + "and the last\n"
	requested := leader.submit(t, admin, "check")
	assign := agent.assigned(t)
	require.NoError(t, agent.Connection.WriteMessage(websocket.BinaryMessage,
		protocol.EncodeLog(protocol.LogBytes{Assignment: assign.Assignment, Fence: assign.Fence, Data: []byte(whole)})))
	exit := 0
	agent.Send(protocol.Finished{
		Type: protocol.TypeFinished, Assignment: assign.Assignment, Fence: assign.Fence,
		Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit}, LogBytes: int64(len(whole)),
	})
	agent.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: assign.Assignment, Fence: assign.Fence, Bytes: int64(len(whole))})
	_, judged := leader.follow(t, requested.ID.String())
	require.Equal(t, "green", *judged.Verdict)
	next.awaitCopies(t)
	other.awaitCopies(t)

	// what a disk has of a log, as a standby's copy or a former leader's part
	holding := func(data, content string) {
		directory := filepath.Join(data, "runs", requested.ID.String())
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
	stream := next.openLog(t, requested.ID.String())
	for stream.log.Len() < len(first+second) {
		kind, data := stream.read(t)
		require.Equal(t, websocket.BinaryMessage, kind, "%s", data)
		stream.log.Write(data)
	}
	require.Equal(t, first+second, stream.log.String())
}
