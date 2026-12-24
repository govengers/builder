package controller_test

import (
	"context"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/controller"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// The agents' socket (design B82) is driven by a fake agent over a real socket.

// agentBounds are the agent application's bounds of a workspace, which each welcome names (B82).
func agentBounds() model.TreeBounds { return model.TreeBounds{MaximumFiles: 7, MaximumBytes: 1 << 20} }

func agentApplication(t *testing.T) *testapplication.Application {
	t.Helper()
	return testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		Idle: true, TreeBounds: agentBounds(), AgentRhythm: controller.AgentRhythm{HelloTimeout: 300 * time.Millisecond, IdleTimeout: 2 * time.Second, PingInterval: 500 * time.Millisecond},
	})
}

// revocationApplication is agentApplication for a test that revokes a key between a dial and its
// hello: the revocation, an API call, takes longer than the 300 ms hello deadline on a loaded host,
// and a dial that closed for its missing hello says nothing of the revocation.
func revocationApplication(t *testing.T) *testapplication.Application {
	t.Helper()
	return testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		Idle: true, AgentRhythm: controller.AgentRhythm{HelloTimeout: 30 * time.Second, IdleTimeout: 2 * time.Second, PingInterval: 500 * time.Millisecond},
	})
}

// agents is the live resource agents as an admin reads it, within 10 s: Eventually waits look with
// it, and a hung look must not outlive them.
func agents(t *testing.T, application *testapplication.Application) []api.AgentItem {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	list, err := application.Client(t, testapplication.AdminKey).GetAgents(ctx)
	require.NoError(t, err)
	return list.Items
}

func connections(t *testing.T, application *testapplication.Application, outcome string) float64 {
	t.Helper()
	return testutil.ToFloat64(application.Agents.Dials().WithLabelValues(outcome))
}

func TestAnAgentSaysHelloAndIsWelcomedWithItsGeneration(t *testing.T) {
	t.Parallel()
	application := agentApplication(t)
	keyID, key := application.IssueAgentKey(t, "agent-1")
	hello := testapplication.NewHello()

	first := application.DialAgent(t, testapplication.AgentDial{Key: key})
	welcome := first.Hello(hello)
	require.Equal(t, int64(1), welcome.Generation)
	require.Equal(t, int(testapplication.AgentGrace/time.Second), welcome.GraceSeconds)
	require.Empty(t, welcome.Assignments)
	require.Equal(t, &protocol.WorkspaceBounds{MaximumFiles: agentBounds().MaximumFiles, MaximumBytes: agentBounds().MaximumBytes}, welcome.WorkspaceBounds)
	listed := agents(t, application)
	require.Len(t, listed, 1)
	require.Equal(t, keyID, listed[0].ID)
	require.Equal(t, hello.Session, listed[0].Session)
	require.Equal(t, 2, listed[0].Capacity)
	require.Nil(t, listed[0].DisconnectedAt, "connected")

	// A newer hello of the agent replaces the connection without ending the agent's.
	second := application.DialAgent(t, testapplication.AgentDial{Key: key})
	require.Equal(t, int64(2), second.Hello(testapplication.NewHello()).Generation)
	require.Equal(t, protocol.CloseReplaced, first.AwaitClose(), "the older connection is replaced")
	require.True(t, application.Agents.Current(keyID, 2))
	listed = agents(t, application)
	require.Equal(t, int64(2), listed[0].Generation)
	require.Nil(t, listed[0].DisconnectedAt, "the replaced connection's end records nothing")

	require.NoError(t, second.Connection.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, "")))
	require.Eventually(t, func() bool { return agents(t, application)[0].DisconnectedAt != nil }, 10*time.Second, 20*time.Millisecond,
		"the current connection's end is recorded")
	require.Equal(t, float64(2), connections(t, application, "accepted"))
}

// The leader says the architecture a hello names on the connection's event, which goes out at its end
// (B130).
func TestTheLeaderSaysTheAgentsArchitecture(t *testing.T) {
	t.Parallel()
	application := agentApplication(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	hello := testapplication.NewHello()
	hello.Architecture = protocol.Architecture{GoArch: "arm64", GoARM64: "v8.0,lse"}
	agent.Hello(hello)
	require.NoError(t, agent.Connection.Close()) // the connection's event goes out at its end
	application.Events.AwaitFields(t, map[string]string{"agent.goarch": "arm64", "agent.go_level": "v8.0,lse"})
}

func TestADialIsRefusedWithItsCloseCode(t *testing.T) {
	t.Parallel()
	application := agentApplication(t)
	_, agentKey := application.IssueAgentKey(t, "agent-1")
	_, memberKey := application.IssueKey(t, "member", model.RoleMember)
	cases := map[string]struct {
		dial  testapplication.AgentDial
		hello string // a first frame; none when empty
		code  int
	}{
		"no key":          {dial: testapplication.AgentDial{}, code: protocol.CloseUnauthorized},
		"an unknown key":  {dial: testapplication.AgentDial{Key: "bld_unknown"}, code: protocol.CloseUnauthorized},
		"a member's key":  {dial: testapplication.AgentDial{Key: memberKey}, code: protocol.CloseUnauthorized},
		"another version": {dial: testapplication.AgentDial{Key: agentKey, Subprotocols: []string{"builder-agent.1"}}, code: protocol.CloseVersion},
		// an agent of version 2 would drop a part's shard and run it as the whole part
		"the version before shards":     {dial: testapplication.AgentDial{Key: agentKey, Subprotocols: []string{"builder-agent.2"}}, code: protocol.CloseVersion},
		"the version before pulls":      {dial: testapplication.AgentDial{Key: agentKey, Subprotocols: []string{"builder-agent.3"}}, code: protocol.CloseVersion},
		"no hello in time":              {dial: testapplication.AgentDial{Key: agentKey}, code: protocol.CloseNoHello},
		"a malformed first frame":       {dial: testapplication.AgentDial{Key: agentKey}, hello: `{"type":`, code: websocket.CloseInvalidFramePayloadData},
		"a first frame of another type": {dial: testapplication.AgentDial{Key: agentKey}, hello: `{"type":"capacity"}`, code: websocket.CloseInvalidFramePayloadData},
		"a key that does not authenticate with another version": {
			dial: testapplication.AgentDial{Key: memberKey, Subprotocols: []string{"builder-agent.1"}}, code: protocol.CloseUnauthorized,
		},
		"a first frame that is not UTF-8": {dial: testapplication.AgentDial{Key: agentKey}, hello: "{\"type\":\"hello\",\"version\":\"\xff\"}", code: websocket.CloseInvalidFramePayloadData},
		"a version with a NUL": {
			dial: testapplication.AgentDial{Key: agentKey}, code: websocket.CloseInvalidFramePayloadData,
			hello: `{"type":"hello","session":"` + uuid.NewString() + `","version":"1\u0000","limits":{"cpus":1,"memory":1,"processes":1},"capacity":{"runs":2,"free":0}}`,
		},
		"a hello without an architecture (B130)": {
			dial: testapplication.AgentDial{Key: agentKey}, code: websocket.CloseInvalidFramePayloadData,
			hello: `{"type":"hello","session":"` + uuid.NewString() + `","version":"1","limits":{"cpus":1,"memory":1,"processes":1},"capacity":{"runs":2,"free":0}}`,
		},
		"a hello of an architecture the agents do not run on (B130)": {
			dial: testapplication.AgentDial{Key: agentKey}, code: websocket.CloseInvalidFramePayloadData,
			hello: `{"type":"hello","session":"` + uuid.NewString() + `","version":"1","goarch":"riscv64","limits":{"cpus":1,"memory":1,"processes":1},"capacity":{"runs":2,"free":0}}`,
		},
		"a hello with free slots": {
			dial: testapplication.AgentDial{Key: agentKey}, code: websocket.CloseInvalidFramePayloadData,
			hello: `{"type":"hello","session":"` + uuid.NewString() + `","version":"1","limits":{"cpus":1,"memory":1,"processes":1},"capacity":{"runs":2,"free":2}}`,
		},
	}
	for name, testCase := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			agent := application.DialAgent(t, testCase.dial)
			if testCase.hello != "" {
				agent.SendRaw(testCase.hello)
			}
			require.Equal(t, testCase.code, agent.AwaitClose())
		})
	}
}

// A server that executes the runs itself (EXECUTION=server) refuses an agent's hello with 4410, so an
// agent started beside it says why it gets no run; it counts the refusal (W8g).
func TestAServerThatExecutesItselfRefusesAnAgent(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		Idle: true, TreeBounds: agentBounds(), ServerExecutes: true,
		AgentRhythm: controller.AgentRhythm{HelloTimeout: 2 * time.Second, IdleTimeout: 2 * time.Second, PingInterval: 500 * time.Millisecond},
	})
	_, key := application.IssueAgentKey(t, "agent-1")
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Send(testapplication.NewHello())
	require.Equal(t, protocol.CloseServerExecutes, agent.AwaitClose())
	listed, err := application.Agents.List(t.Context())
	require.NoError(t, err)
	require.Empty(t, listed, "no connection was recorded")
}

func TestAFrameOfAnUnknownTypeIsIgnoredAndAMalformedOneCloses(t *testing.T) {
	t.Parallel()
	application := agentApplication(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(testapplication.NewHello())

	agent.SendRaw(`{"type":"a frame of a later version","x":1}`)
	agent.SendRaw(`[1, 2]`)
	require.Equal(t, websocket.CloseInvalidFramePayloadData, agent.AwaitClose(), "the unknown frame passed; the malformed one closed")
}

func TestAnAgentWithoutAFrameForTheIdleBoundIsDisconnected(t *testing.T) {
	t.Parallel()
	application := agentApplication(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key, Silent: true})
	agent.Hello(testapplication.NewHello())
	// The silent agent answers no ping: the server hears nothing.
	require.Eventually(t, func() bool { return agents(t, application)[0].DisconnectedAt != nil }, 10*time.Second, 50*time.Millisecond)
	require.Equal(t, float64(1), testutil.ToFloat64(application.Agents.Disconnects().WithLabelValues("idle")))
}

// A fake agent answers the server's pings while its test does something else, as a real agent
// does: a test step longer than the idle bound (a loaded runner) is no idle disconnect. Before,
// the fake agent answered pings only inside a read, and the agent-socket tests failed under load
// with "close 1006 (abnormal closure): unexpected EOF".
func TestAFakeAgentAnswersPingsBetweenItsTestsReads(t *testing.T) {
	t.Parallel()
	application := agentApplication(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(testapplication.NewHello())
	// Looked at from the test's goroutine: require.Never would leave its last look running past the
	// test's end, whose context then cancels that look's request.
	for until := time.Now().Add(3 * time.Second); time.Now().Before(until); {
		require.Nil(t, agents(t, application)[0].DisconnectedAt, "connected past the 2 s idle bound without a read of its test")
		select {
		case <-time.After(50 * time.Millisecond):
		case <-t.Context().Done():
		}
	}
	// The server still reads the connection: a malformed frame closes it 1007, not an idle end.
	agent.SendRaw(`[1, 2]`)
	require.Equal(t, websocket.CloseInvalidFramePayloadData, agent.AwaitClose())
	require.Zero(t, testutil.ToFloat64(application.Agents.Disconnects().WithLabelValues("idle")), "no idle disconnect")
}

func TestARevokedKeyClosesItsAgentsConnection(t *testing.T) {
	t.Parallel()
	application := agentApplication(t)
	keyID, key := application.IssueAgentKey(t, "agent-1")
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(testapplication.NewHello())

	_, err := application.Client(t, testapplication.AdminKey).RevokeKey(t.Context(), apiclient.RevokeKeyParameters{ID: keyID}, nil)
	require.NoError(t, err)
	require.Equal(t, protocol.CloseUnauthorized, agent.AwaitClose(), "at once, through the keys' change feed (B82)")
	again := application.DialAgent(t, testapplication.AgentDial{Key: key}) // its key is read after the revocation
	require.Equal(t, protocol.CloseUnauthorized, again.AwaitClose(), "its later dials are refused, before any hello")
	requireNoConnection(t, application, keyID)
}

func TestAnAgentKeyMayDoNothingButDialTheAgentsSocket(t *testing.T) {
	t.Parallel()
	application := agentApplication(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	_, err := application.Client(t, key).GetRuns(t.Context(), apiclient.RunsListQuery{})
	requireRefusal(t, err, http.StatusUnauthorized)
	_, err = application.Client(t, key).GetAgents(t.Context())
	requireRefusal(t, err, http.StatusUnauthorized)
}

// A key revoked while its agent's dial waits for the hello never gets a connection: the record
// takes the hello only of an active agent key (B82). The server reads the dial's key after the
// upgrade, so the revocation may come before that read (the dial is refused before its hello) or
// after it (the hello is refused); both end 4401.
func TestAKeyRevokedBeforeItsHelloGetsNoConnection(t *testing.T) {
	t.Parallel()
	application := revocationApplication(t)
	keyID, key := application.IssueAgentKey(t, "agent-1")
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	_, err := application.Client(t, testapplication.AdminKey).RevokeKey(t.Context(), apiclient.RevokeKeyParameters{ID: keyID}, nil)
	require.NoError(t, err)

	agent.SendUnlessClosed(testapplication.NewHello())
	require.Equal(t, protocol.CloseUnauthorized, agent.AwaitClose())
	require.False(t, application.Agents.Current(keyID, 1))
	require.Empty(t, agents(t, application), "nothing recorded")
}

// oversizedHello is a hello of 5 MiB, over the socket's read limit of 4 MiB.
func oversizedHello() string {
	return `{"type":"hello","version":"` + strings.Repeat("v", 5<<20) + `"}`
}

func TestAHelloInSeveralFramesIsOneHello(t *testing.T) {
	t.Parallel()
	application := agentApplication(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key, WriteBufferSize: 64})
	require.Equal(t, int64(1), agent.Hello(testapplication.NewHello()).Generation, "the frames of one message are read as one")
}

// A revocation that races a replacement leaves no connection of its key: the old one and the
// pending one both close with 4401 (B82). Here the revocation comes once the server read the
// pending dial's key and waits for its hello, so the hello meets the hub's Connect, which refuses
// it.
func TestARevocationThatRacesAReplacementLeavesNoConnection(t *testing.T) {
	t.Parallel()
	application := revocationApplication(t)
	keyID, key := application.IssueAgentKey(t, "agent-1")
	connected := application.DialAgent(t, testapplication.AgentDial{Key: key})
	connected.Hello(testapplication.NewHello())
	read := make(chan struct{}, 1)
	application.AgentSockets.OnKeyRead(func() { read <- struct{}{} })
	pending := application.DialAgent(t, testapplication.AgentDial{Key: key})
	testapplication.Receive(t, read, 30*time.Second, "the read of the pending dial's key")

	_, err := application.Client(t, testapplication.AdminKey).RevokeKey(t.Context(), apiclient.RevokeKeyParameters{ID: keyID}, nil)
	require.NoError(t, err)
	pending.Send(testapplication.NewHello()) // the server waits for it: the dial is open
	require.Equal(t, protocol.CloseUnauthorized, pending.AwaitClose())
	require.Equal(t, protocol.CloseUnauthorized, connected.AwaitClose())
	requireNoConnection(t, application, keyID)
}

// requireNoConnection waits until the key has no connection of either generation: the server ends
// a closed connection right after its close frame, not before the agent reads it.
func requireNoConnection(t *testing.T, application *testapplication.Application, keyID uuid.UUID) {
	t.Helper()
	require.Eventually(t, func() bool {
		return !application.Agents.Current(keyID, 1) && !application.Agents.Current(keyID, 2)
	}, 5*time.Second, 10*time.Millisecond)
}

func TestAFrameThatIsNotUTF8Closes(t *testing.T) {
	t.Parallel()
	application := agentApplication(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(testapplication.NewHello())
	agent.SendRaw("{\"type\":\"x\",\"y\":\"\xff\"}")
	require.Equal(t, websocket.CloseInvalidFramePayloadData, agent.AwaitClose())
}

// A hello is read within the socket's read limit, never into unbounded memory.
func TestAHelloOverTheReadLimitCloses(t *testing.T) {
	t.Parallel()
	// Writing the 5 MiB takes longer than the other tests' hello bound on a loaded runner.
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		Idle: true, AgentRhythm: controller.AgentRhythm{HelloTimeout: 30 * time.Second, IdleTimeout: 30 * time.Second, PingInterval: 5 * time.Second},
	})
	_, key := application.IssueAgentKey(t, "agent-1")
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	_ = agent.Connection.WriteMessage(websocket.TextMessage, []byte(oversizedHello())) // the server may close before it is written
	require.Equal(t, websocket.CloseMessageTooBig, agent.AwaitClose())
}

// An admin forgets an agent only while it has no connection; the record then shows when (B85).
// The runtime a hello names reaches the policy of the agent's runs and what the API says of the
// agent (B150).
func TestTheRuntimeOfAHelloReachesThePolicyAndTheAPI(t *testing.T) {
	t.Parallel()
	application := agentApplication(t)
	dockerID, dockerKey := application.IssueAgentKey(t, "agent-docker")
	clusterID, clusterKey := application.IssueAgentKey(t, "agent-cluster")
	application.DialAgent(t, testapplication.AgentDial{Key: dockerKey}).Hello(testapplication.NewHello())
	cluster := application.DialAgent(t, testapplication.AgentDial{Key: clusterKey})
	hello := testapplication.NewHello()
	hello.Runtime = model.RuntimeKubernetes
	cluster.Hello(hello)

	named := map[uuid.UUID]string{}
	for _, agent := range agents(t, application) {
		named[agent.ID] = agent.Runtime
	}
	require.Equal(t, map[uuid.UUID]string{dockerID: model.RuntimeDocker, clusterID: model.RuntimeKubernetes}, named)
	require.NotEmpty(t, application.Agents.AgentPolicy(dockerID))
	require.NotEqual(t, application.Agents.AgentPolicy(dockerID), application.Agents.AgentPolicy(clusterID))

	require.NoError(t, cluster.Connection.Close())
	require.Eventually(t, func() bool {
		return slices.ContainsFunc(agents(t, application), func(agent api.AgentItem) bool { return agent.ID == clusterID && agent.DisconnectedAt != nil })
	}, 5*time.Second, 10*time.Millisecond)
	forgotten, err := application.Client(t, testapplication.AdminKey).ForgetAgent(t.Context(), apiclient.ForgetAgentParameters{ID: clusterID}, nil)
	require.NoError(t, err)
	require.Equal(t, model.RuntimeKubernetes, forgotten.Runtime)
}

func TestAnAgentIsForgottenOnlyWithoutAConnection(t *testing.T) {
	t.Parallel()
	application := agentApplication(t)
	keyID, key := application.IssueAgentKey(t, "agent-1")
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(testapplication.NewHello())
	admin := application.Client(t, testapplication.AdminKey)

	_, err := admin.ForgetAgent(t.Context(), apiclient.ForgetAgentParameters{ID: keyID}, nil)
	requireRefusal(t, err, http.StatusConflict)
	_, err = admin.ForgetAgent(t.Context(), apiclient.ForgetAgentParameters{ID: uuid.New()}, nil)
	requireRefusal(t, err, http.StatusNotFound)

	require.NoError(t, agent.Connection.Close())
	// The record shows the disconnect after the hub ended the connection.
	require.Eventually(t, func() bool { return agents(t, application)[0].DisconnectedAt != nil }, 5*time.Second, 10*time.Millisecond)
	forgotten, err := admin.ForgetAgent(t.Context(), apiclient.ForgetAgentParameters{ID: keyID}, nil)
	require.NoError(t, err)
	require.NotNil(t, forgotten.ForgottenAt)
	require.Equal(t, forgotten.ForgottenAt, agents(t, application)[0].ForgottenAt)
}

// An agent the hub has no connection of is forgotten even when its disconnect's write was lost:
// the forget writes it (B85).
func TestAnAgentWhoseDisconnectWasLostIsForgotten(t *testing.T) {
	t.Parallel()
	application := agentApplication(t)
	keyID, key := application.IssueAgentKey(t, "agent-1")
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(testapplication.NewHello())
	require.NoError(t, agent.Connection.Close())
	require.Eventually(t, func() bool { return agents(t, application)[0].DisconnectedAt != nil }, 5*time.Second, 10*time.Millisecond)
	_, err := application.Pool.Exec(t.Context(), "UPDATE agents SET disconnected_at = NULL WHERE key_id = $1", keyID) // the write a pause lost
	require.NoError(t, err)

	forgotten, err := application.Client(t, testapplication.AdminKey).ForgetAgent(t.Context(), apiclient.ForgetAgentParameters{ID: keyID}, nil)
	require.NoError(t, err)
	require.NotNil(t, forgotten.DisconnectedAt)
	require.NotNil(t, forgotten.ForgottenAt)
}

// An agent that does not answer the server's close is left after CloseTimeout, said unanswered and
// degraded: one that says nothing, one that keeps pinging (a frame never extends the close's
// deadline), and one that drops TCP without a close frame (gorilla's 1006 is no answer). The stop
// waits no longer (B89).
func TestAnAgentThatDoesNotAnswerTheStopsCloseIsLeftByTheCloseTimeout(t *testing.T) {
	t.Parallel()
	for name, behave := range map[string]func(agent *testapplication.FakeAgent, stopped <-chan struct{}){
		"silent": func(*testapplication.FakeAgent, <-chan struct{}) {},
		"pinging": func(agent *testapplication.FakeAgent, stopped <-chan struct{}) {
			ticker := time.NewTicker(100 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-stopped:
					return
				case <-ticker.C:
					if agent.Connection.WriteControl(websocket.PingMessage, nil, time.Now().Add(time.Second)) != nil {
						return
					}
				}
			}
		},
		"dropping TCP": func(agent *testapplication.FakeAgent, _ <-chan struct{}) { _ = agent.Connection.NetConn().Close() },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
				Idle: true, TreeBounds: agentBounds(),
				AgentRhythm: controller.AgentRhythm{HelloTimeout: 2 * time.Second, IdleTimeout: 5 * time.Second, PingInterval: time.Second, CloseTimeout: time.Second},
			})
			_, key := application.IssueAgentKey(t, "agent-1")
			agent := application.DialAgent(t, testapplication.AgentDial{Key: key, WithholdClose: true})
			agent.Hello(testapplication.NewHello())

			closed, stopped := make(chan error, 1), make(chan struct{})
			// the close's 1 s, not the idle bound's 5 s: a stop past 4 s fails NoError below, not hangs
			bounded, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			go func() { closed <- application.AgentSockets.Close(bounded); close(stopped) }()
			agent.CloseHeard()
			behave(agent, stopped)
			require.NoError(t, <-closed)
			application.Events.AwaitFields(t, map[string]string{"agent.close_answered": "false", "degraded": "true", "agent.disconnect": "shutdown"})
		})
	}
}

// A stop whose own bound ends first ends the connections still waiting for their agents' answers
// then, and says so (LAY-003, B89).
func TestTheStopsBoundEndsTheConnectionsStillWaitingForAnAnswer(t *testing.T) {
	t.Parallel()
	application := agentApplication(t) // the default CloseTimeout, 10 s
	_, key := application.IssueAgentKey(t, "agent-1")
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key, WithholdClose: true})
	agent.Hello(testapplication.NewHello())

	bounded, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	began := time.Now()
	require.ErrorIs(t, application.AgentSockets.Close(bounded), context.DeadlineExceeded)
	require.Less(t, time.Since(began), 5*time.Second)
	agent.CloseHeard()
	require.Eventually(t, func() bool { return len(application.Events.Matching("agent.close_answered", false)) == 1 }, 3*time.Second, 10*time.Millisecond,
		"the connection ended with the stop's bound, not its own 10 s")
	application.Events.AwaitFields(t, map[string]string{"agent.close_answered": "false", "degraded": "true"})
}

// A former leader sends no welcome: it raises the agent's generation before one, which no session
// of its pool can once another raised the epoch (B161).
func TestAHelloToAFormerLeaderGetsNoWelcome(t *testing.T) {
	t.Parallel()
	url := postgres.Database(t)
	application := testapplication.NewLeading(t, testapplication.LeadingOptions{
		URL: url, Events: &testapplication.Events{},
		Wait: func(ctx context.Context, _ int) error { <-ctx.Done(); return ctx.Err() }, // it stays paused
		Execution: testapplication.ExecutionOptions{
			Idle: true, AgentRhythm: controller.AgentRhythm{HelloTimeout: 30 * time.Second, IdleTimeout: 30 * time.Second, PingInterval: 500 * time.Millisecond},
		},
	})
	_, key := application.IssueAgentKey(t, "agent-1")
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})

	other, err := pgx.Connect(t.Context(), url)
	require.NoError(t, err)
	t.Cleanup(func() { _ = other.Close(context.WithoutCancel(t.Context())) })
	_, err = other.Exec(t.Context(), "UPDATE leadership SET epoch = epoch + 1")
	require.NoError(t, err)
	application.Pool.Reset() // as a new leader's drain ends every session of the former one

	agent.SendUnlessClosed(testapplication.NewHello())
	data, err := agent.Next(20 * time.Second)
	require.Error(t, err, "%s", data)
	require.NotErrorIs(t, err, testapplication.ErrNoFrame, "the connection ends")
}
