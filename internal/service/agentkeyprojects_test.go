package service_test

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/govengers/livewire/client"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// A key bound to one project and an agent that wishes for another take nothing: the agent is
// connected, and no run and no target reaches it (B175).
func TestABoundKeyAndPROJECTSThatShareNothingTakeNothing(t *testing.T) {
	t.Parallel()
	application := routed(t, 200*time.Millisecond)
	_, commit := project(t, application)
	_, requestOther := secondProject(t, application)
	awaitTargets(t, application, 2)
	_, key := application.IssueAgentKey(t, "agent-1")
	bindKey(t, application, "agent-1", "builder")
	hello := testapplication.NewHello()
	hello.Projects = model.AgentProjects{"other"}
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})

	require.Empty(t, agent.Hello(hello).PoolTargets)
	agent.Capacity(2, 2, 0)
	own, other := requestRef(t, application, commit), requestOther()

	requireNoAssign(t, agent)
	requireQueued(t, application, own)
	requireQueued(t, application, other)
}

// A change of a key's projects closes the connection for a new hello, after which the runs of
// projects still allowed go on and the others end errored; a key widened again takes its project
// without any restart (B175).
func TestAChangeOfAKeysProjectsActsAsANewHelloDoes(t *testing.T) {
	t.Parallel()
	application := routed(t, 200*time.Millisecond)
	_, commit := project(t, application)
	_, requestOther := secondProject(t, application)
	awaitTargets(t, application, 2)
	_, key := application.IssueAgentKey(t, "agent-1")
	hello := testapplication.NewHello()
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(hello)
	agent.Capacity(2, 2, 0)
	own, other := requestRef(t, application, commit), requestOther()
	assigns := map[uuid.UUID]protocol.Assign{}
	for range 2 {
		var assign protocol.Assign
		agent.Read(protocol.TypeAssign, &assign)
		assigns[assign.Assignment] = assign
	}

	bindKey(t, application, "agent-1", "builder")

	require.Equal(t, protocol.CloseTryAgain, agent.AwaitClose())
	rebound := application.Agents.Disconnects().WithLabelValues(service.DisconnectRebound)
	require.Eventually(t, func() bool { return testutil.ToFloat64(rebound) == 1 }, 5*time.Second, 10*time.Millisecond)
	holding := hello
	holding.Holding = []json.RawMessage{heldEntry(assigns[own], ""), heldEntry(assigns[other], "")}
	again := application.DialAgent(t, testapplication.AgentDial{Key: key})
	welcome := again.Hello(holding)
	require.Len(t, welcome.PoolTargets, 1)
	require.Equal(t, "builder", welcome.PoolTargets[0].ProjectName)
	endedWith(t, application, other, "the agent does not take project other")
	finishBuild(again, assigns[own], 2)
	awaitRun(t, application, own, func(run model.Run) bool { return run.Verdict == model.VerdictGreen })
	listed, err := application.Client(t, testapplication.AdminKey).GetAgents(t.Context())
	require.NoError(t, err)
	require.Equal(t, []string{"builder"}, listed.Items[0].KeyProjects)
	require.Empty(t, listed.Items[0].Projects)

	waiting := requestOther()
	requireNoAssign(t, again)
	bindKey(t, application, "agent-1")
	require.Equal(t, protocol.CloseTryAgain, again.AwaitClose())
	wide := application.DialAgent(t, testapplication.AgentDial{Key: key})
	require.Len(t, wide.Hello(hello).PoolTargets, 2)
	wide.Capacity(2, 2, 0)
	var assign protocol.Assign
	wide.Read(protocol.TypeAssign, &assign)
	require.Equal(t, waiting, assign.Assignment)
}

// heldEntry is what a hello says of the assignment it holds, with the outcome of verdict unless that
// is empty.
func heldEntry(assign protocol.Assign, verdict string) json.RawMessage {
	entry := `{"assignment":"` + assign.Assignment.String() + `","fence":` + strconv.FormatInt(assign.Fence, 10)
	if verdict != "" {
		entry += `,"outcome":{"verdict":"` + verdict + `","exitCode":0,"summary":""},"digest":"","logBytes":0,"stages":{}`
	}
	return json.RawMessage(entry + "}")
}

// A green of a project the key excludes is not recorded, whether the hello brings it or a
// `finished` after the welcome; one that only PROJECTS excludes is, as before (B86, B175).
func TestAnOutcomeOfAProjectTheKeyExcludesIsNotRecorded(t *testing.T) {
	t.Parallel()
	for name, tried := range map[string]struct {
		byKey, after bool
		verdict      model.Verdict
	}{
		"kept in the hello":    {byKey: true, verdict: model.VerdictErrored},
		"sent after the hello": {byKey: true, after: true, verdict: model.VerdictErrored},
		"PROJECTS alone":       {verdict: model.VerdictGreen},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			application := onAgents(t)
			_, key := application.IssueAgentKey(t, "agent-1")
			hello := testapplication.NewHello()
			agent, assign := assigned(t, application, key, hello)
			require.NoError(t, agent.Connection.Close())
			secondProject(t, application)
			if tried.byKey {
				bindKey(t, application, "agent-1", "other")
			} else {
				hello.Projects = model.AgentProjects{"other"}
			}
			kept := "green"
			if tried.after {
				kept = ""
			}
			hello.Holding = []json.RawMessage{heldEntry(assign, kept)}
			again := application.DialAgent(t, testapplication.AgentDial{Key: key})

			again.Hello(hello)
			if tried.after {
				finishBuild(again, assign, 0)
			}

			ended := awaitRun(t, application, assign.Assignment, func(run model.Run) bool { return run.State == model.RunStateFinished })
			require.Equal(t, tried.verdict, ended.Verdict)
		})
	}
}

// The API binds an agent key to projects that exist, and never widens one by a field left out
// (B175).
func TestAKeyIsBoundToProjectsByTheAPI(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	project(t, application)
	secondProject(t, application)
	admin := application.Client(t, testapplication.AdminKey)
	issued, err := admin.CreateKey(t.Context(), api.CreateKeyRequest{Name: "bound", Role: api.RoleAgent, Projects: []string{"other", "builder", "other"}}, nil)
	require.NoError(t, err)
	member, _ := application.IssueKey(t, "member", model.RoleMember)
	revoked, _ := application.IssueAgentKey(t, "revoked")
	_, err = admin.RevokeKey(t.Context(), apiclient.RevokeKeyParameters{ID: revoked}, nil)
	require.NoError(t, err)
	listed := func() []string {
		keys, err := admin.GetKeys(t.Context())
		require.NoError(t, err)
		for _, key := range keys.Items {
			if key.ID == issued.ID {
				return key.Projects
			}
		}
		return nil
	}
	require.Equal(t, []string{"builder", "other"}, listed())

	refused := func(status int, err error) {
		t.Helper()
		var refusal *client.Error
		require.ErrorAs(t, err, &refusal)
		require.Equal(t, status, refusal.Status, refusal.Error())
	}
	for _, body := range map[string]api.SetKeyProjectsRequest{
		"neither field":   {},
		"both":            {Projects: []string{"builder"}, EveryProject: true},
		"an empty list":   {Projects: []string{}},
		"an unknown name": {Projects: []string{"builder", "missing"}},
		"no name":         {Projects: []string{"Not A Name"}},
		"too many":        {Projects: make([]string, model.MaximumAgentProjects+1)},
	} {
		_, err = admin.SetKeyProjects(t.Context(), apiclient.SetKeyProjectsParameters{ID: issued.ID}, body, nil)
		refused(http.StatusBadRequest, err)
	}
	require.Equal(t, []string{"builder", "other"}, listed(), "a refused change changes nothing")
	_, err = admin.SetKeyProjects(t.Context(), apiclient.SetKeyProjectsParameters{ID: member}, api.SetKeyProjectsRequest{Projects: []string{"builder"}}, nil)
	refused(http.StatusBadRequest, err)
	_, err = admin.SetKeyProjects(t.Context(), apiclient.SetKeyProjectsParameters{ID: revoked}, api.SetKeyProjectsRequest{EveryProject: true}, nil)
	refused(http.StatusNotFound, err)
	for _, create := range []api.CreateKeyRequest{
		{Name: "a member", Role: api.RoleMember, Projects: []string{"builder"}},
		{Name: "empty", Role: api.RoleAgent, Projects: []string{}},
		{Name: "unknown", Role: api.RoleAgent, Projects: []string{"missing"}},
	} {
		_, err = admin.CreateKey(t.Context(), create, nil)
		require.Error(t, err, create.Name)
		refused(http.StatusBadRequest, err)
	}

	widened, err := admin.SetKeyProjects(t.Context(), apiclient.SetKeyProjectsParameters{ID: issued.ID}, api.SetKeyProjectsRequest{EveryProject: true}, nil)
	require.NoError(t, err)
	require.Empty(t, widened.Projects)
	require.Empty(t, listed())
}

// A leader with standbys that pauses before the give-up committed forgets the connection, and with
// it what the hello decided, while the socket is still read: a `finished` of a project the key
// excludes is not recorded then either (B162, B175).
func TestAnExcludedOutcomeIsNotRecordedWhileARejoinClosesTheConnection(t *testing.T) {
	t.Parallel()
	held := assignedUnderStandbys(t)
	secondProject(t, held.application)
	holder := connect(t, held.application.Pool.Config().ConnString())
	locking, err := holder.Begin(t.Context())
	require.NoError(t, err)
	defer func() { _ = locking.Rollback(context.WithoutCancel(t.Context())) }()
	_, err = locking.Exec(t.Context(), "SELECT 1 FROM runs WHERE id = $1 FOR UPDATE", held.run)
	require.NoError(t, err)
	bindKey(t, held.application, "agent-1", "other")
	require.Equal(t, protocol.CloseTryAgain, held.agent.AwaitClose())
	held.rejoin(t, held.holding(""))
	awaitLockWaiter(t, holder) // the give-up
	held.pause(t)
	require.NoError(t, locking.Rollback(t.Context()))
	frame, err := json.Marshal(protocol.Finished{
		Type: protocol.TypeFinished, Assignment: held.run, Fence: held.assign.Fence,
		Outcome: protocol.Outcome{Verdict: "green", ExitCode: new(0)},
	})
	require.NoError(t, err)
	said := make(chan struct{})
	go func() { // until the rejoin closed the socket
		defer close(said)
		for held.agent.Connection.WriteMessage(websocket.TextMessage, frame) == nil {
			time.Sleep(100 * time.Microsecond) //nolint:forbidigo // the pace of a loop
		}
	}()

	held.resumes <- struct{}{}
	<-said
	awaitLeaderState(t, held.application.Leader, leadership.StateLeading)
	held.rejoin(t, held.holding(""))

	ended := awaitRun(t, held.application, held.run, func(run model.Run) bool { return run.State.Ended() })
	require.Equal(t, model.VerdictErrored, ended.Verdict)
}

// A `stale` and log bytes of a project the key excludes, right behind the welcome that gives the
// assignment up, move nothing and are written nowhere (B175).
func TestAStaleAndLogBytesOfAnExcludedProjectAreNotTaken(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	hello := testapplication.NewHello()
	agent, assign := assigned(t, application, key, hello)
	require.NoError(t, agent.Connection.Close())
	secondProject(t, application)
	bindKey(t, application, "agent-1", "other")
	hello.Session, hello.Holding = uuid.New(), []json.RawMessage{heldEntry(assign, "")}
	again := application.DialAgent(t, testapplication.AgentDial{Key: key})

	again.Hello(hello)
	digests := map[string]string{}
	for _, image := range assign.Manifest {
		digests[image.Reference] = "sha256:" + strings.Repeat("0", 64)
	}
	again.Send(protocol.Stale{Type: protocol.TypeStale, Assignment: assign.Assignment, Fence: assign.Fence, Digests: digests})
	again.SendLog(protocol.LogBytes{Assignment: assign.Assignment, Fence: assign.Fence, Data: []byte("of a barred agent")})

	ended := awaitRun(t, application, assign.Assignment, func(run model.Run) bool { return run.State.Ended() })
	require.Equal(t, model.VerdictErrored, ended.Verdict)
	require.Equal(t, assign.Fence, ended.Fence())
	log, err := os.ReadFile(application.Execution.Logs.Path(assign.Assignment))
	if err == nil {
		require.NotContains(t, string(log), "of a barred agent")
	}
}

// A `finished` a bound agent sends while the leader is paused is taken as any agent's: the
// connection stays, and the run is settled once the server leads again (B81, B175).
func TestABoundAgentsVerdictSentDuringAPauseSettlesTheRunAfterIt(t *testing.T) {
	t.Parallel()
	application, observer, resumes := pausedLeading(t)
	_, commit := project(t, application)
	_, key := application.IssueAgentKey(t, "agent-1")
	bindKey(t, application, "agent-1", "builder")
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(testapplication.NewHello())
	agent.Capacity(1, 1, 0)
	run := requestRef(t, application, commit)
	var assign protocol.Assign
	agent.Read(protocol.TypeAssign, &assign)
	terminateLockSession(t, observer, application.Leader)
	awaitLeaderState(t, application.Leader, leadership.StatePaused)

	agent.Send(protocol.AssignmentEvent{Type: protocol.TypeStarted, Assignment: run, Fence: assign.Fence, At: time.Now()})
	finishBuild(agent, assign, 0)
	resumes <- struct{}{}

	var settled protocol.Settled
	agent.Read(protocol.TypeSettled, &settled)
	require.Equal(t, run, settled.Assignment)
	require.Equal(t, string(model.RunStateFinished), settled.State)
	ended := awaitRun(t, application, run, func(run model.Run) bool { return run.State.Ended() })
	require.Equal(t, model.VerdictGreen, ended.Verdict)
}

// A bound key learns nothing about a run of another project its hello names: it is as unknown as
// one the record does not have (B175). A frame that names it is refused at the gate.
func TestABoundKeyIsToldNothingOfAnotherProjectsRun(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	project(t, application)
	_, requestOther := secondProject(t, application)
	foreign := requestOther()
	_, err := application.Client(t, testapplication.AdminKey).CancelRun(t.Context(), apiclient.CancelRunParameters{ID: foreign}, nil)
	require.NoError(t, err)
	_, key := application.IssueAgentKey(t, "agent-1")
	bindKey(t, application, "agent-1", "builder")
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	named := protocol.Assign{Assignment: foreign, Fence: 1}
	hello := testapplication.NewHello()
	hello.Holding = []json.RawMessage{heldEntry(named, "")}
	agent.Hello(hello)

	var welcomed protocol.Settled
	agent.Read(protocol.TypeSettled, &welcomed)

	require.Empty(t, welcomed.State)
}
