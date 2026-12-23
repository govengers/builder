package service_test

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
)

// The pool's targets reach an agent in its welcome and on every change of a project (B91), the
// digests an agent reports are the hub's until its connection ends, and an assignment's manifest
// names the digest its agent reported (B83).
func TestThePoolsTargetsAndAnAgentsReport(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	keyID, key := application.IssueAgentKey(t, "agent-1")
	first, commit := project(t, application)
	awaitTargets(t, application, 1)
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	welcome := agent.Hello(testapplication.NewHello())
	require.Positive(t, welcome.PoolGeneration)
	require.Equal(t, []protocol.PoolTarget{{Project: first, ProjectName: "builder", Image: "example.com/sandbox:1", Fixtures: []json.RawMessage{}}}, welcome.PoolTargets)

	second, err := application.Client(t, testapplication.AdminKey).CreateProject(t.Context(), api.CreateProjectRequest{
		Name: "second", Image: "example.com/other:2",
		Recipes: []api.Recipe{{Name: "check", Command: []string{"true"}, TimeoutSeconds: 60, Kind: api.RecipeKindCheck}},
	}, nil)
	require.NoError(t, err)
	var targets protocol.PoolTargets
	agent.Read(protocol.TypePoolTargets, &targets)
	require.Greater(t, targets.Generation, welcome.PoolGeneration, "a change gets the next generation")
	require.Len(t, targets.Targets, 2)
	require.Contains(t, targets.Targets, protocol.PoolTarget{Project: second.ID, ProjectName: "second", Image: "example.com/other:2", Fixtures: []json.RawMessage{}})

	digest := "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	agent.Send(protocol.Pool{Type: protocol.TypePool, Generation: targets.Generation, Projects: []protocol.PoolProject{
		{Project: first, Digests: map[string]string{"example.com/sandbox:1": digest}},
	}})
	require.Eventually(t, func() bool { return application.Agents.PoolDigest(keyID, first, "example.com/sandbox:1") == digest },
		5*time.Second, 10*time.Millisecond)
	require.Empty(t, application.Agents.PoolDigest(keyID, second.ID, "example.com/other:2"), "an image it did not report")

	agent.Capacity(2, 1, 0)
	run := requestRef(t, application, commit)
	var assign protocol.Assign
	agent.Read(protocol.TypeAssign, &assign)
	require.Equal(t, run, assign.Assignment)
	require.Equal(t, []protocol.ManifestImage{{Reference: "example.com/sandbox:1", Digest: digest}}, assign.Manifest,
		"the run is bound to the digest its agent reported (B83)")
	assigned, err := application.Runs.ByID(t.Context(), run)
	require.NoError(t, err)
	require.Equal(t, digest, assigned.ImageDigest, "the record keeps the manifest")

	require.NoError(t, agent.Connection.Close())
	require.Eventually(t, func() bool { return application.Agents.PoolDigest(keyID, first, "example.com/sandbox:1") == "" },
		5*time.Second, 10*time.Millisecond, "the report goes with the connection")
}

// The images a project's parts name are targets as its own is (B135), each once.
func TestTheImagesOfAProjectsPartsAreTargets(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	named := func(name, image string) api.RecipePart {
		return api.RecipePart{Name: name, Command: []string{"true"}, Image: image}
	}
	created, err := application.Client(t, testapplication.AdminKey).CreateProject(t.Context(), api.CreateProjectRequest{
		Name: "split", Image: "example.com/sandbox:1",
		Recipes: []api.Recipe{
			{Name: "check", TimeoutSeconds: 60, Kind: api.RecipeKindCheck, Parts: []api.RecipePart{
				named("lint", ""), named("same", "example.com/sandbox:1"), named("journeys", "example.com/browser:1"),
			}},
			{Name: "full", TimeoutSeconds: 60, Kind: api.RecipeKindFull, Parts: []api.RecipePart{named("journeys", "example.com/browser:1")}},
		},
	}, nil)
	require.NoError(t, err)

	awaitTargets(t, application, 2) // the hello's welcome carries what the pool's last refresh found
	welcome := application.DialAgent(t, testapplication.AgentDial{Key: key}).Hello(testapplication.NewHello())

	require.Equal(t, []protocol.PoolTarget{
		{Project: created.ID, ProjectName: "split", Image: "example.com/sandbox:1", Fixtures: []json.RawMessage{}},
		{Project: created.ID, ProjectName: "split", Image: "example.com/browser:1", Fixtures: []json.RawMessage{}},
	}, welcome.PoolTargets)
}

// An agent that sends a project once per image is read whole (B135): the newer red it judged is
// never hidden by another agent's green because an entry of its report was lost (B74).
func TestAReportWithAProjectTwiceKeepsEveryDigest(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	projectID, commit := project(t, application)
	greenDigest, redDigest := "sha256:"+strings.Repeat("a", 64), "sha256:"+strings.Repeat("b", 64)
	first := connectAnswerAgent(t, application, "agent-1")
	first.report(t, application, projectID, greenDigest)
	first.Capacity(2, 1, 0)
	green := requestRef(t, application, commit)
	first.finish(t, greenDigest, "green")
	awaitRun(t, application, green, func(run model.Run) bool { return run.State == model.RunStateFinished })
	keepLog(t, application, green)
	require.NoError(t, first.Connection.Close())
	require.Eventually(t, func() bool { return len(mustKeys(t, application, projectID)) == 0 }, 5*time.Second, 10*time.Millisecond)

	second := connectAnswerAgent(t, application, "agent-2")
	second.Send(protocol.Pool{Type: protocol.TypePool, Generation: second.welcome.PoolGeneration, Projects: []protocol.PoolProject{
		{Project: projectID, Digests: map[string]string{"example.com/sandbox:1": redDigest}},
		{Project: projectID, Digests: map[string]string{"example.com/browser:1": greenDigest}},
	}})
	require.Eventually(t, func() bool {
		return application.Agents.PoolDigest(second.key, projectID, "example.com/browser:1") == greenDigest
	}, 5*time.Second, 10*time.Millisecond)
	require.Equal(t, redDigest, application.Agents.PoolDigest(second.key, projectID, "example.com/sandbox:1"))
	second.Capacity(2, 1, 0)
	red := requestRef(t, application, commit)
	second.finish(t, redDigest, "red")
	awaitRun(t, application, red, func(run model.Run) bool { return run.State == model.RunStateFinished })
	second.Capacity(2, 0, 1) // no slot: the next run waits

	back := application.DialAgent(t, testapplication.AgentDial{Key: first.keyOf})
	first.welcome = back.Hello(first.hello)
	first.FakeAgent = back
	first.report(t, application, projectID, greenDigest)
	third := requestRef(t, application, commit)
	answer := answerOf(t, application, third)
	require.Equal(t, false, answer["found"])
	require.Contains(t, answer["reason"], "was red")
}

// An agent's stale assigns the run again to it with the digest it read, its fence raised and its
// start kept, at most three times; a fourth ends it errored "the images kept moving" (B83). A stale
// of an earlier fence changes nothing.
func TestAStaleAssignsTheRunAgainUntilTheImagesKeptMoving(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	_, commit := project(t, application)
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(testapplication.NewHello())
	agent.Capacity(2, 1, 0)
	run := requestRef(t, application, commit)
	var assign protocol.Assign
	agent.Read(protocol.TypeAssign, &assign)
	require.Equal(t, []protocol.ManifestImage{{Reference: "example.com/sandbox:1"}}, assign.Manifest, "no report: the agent's current digest")
	first, err := application.Runs.ByID(t.Context(), run)
	require.NoError(t, err)

	for fence := int64(1); fence <= 3; fence++ {
		moved := "sha256:" + strings.Repeat(string(rune('a'+fence)), 64)
		agent.Send(protocol.Stale{Type: protocol.TypeStale, Assignment: run, Fence: fence, Digests: map[string]string{"example.com/sandbox:1": moved}})
		agent.Read(protocol.TypeAssign, &assign)
		require.Equal(t, fence+1, assign.Fence)
		require.Equal(t, []protocol.ManifestImage{{Reference: "example.com/sandbox:1", Digest: moved}}, assign.Manifest)
		again, err := application.Runs.ByID(t.Context(), run)
		require.NoError(t, err)
		require.Equal(t, fence+1, again.Fence())
		require.Equal(t, moved, again.ImageDigest)
		require.Equal(t, first.StartedAt, again.StartedAt, "an assignment again keeps the run's start")
	}
	agent.Send(protocol.Stale{Type: protocol.TypeStale, Assignment: run, Fence: 1, Digests: map[string]string{"example.com/sandbox:1": "sha256:" + strings.Repeat("f", 64)}})
	agent.Send(protocol.Stale{Type: protocol.TypeStale, Assignment: run, Fence: 4, Digests: map[string]string{"example.com/sandbox:1": "sha256:" + strings.Repeat("e", 64)}})
	var settled protocol.Settled
	agent.Read(protocol.TypeSettled, &settled)
	require.Equal(t, protocol.Settled{Type: protocol.TypeSettled, Assignment: run, Fence: 4, State: "finished"}, settled)
	ended, err := application.Runs.ByID(t.Context(), run)
	require.NoError(t, err)
	require.Equal(t, int64(4), ended.Fence(), "the earlier fence's stale changed nothing")
	require.Equal(t, "errored", string(ended.Verdict))
	require.Equal(t, "the images kept moving", ended.Summary)
}

// A stale whose write committed but whose answer was lost pauses the leader (B81); after the resume
// the next attempt finds the run at the next fence with the digest the stale read, and its assign
// goes all the same (B83).
func TestAStaleWhoseAnswerWasLostStillSendsItsAssign(t *testing.T) {
	t.Parallel()
	held := newHeldCommitsWith(t, testapplication.ExecutionOptions{OnAgents: true})
	application := held.application
	_, key := application.IssueAgentKey(t, "agent-1")
	_, commit := project(t, application)
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(testapplication.NewHello())
	agent.Capacity(2, 1, 0)
	run := requestRef(t, application, commit)
	var assign protocol.Assign
	agent.Read(protocol.TypeAssign, &assign)

	moved := "sha256:" + strings.Repeat("e", 64)
	held.arm("INSERT INTO assignments")
	agent.Send(protocol.Stale{Type: protocol.TypeStale, Assignment: run, Fence: 1, Digests: map[string]string{"example.com/sandbox:1": moved}})
	held.landAndLose(t, "SELECT count(*) FROM assignments WHERE id = $1 AND fence = 2", run)
	awaitLeaderState(t, application.Leader, leadership.StatePaused)
	held.resumes <- struct{}{}
	awaitLeaderState(t, application.Leader, leadership.StateLeading)
	agent.Read(protocol.TypeAssign, &assign)
	require.Equal(t, int64(2), assign.Fence)
	require.Equal(t, []protocol.ManifestImage{{Reference: "example.com/sandbox:1", Digest: moved}}, assign.Manifest)
}
