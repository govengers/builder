package service_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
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
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	welcome := agent.Hello(testapplication.NewHello())
	require.Positive(t, welcome.PoolGeneration)
	require.Equal(t, []protocol.PoolTarget{{Project: first, Image: "example.com/sandbox:1", Fixtures: []json.RawMessage{}}}, welcome.PoolTargets)

	second, err := application.Client(t, testapplication.AdminKey).CreateProject(t.Context(), api.CreateProjectRequest{
		Name: "second", Image: "example.com/other:2",
		Recipes: []api.Recipe{{Name: "check", Command: []string{"true"}, TimeoutSeconds: 60, Kind: api.RecipeKindCheck}},
	}, nil)
	require.NoError(t, err)
	var targets protocol.PoolTargets
	agent.Read(protocol.TypePoolTargets, &targets)
	require.Greater(t, targets.Generation, welcome.PoolGeneration, "a change gets the next generation")
	require.Len(t, targets.Targets, 2)
	require.Contains(t, targets.Targets, protocol.PoolTarget{Project: second.ID, Image: "example.com/other:2", Fixtures: []json.RawMessage{}})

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

	require.NoError(t, agent.Connection.Close())
	require.Eventually(t, func() bool { return application.Agents.PoolDigest(keyID, first, "example.com/sandbox:1") == "" },
		5*time.Second, 10*time.Millisecond, "the report goes with the connection")
}
