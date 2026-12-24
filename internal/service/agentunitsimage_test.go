package service_test

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// A units run that runs keeps its project's former image a target: its units go to an agent that
// connects only after the change and holds that image at the build's digest (B91, B143).
func TestAUnitsRunOfAChangedProjectImageFindsItsAgent(t *testing.T) {
	t.Parallel()
	setup := unitsRunWith(t, &planOf{units: 1}, nil, testapplication.NewHello())
	application, builder := setup.application, setup.agent
	builder.Capacity(2, 2, 0)
	var build protocol.Assign
	builder.Read(protocol.TypeAssign, &build)

	image := secondImage
	_, err := application.Client(t, testapplication.AdminKey).UpdateProject(t.Context(), apiclient.UpdateProjectParameters{Name: "builder"}, api.UpdateProjectRequest{Image: &image}, nil)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		targets, _ := application.Agents.PoolTargets(model.NewAgentScope(nil, nil))
		return len(targets) == 2
	}, 10*time.Second, 10*time.Millisecond, "the former image stays with its running run")
	holdsImageAt(builder, setup.project, "") // the builder lost it
	key, secret := application.IssueAgentKey(t, "agent-2")
	other := application.DialAgent(t, testapplication.AgentDial{Key: secret})
	// the builder's limits, so its units run under the same policy
	require.Len(t, other.Hello(testapplication.NewHello()).PoolTargets, 2)
	holdsImage(other, setup.project)
	require.Eventually(t, func() bool {
		return application.Agents.PoolDigest(key, setup.project, firstImage) == "sha256:"+strings.Repeat("a", 64)
	}, 10*time.Second, 10*time.Millisecond)
	other.Capacity(2, 2, 0)

	builder.Send(finishedGreen(build))

	var unit protocol.Assign
	other.Read(protocol.TypeAssign, &unit)
	require.Equal(t, protocol.KindUnit, unit.Kind)
}
