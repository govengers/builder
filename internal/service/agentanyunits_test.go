package service_test

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/testapplication"
)

// A unit goes to any agent with a free slot, not only to the one that ran its build (B143).
func TestAUnitGoesToAnAgentThatDidNotBuild(t *testing.T) {
	t.Parallel()
	setup := unitsRunWith(t, &planOf{units: 2}, nil, testapplication.NewHello())
	setup.agent.Capacity(1, 1, 0)
	var build, first, second protocol.Assign
	setup.agent.Read(protocol.TypeAssign, &build)
	exit := 0
	setup.agent.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: build.Assignment, Fence: build.Fence, Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit}})
	setup.agent.Capacity(1, 1, build.Seq)
	setup.agent.Read(protocol.TypeAssign, &first)

	_, key := setup.application.IssueAgentKey(t, "agent-2")
	other := setup.application.DialAgent(t, testapplication.AgentDial{Key: key})
	hello := testapplication.NewHello()
	other.Hello(hello)
	holdsImage(other, setup.project)
	other.Capacity(1, 1, 0)
	other.Read(protocol.TypeAssign, &second)

	require.Equal(t, protocol.KindUnit, second.Kind)
	require.Equal(t, build.Assignment, second.Unit.Build)

	// Its connection goes before it holds the unit: its welcome delivers it again (B86).
	require.NoError(t, other.Connection.Close())
	again := setup.application.DialAgent(t, testapplication.AgentDial{Key: key})
	hello.Holding = []json.RawMessage{}
	welcome := again.Hello(hello)
	require.Len(t, welcome.Assignments, 1)
	require.Equal(t, second.Assignment, welcome.Assignments[0].Assignment)
}
