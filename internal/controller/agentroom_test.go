package controller_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/apiclient"
)

// That an agent has no room, or has it again, reaches the pages at once though no record holds it
// (B172): by its hello, and by each report that changes it.
func TestAnAgentsRoomIsLive(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	admin := application.Client(t, testapplication.AdminKey)
	_, err := admin.CreateProject(t.Context(), projectRequest("builder"), nil)
	require.NoError(t, err)
	pushes, err := admin.SubscribeProjectRoom(t.Context(), apiclient.ProjectRoomParameters{Name: "builder"})
	require.NoError(t, err)
	agents := func() (noRoom bool) {
		listed, err := admin.GetAgents(t.Context())
		require.NoError(t, err)
		require.Len(t, listed.Items, 1)
		return listed.Items[0].NoRoom
	}
	await := func(noRoom bool) {
		t.Helper()
		deadline := time.After(testapplication.AwaitDeadline)
		for {
			select {
			case push := <-pushes:
				require.NoError(t, push.Err)
				if push.Data.NoRoom == noRoom {
					return
				}
			case <-deadline:
				t.Fatalf("no push says noRoom %v", noRoom)
			}
		}
	}
	await(false)
	_, key := application.IssueAgentKey(t, "agent-1")
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	report := func(noRoom bool) {
		agent.Send(protocol.CapacityReport{Type: protocol.TypeCapacity, Runs: 2, Occupied: []uuid.UUID{}, NoRoom: noRoom})
	}
	hello := testapplication.NewHello()
	hello.Capacity.NoRoom = true

	agent.Hello(hello)
	await(true)
	require.True(t, agents())

	report(false)
	await(false)
	require.False(t, agents())

	report(true)
	await(true)
}
