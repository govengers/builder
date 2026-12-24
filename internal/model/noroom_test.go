package model_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// A project's runs wait for room only where agents would take them and none of those has room
// (B172): a drained, gone or foreign agent does not count.
func TestNoRoomForAProject(t *testing.T) {
	t.Parallel()
	full := model.Agent{Capacity: 2, NoRoom: true}
	free := model.Agent{Capacity: 2}
	foreign := model.Agent{Capacity: 2, Projects: model.AgentProjects{"other"}}
	gone := model.Agent{Capacity: 2, DisconnectedAt: new(time.Now())}
	draining := model.Agent{}

	require.True(t, model.NoRoomFor([]model.Agent{full, foreign, gone, draining}, "mine"))
	require.False(t, model.NoRoomFor([]model.Agent{full, free}, "mine"))
	require.False(t, model.NoRoomFor([]model.Agent{foreign, gone, draining}, "mine"), "nothing takes it: another reason")
	require.False(t, model.NoRoomFor([]model.Agent{{Capacity: 2, NoRoom: true, Projects: model.AgentProjects{"other"}}}, "mine"))
}
