package agent

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/containers"
)

// toldExecutions notes what the watch tells the executions.
type toldExecutions struct {
	Executions
	told []string
}

func (e *toldExecutions) ContainerDied(id string) { e.told = append(e.told, "died "+id) }
func (e *toldExecutions) ContainerOOM(id string)  { e.told = append(e.told, "oom "+id) }
func (e *toldExecutions) Resync(context.Context)  { e.told = append(e.told, "resync") }

// The watch's first ActivityMissed says it listens; every later one has the runtime asked again,
// since an exit may be among the lost reports (B88).
func TestEveryInterruptionOfTheWatchHasTheRuntimeAskedAgain(t *testing.T) {
	t.Parallel()
	executions := &toldExecutions{}
	side := runtimeSide{executions: executions, opened: make(chan struct{})}
	var once sync.Once
	side.route(&once, containers.Event{Kind: containers.ActivityMissed})
	require.Empty(t, executions.told, "nothing runs before the first")
	select {
	case <-side.opened:
	default:
		t.Fatal("the watch is not said to listen")
	}
	side.route(&once, containers.Event{Kind: containers.MemoryKill, Container: "c1"})
	side.route(&once, containers.Event{Kind: containers.ContainerExited, Container: "c1"})
	side.route(&once, containers.Event{Kind: containers.ActivityMissed})
	side.route(&once, containers.Event{Kind: containers.ActivityMissed})
	require.Equal(t, []string{"oom c1", "died c1", "resync", "resync"}, executions.told)
}
