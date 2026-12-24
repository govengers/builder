package runs_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/agent/runs"
)

// A drained agent reports no slot, ends no run, executes what was already on its way, and may end
// only once the leader of its connection said that nothing more comes and settled every verdict.
func TestADrainedMachineFinishesWhatItHolds(t *testing.T) {
	t.Parallel()
	agent := newMachine(t, 2, nil)
	agent.welcome(1)
	agent.Deliver()
	first, late := uuid.New(), uuid.New()
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, first, 1, 1)))
	agent.wire.await(t, startedOf(first, 1))
	agent.Drain()
	require.Eventually(t, func() bool { return lastCapacity(agent.wire.sent()).Draining }, 5*time.Second, 5*time.Millisecond)
	require.Zero(t, lastCapacity(agent.wire.sent()).Runs)
	require.Zero(t, lastCapacity(agent.wire.sent()).Free)
	require.Equal(t, protocol.Capacity{Draining: true}, agent.Hello(uuid.New(), "test", protocol.Limits{}).Capacity)
	require.Equal(t, []string{protocol.CapabilityPartFiles}, agent.Hello(uuid.New(), "test", protocol.Limits{}).Capabilities, "a follower goes to no agent without it")
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, late, 1, 2)))
	agent.wire.await(t, startedOf(late, 1))

	drained := drainedOf(agent, connected)
	still(t, drained, "no answer yet")
	require.NoError(t, agent.Frame(protocol.TypeDrained, []byte(`{"type":"drained"}`)))
	for _, run := range []uuid.UUID{first, late} {
		still(t, drained, "a run is held")
		agent.executions.end(runs.Pair{Assignment: run, Fence: 1})
		agent.wire.await(t, finishedOf(run))
		still(t, drained, "a verdict is not settled")
		require.NoError(t, agent.Frame(protocol.TypeSettled, settledFrame(t, run, 1)))
	}
	require.NoError(t, <-drained)
}

// The answer counts for the connection it came on alone, and only while the agent is connected.
func TestADrainAsksEveryNewConnection(t *testing.T) {
	t.Parallel()
	agent := newMachine(t, 1, nil)
	agent.welcome(1)
	agent.Drain()
	require.NoError(t, agent.Frame(protocol.TypeDrained, []byte(`{"type":"drained"}`)))
	require.NoError(t, <-drainedOf(agent, connected))
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, agent.Drained(ctx, func() bool { return false }), context.DeadlineExceeded, "not connected")

	agent.welcome(2)
	drained := drainedOf(agent, connected)
	still(t, drained, "the new connection has not answered")
	agent.Fence()
	require.NoError(t, agent.Frame(protocol.TypeDrained, []byte(`{"type":"drained"}`)))
	require.NoError(t, <-drained)
	require.Error(t, agent.Frame(protocol.TypeDrained, []byte(`{`)))
}

func connected() bool { return true }

func drainedOf(agent *machine, connected func() bool) <-chan error {
	drained := make(chan error, 1)
	go func() { drained <- agent.Drained(context.Background(), connected) }()
	return drained
}

func still(t *testing.T, drained <-chan error, why string) {
	t.Helper()
	select {
	case err := <-drained:
		t.Fatal("drained although "+why, err)
	case <-time.After(50 * time.Millisecond):
	}
}

// A pair refused for its image waits for its next fence: the drain waits with it.
func TestADrainWaitsForARejectedPair(t *testing.T) {
	t.Parallel()
	agent := newMachine(t, 1, nil)
	agent.welcome(1)
	agent.Deliver()
	run := uuid.New()
	agent.executions.moved = map[runs.Pair]map[string]string{{Assignment: run, Fence: 1}: {"example.com/sandbox:1": "sha256:bbb"}}
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 1, 1)))
	agent.wire.await(t, staleOf(run, 1))
	agent.wire.await(t, releasedOf(run))
	agent.Drain()
	require.NoError(t, agent.Frame(protocol.TypeDrained, []byte(`{"type":"drained"}`)))

	drained := drainedOf(agent, connected)

	still(t, drained, "a refused assignment waits for its next fence")
	require.NoError(t, agent.Frame(protocol.TypeSettled, settledFrame(t, run, 1)))
	require.NoError(t, <-drained)
}

// A drain the caller cut short is none, also where the machine holds nothing and was answered.
func TestACutDrainIsNoDrain(t *testing.T) {
	t.Parallel()
	agent := newMachine(t, 1, nil)
	agent.welcome(1)
	agent.Drain()
	require.NoError(t, agent.Frame(protocol.TypeDrained, []byte(`{"type":"drained"}`)))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	require.ErrorIs(t, agent.Drained(ctx, connected), context.Canceled)
}

// The answer's generation and the connection are read together: a reconnect's welcome cannot come
// between them.
func TestADrainReadsAnswerAndConnectionTogether(t *testing.T) {
	t.Parallel()
	agent := newMachine(t, 1, nil)
	agent.welcome(1)
	agent.Drain()
	require.NoError(t, agent.Frame(protocol.TypeDrained, []byte(`{"type":"drained"}`)))
	reconnected := make(chan struct{})
	between := false

	err := agent.Drained(context.Background(), func() bool {
		go func() {
			agent.welcome(2)
			close(reconnected)
		}()
		select {
		case <-reconnected:
			between = true
		case <-time.After(100 * time.Millisecond):
		}
		return true
	})

	require.NoError(t, err)
	require.False(t, between, "the next connection was welcomed while this one's answer was judged")
	<-reconnected
}

// Without room the agent offers no slot and says why, ends no run it holds, and offers its slots
// again once it has room.
func TestAMachineWithoutRoomOffersNoSlot(t *testing.T) {
	t.Parallel()
	agent := newMachine(t, 2, nil)
	agent.welcome(1)
	agent.Deliver()
	run := uuid.New()
	require.NoError(t, agent.Frame(protocol.TypeAssign, assignFrame(t, run, 1, 1)))
	agent.wire.await(t, startedOf(run, 1))
	agent.SetNoRoom(true)
	require.Eventually(t, func() bool { return lastCapacity(agent.wire.sent()).NoRoom }, 5*time.Second, 5*time.Millisecond)
	require.Zero(t, lastCapacity(agent.wire.sent()).Free)
	require.Equal(t, 2, lastCapacity(agent.wire.sent()).Runs, "its slots are still its slots")
	require.True(t, agent.Hello(uuid.New(), "test", protocol.Limits{}).Capacity.NoRoom)

	agent.SetNoRoom(false)
	require.Eventually(t, func() bool { report := lastCapacity(agent.wire.sent()); return !report.NoRoom && report.Free == 1 }, 5*time.Second, 5*time.Millisecond)
	agent.executions.end(runs.Pair{Assignment: run, Fence: 1})
	agent.wire.await(t, finishedOf(run))
}
