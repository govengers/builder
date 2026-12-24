package service

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

// keptSettled is a dispatch with standbys that kept one `settled` through a pause and leads again,
// confirmed; decideUntold is the test's to call.
type keptSettled struct {
	dispatch *AgentDispatch
	sent     sentFrames
	retries  *[]*firedDeadline
	events   []string
	run      uuid.UUID
}

func keepASettled(t *testing.T) *keptSettled {
	t.Helper()
	dispatch, _, retries := boundsDispatch(t, true)
	sent := make(sentFrames, 4)
	agent := &dispatchedAgent{key: uuid.New(), connection: sent, delivered: deliveries{}, opened: true}
	kept := &keptSettled{dispatch: dispatch, sent: sent, retries: retries, run: uuid.New()}
	dispatch.agents[agent.key] = agent
	dispatch.emitter = wideevent.EmitterFunc(func(event *wideevent.Event) {
		name, _ := event.FieldsMap()["name"].(string)
		kept.events = append(kept.events, name)
	})
	dispatch.paused = true
	dispatch.tell(agent, dispatch.pausesSoFar(), protocol.Settled{Type: protocol.TypeSettled, Assignment: kept.run, Fence: 1}, nil)
	require.Empty(t, sent)
	dispatch.paused = false
	return kept
}

func (k *keptSettled) reads(answer func() (*model.Run, error)) {
	k.dispatch.readRun = func(context.Context, uuid.UUID) (*model.Run, error) { return answer() }
}

func (k *keptSettled) cancelled() (*model.Run, error) {
	return &model.Run{ID: k.run, State: model.RunStateCancelled}, nil
}

// A pass that panics says so and is tried again.
func TestASettledOfAPassThatPanickedIsSentByTheRetry(t *testing.T) {
	t.Parallel()
	kept := keepASettled(t)
	kept.reads(func() (*model.Run, error) { panic("the record's reader") })

	kept.dispatch.decideUntold()

	require.Equal(t, []string{"agent.settle.panic"}, kept.events)
	require.Empty(t, kept.sent)
	kept.reads(kept.cancelled)
	require.Len(t, *kept.retries, 1)
	(*kept.retries)[0].work()
	require.Len(t, kept.sent, 1)
}

// A read that fails after the confirmed resume is tried again by itself, and its reason is said
// once however often it fails.
func TestASettledWhoseReadFailedIsSentByTheRetry(t *testing.T) {
	t.Parallel()
	kept := keepASettled(t)
	failures := 2
	kept.reads(func() (*model.Run, error) {
		if failures > 0 {
			failures--
			return nil, errors.New("no database")
		}
		return kept.cancelled()
	})

	kept.dispatch.decideUntold()
	require.Empty(t, kept.sent)
	require.Len(t, *kept.retries, 1)
	(*kept.retries)[0].work()
	require.Empty(t, kept.sent)
	require.Len(t, *kept.retries, 2)
	(*kept.retries)[1].work()

	require.Len(t, kept.sent, 1, "with no further pause")
	require.Equal(t, []string{"agent.settle"}, kept.events, "said once")
}

// A read that a pause overtook says nothing before the next confirmed resume.
func TestASettledReadAcrossAPauseWaitsForTheNextResume(t *testing.T) {
	t.Parallel()
	kept := keepASettled(t)
	kept.reads(func() (*model.Run, error) {
		kept.dispatch.mutex.Lock()
		defer kept.dispatch.mutex.Unlock()
		kept.dispatch.paused = true
		kept.dispatch.pauses++
		return kept.cancelled()
	})

	kept.dispatch.decideUntold()
	require.Empty(t, kept.sent)
	(*kept.retries)[0].work() // still paused: the pass decides nothing
	require.Empty(t, kept.sent)

	kept.reads(kept.cancelled)
	kept.dispatch.paused = false
	kept.dispatch.decideUntold()
	require.Len(t, kept.sent, 1)
}

// A build's assignment that the record shows its agent to hold again under that fence is not
// settled; under another fence it is.
func TestAKeptSettledOfABuildHeldAgainIsDropped(t *testing.T) {
	t.Parallel()
	for fence, sent := range map[int64]int{1: 0, 2: 1} {
		kept := keepASettled(t)
		agent := kept.dispatch.untold[0].agent
		kept.reads(func() (*model.Run, error) { return nil, model.ErrNotFound })
		kept.dispatch.readAssignment = func(context.Context, uuid.UUID) (*model.Assignment, error) {
			return &model.Assignment{ID: kept.run, Agent: agent.key, Fence: fence, Kind: model.AssignmentKindBuild, State: model.AssignmentStateAssigned}, nil
		}

		kept.dispatch.decideUntold()

		require.Len(t, kept.sent, sent, "held under fence %d", fence)
		require.Empty(t, kept.dispatch.untold)
	}
}

// slowCacheWriter is a key's cache_writer whose first read the test holds.
type slowCacheWriter struct {
	held             *atomic.Bool
	waiting, release chan struct{}
}

func (w slowCacheWriter) CacheWriter(context.Context, uuid.UUID) (bool, error) {
	if w.held.CompareAndSwap(false, true) {
		close(w.waiting)
		<-w.release
	}
	return true, nil
}

// settleCaller reads a run's record, then tells the agent `settled`.
type settleCaller func(ctx context.Context, dispatch *AgentDispatch, agent *dispatchedAgent, run model.Run)

// settleCallers are those whose read or promotion check a pause can overtake.
var settleCallers = map[string]settleCaller{
	"a finished sent again": func(ctx context.Context, dispatch *AgentDispatch, agent *dispatchedAgent, run model.Run) {
		dispatch.settleRepeated(ctx, agent.key, agent.generation, protocol.Finished{Assignment: run.ID, Fence: 1})
	},
	"a withdrawn run": func(_ context.Context, dispatch *AgentDispatch, agent *dispatchedAgent, run model.Run) {
		dispatch.mutex.Lock()
		dispatch.running[run.ID] = dispatched{agent: agent.key, fence: 1}
		dispatch.mutex.Unlock()
		dispatch.Withdraw(run)
	},
	"an end a resume read": func(ctx context.Context, dispatch *AgentDispatch, agent *dispatchedAgent, run model.Run) {
		dispatch.mutex.Lock()
		dispatch.settling[run.ID] = dispatched{agent: agent.key, fence: 1}
		dispatch.mutex.Unlock()
		dispatch.settleEnded(ctx)
	},
}

// A pause and a resume between the read and the send, whoever settles, leave the frame unsaid: the
// record may have changed in between, so it is decided anew from what it shows then (B162).
func TestASettledReadBeforeAPauseIsDecidedAnew(t *testing.T) {
	t.Parallel()
	for name, settle := range settleCallers {
		for _, heldAgain := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, held again: %t", name, heldAgain), func(t *testing.T) {
				t.Parallel()
				settleOverAPause(t, settle, heldAgain)
			})
		}
	}
}

// settleOverAPause runs settle with a pause and a resume inside its promotion check, the record
// showing the run running again from the pause on if heldAgain.
func settleOverAPause(t *testing.T, settle settleCaller, heldAgain bool) {
	t.Helper()
	frames := make(sentFrames, 4)
	dispatch, agent, _ := servingDispatch(t, frames)
	dispatch.hub.standbys = true
	writer := slowCacheWriter{&atomic.Bool{}, make(chan struct{}), make(chan struct{})}
	dispatch.cacheWriters = writer
	run := model.Run{ID: uuid.New(), AgentID: &agent.key, Assignment: &model.Assignment{Agent: agent.key, Fence: 1}, State: model.RunStateFinished, Verdict: model.VerdictGreen, RequestedBy: uuid.New()}
	var runsAgain atomic.Bool
	dispatch.readRun = func(context.Context, uuid.UUID) (*model.Run, error) {
		read := run
		if runsAgain.Load() {
			read.State, read.Verdict = model.RunStateRunning, ""
		}
		return &read, nil
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		settle(t.Context(), dispatch, agent, run)
	}()
	<-writer.waiting
	dispatch.Pause(true)
	runsAgain.Store(heldAgain)
	dispatch.Pause(false)
	close(writer.release)
	<-done
	if !heldAgain {
		select {
		case frame := <-frames:
			require.Equal(t, run.ID, frame.(protocol.Settled).Assignment)
		case <-time.After(5 * time.Second): //nolint:forbidigo // the bound of a failing test
			t.Fatal("the settled is not decided anew")
		}
		return
	}
	select {
	case frame := <-frames:
		t.Fatalf("the record shows the run running, got %+v", frame)
	case <-time.After(500 * time.Millisecond): //nolint:forbidigo // that nothing is sent has no event
	}
}

// The resume that would have decided a kept one may be over when it is kept: it is decided at once.
func TestASettledOfAPauseThatIsOverIsDecidedAtOnce(t *testing.T) {
	t.Parallel()
	frames := make(sentFrames, 4)
	dispatch, agent, _ := servingDispatch(t, frames)
	dispatch.hub.standbys = true
	run := uuid.New()
	dispatch.readRun = func(context.Context, uuid.UUID) (*model.Run, error) {
		return &model.Run{ID: run, State: model.RunStateCancelled}, nil
	}

	dispatch.tell(agent, dispatch.pausesSoFar()-1, settledFrame(run, 1, model.RunStateCancelled, false), nil)

	select {
	case frame := <-frames:
		require.Equal(t, run, frame.(protocol.Settled).Assignment)
	case <-time.After(5 * time.Second): //nolint:forbidigo // the bound of a failing test
		t.Fatal("the settled is not decided")
	}
}
