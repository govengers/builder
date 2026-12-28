package service

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

// askedCopies are the standbys a test answers for: what was asked of them.
type askedCopies struct{ asks []askedCopy }

type askedCopy struct {
	ctx  context.Context //nolint:containedctx // what the test looks at
	path string
	size int64
	done func()
}

func (c *askedCopies) AwaitCopy(ctx context.Context, path string, size int64, done func()) {
	c.asks = append(c.asks, askedCopy{ctx: ctx, path: path, size: size, done: done})
}

// newCopyingPair is a waitingPair of a server with standbys, its 45 bytes of the log just come.
func newCopyingPair(t *testing.T) (waitingPair, *askedCopies) {
	t.Helper()
	waiting := newWaitingPair(t)
	copies := &askedCopies{}
	waiting.dispatch.logCopies, waiting.dispatch.hub.standbys = copies, true
	waiting.logBytes(t, 0, 45)
	require.Zero(t, waiting.settled(), "none before a standby has the log")
	require.Len(t, copies.asks, 1)
	require.Equal(t, int64(45), copies.asks[0].size)
	require.Equal(t, waiting.dispatch.logs.PathOf(waiting.id, 1), copies.asks[0].path)
	return waiting, copies
}

func (waiting waitingPair) uncopied() float64 {
	return testutil.ToFloat64(waiting.dispatch.metrics.uncopied)
}

// boundPasses fires the newest bound armed.
func (waiting waitingPair) boundPasses() {
	(*waiting.timers)[len(*waiting.timers)-1]()
}

func TestASettledGoesAsSoonAsAStandbyHasTheLog(t *testing.T) {
	t.Parallel()
	waiting, copies := newCopyingPair(t)

	waiting.settle(1) // said again meanwhile: not asked again
	require.Zero(t, waiting.settled())
	require.Len(t, copies.asks, 1)
	copies.asks[0].done()

	require.Equal(t, 1, waiting.settled())
	require.Empty(t, waiting.dispatch.settles)
	require.Zero(t, waiting.uncopied())
}

func TestASettledWaitsNoLongerThanTheBoundForAStandby(t *testing.T) {
	t.Parallel()
	waiting, copies := newCopyingPair(t)

	waiting.boundPasses()

	require.Equal(t, 1, waiting.settled())
	require.InDelta(t, 1, waiting.uncopied(), 0)
	require.Error(t, copies.asks[0].ctx.Err(), "the question is taken back")
	copies.asks[0].done()
	require.Equal(t, 1, waiting.settled(), "a late answer says nothing")
}

func TestAWaitForACopyGoesWithItsConnection(t *testing.T) {
	t.Parallel()
	waiting, copies := newCopyingPair(t)

	waiting.dispatch.Disconnected(waiting.agent.key, waiting.agent.generation)
	copies.asks[0].done()

	require.Zero(t, waiting.settled())
	require.Empty(t, waiting.dispatch.settles)
	require.Error(t, copies.asks[0].ctx.Err())
}

func TestAPauseDropsAWaitForACopy(t *testing.T) {
	t.Parallel()
	waiting, copies := newCopyingPair(t)

	waiting.dispatch.Pause(true)
	copies.asks[0].done()

	require.Zero(t, waiting.settled(), "none during a pause")
}

// A welcome asks for all its logs at once, so their bounds run beside each other.
func TestAWelcomesSettledOfAWholeLogWaitsForAStandbysCopy(t *testing.T) {
	t.Parallel()
	taking := newGiven(t)
	copies := &askedCopies{}
	bounds := []time.Duration{}
	taking.dispatch.logCopies = copies
	taking.dispatch.afterFunc = func(bound time.Duration, _ func()) func() bool {
		bounds = append(bounds, bound)
		return func() bool { return false }
	}
	pending, records := []protocol.Settled{}, map[uuid.UUID]*model.Run{}
	for range 3 {
		taking.id = uuid.New()
		run := taking.commandRun(1)
		run.State, run.AgentID = model.RunStateFinished, &taking.agent.key
		pair := settlePair{agent: taking.agent.key, assignment: taking.id, fence: 1}
		taking.dispatch.mutex.Lock()
		taking.dispatch.declareOutcome(pair, taking.agent.generation, 7)
		taking.dispatch.mutex.Unlock()
		path := taking.dispatch.logs.PathOf(taking.id, 1) // the whole log is here before the welcome
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
		require.NoError(t, os.WriteFile(path, []byte("the log"), 0o600))
		pending = append(pending, protocol.Settled{Type: protocol.TypeSettled, Assignment: taking.id, Fence: 1})
		records[taking.id] = &run
	}

	left, asks := taking.dispatch.welcomeSettled(taking.agent, pending, records, nil)
	for _, ask := range asks {
		ask()
	}

	require.Empty(t, left)
	require.Empty(t, taking.connection.frames)
	require.Equal(t, []time.Duration{copyWait, copyWait, copyWait}, bounds)
	require.Len(t, copies.asks, 3)
	for _, ask := range copies.asks {
		ask.done()
	}
	require.Len(t, taking.connection.frames, 3)
}

// The confirmation of the read is older than a wait for a copy: the leadership is confirmed anew
// after it, and a `settled` that cannot be confirmed tells nothing (B162).
func TestASettledIsConfirmedAfterTheWaitForACopy(t *testing.T) {
	t.Parallel()
	for name, failing := range map[string]error{"confirmed": nil, "not confirmed": errors.New("no second instance")} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			waiting, copies := newCopyingPair(t)
			confirmed := 0
			waiting.dispatch.hub.leader = confirming{confirm: func() error {
				assert.Zero(t, waiting.settled(), "confirmed before it goes")
				confirmed++
				return failing
			}}

			copies.asks[0].done()

			require.Equal(t, 1, confirmed)
			if failing != nil {
				require.Zero(t, waiting.settled())
				return
			}
			require.Equal(t, 1, waiting.settled())
		})
	}
}

// The counter says what was told: a `settled` that no confirmation lets go is not counted.
func TestAnUncopiedSettledIsCountedOnlyWhenItGoes(t *testing.T) {
	t.Parallel()
	waiting, _ := newCopyingPair(t)
	waiting.dispatch.hub.leader = confirming{confirm: func() error { return errors.New("no second instance") }}

	waiting.boundPasses()

	require.Zero(t, waiting.settled())
	require.Zero(t, waiting.uncopied())
}

// Many ends at once share the commits that confirm them: none waits for a commit per end, and none
// takes one that began before it asked (B162).
func TestSettledsThatWaitAtOnceShareOneConfirmation(t *testing.T) {
	t.Parallel()
	dispatch, _, _ := servingDispatch(t, &recordingConnection{})
	dispatch.hub.standbys = true
	commits, release := &atomic.Int64{}, make(chan struct{})
	dispatch.hub.leader = confirming{confirm: func() error {
		commits.Add(1)
		<-release
		return nil
	}}
	period := dispatch.periodSoFar()
	answered := make(chan error, 51)
	ask := func() { answered <- dispatch.confirmRead(t.Context(), period) }
	go ask()
	require.Eventually(t, func() bool { return commits.Load() == 1 }, 10*time.Second, time.Millisecond)
	for range 50 {
		go ask()
	}
	require.Eventually(t, func() bool { return waitingForConfirmation(dispatch) == 51 }, 10*time.Second, time.Millisecond, "all have asked")
	time.Sleep(100 * time.Millisecond) //nolint:forbidigo // a commit beside the one under way would begin now, which nothing else says

	release <- struct{}{}
	require.NoError(t, <-answered)
	require.Eventually(t, func() bool { return commits.Load() == 2 }, 10*time.Second, time.Millisecond)
	require.Empty(t, answered, "who asked while a commit was under way takes the next")
	close(release)

	for range 50 {
		require.NoError(t, <-answered)
	}
	require.EqualValues(t, 2, commits.Load())
}

// A confirmation is committed on the leading period: its end ends the wait.
func TestAPeriodsEndEndsAWaitingConfirmation(t *testing.T) {
	t.Parallel()
	dispatch, _, _ := servingDispatch(t, &recordingConnection{})
	dispatch.hub.standbys = true
	entered := make(chan struct{})
	dispatch.hub.leader = untilEnded{entered: entered}
	period := dispatch.periodSoFar()
	answered := make(chan error, 1)
	go func() { answered <- dispatch.confirmRead(t.Context(), period) }()
	<-entered

	dispatch.Pause(true)

	require.ErrorIs(t, <-answered, context.Canceled)
}

// untilEnded is a leadership whose commit answers only when its context ends.
type untilEnded struct {
	confirming
	entered chan struct{}
}

func (u untilEnded) Confirm(ctx context.Context) error {
	close(u.entered)
	<-ctx.Done()
	return ctx.Err()
}

// waitingForConfirmation counts the goroutines that wait in the dispatch's confirmRead for a
// commit, which nothing else says.
func waitingForConfirmation(dispatch *AgentDispatch) (count int) {
	stacks := make([]byte, 1<<20)
	for {
		if written := runtime.Stack(stacks, true); written < len(stacks) {
			stacks = stacks[:written]
			break
		}
		stacks = make([]byte, 2*len(stacks))
	}
	asking := fmt.Sprintf("(*AgentDispatch).confirmRead(%p", dispatch)
	for stack := range strings.SplitSeq(string(stacks), "\n\n") {
		state, _, _ := strings.Cut(stack, "\n")
		if strings.Contains(stack, asking) && (strings.Contains(state, "[select") || strings.Contains(state, "[chan receive")) {
			count++
		}
	}
	return count
}
