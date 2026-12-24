package runs_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/agent/runs"
	"github.com/govengers/builder/internal/model"
)

// preparations is an Executor whose executions end at once as their tree's first letter says:
// "bad" at a container's start that ran out of time, "checkout" at a checkout, "x" at a
// container's start, "network" at a network, "unfetched" at a fetch, "mismatch" at a workspace that is
// not its tree, every other one prepared.
type preparations struct{}

func (preparations) Execute(_ context.Context, assign protocol.Assign, started func(time.Time)) runs.Execution {
	execution := runs.Execution{
		Outcome: protocol.Outcome{Verdict: "errored", Summary: "the sandbox could not be prepared"},
		Release: func(context.Context) (runs.Release, error) { return runs.Release{}, nil },
	}
	switch assign.Tree[0] {
	case 'b':
		execution.Unprepared = &model.Unprepared{Stage: model.PreparationContainer, Timeout: true}
	case 'c':
		execution.Unprepared = &model.Unprepared{Stage: model.PreparationCheckout}
	case 'x':
		execution.Unprepared = &model.Unprepared{Stage: model.PreparationContainer}
	case 'n':
		execution.Unprepared = &model.Unprepared{Stage: model.PreparationNetwork}
	case 'u':
		execution.Unprepared = &model.Unprepared{Stage: model.PreparationFetch}
	case 'm':
		execution.Unprepared = &model.Unprepared{Stage: model.PreparationMismatch}
	default:
		started(time.Now())
		execution.Prepared = true
	}
	return execution
}

// sick is a machine of four slots over preparations, its runs given in the order of give.
type sick struct {
	*machine
	t     *testing.T
	seq   int64
	image string // the image the next runs name
}

func newSick(t *testing.T) *sick {
	t.Helper()
	built := newMachineWith(t, 4, nil, func(options *runs.Options) {
		options.Executor, options.Withhold = preparations{}, 200*time.Millisecond
	})
	return &sick{machine: built, t: t}
}

// send assigns a run of the tree.
func (s *sick) send(run uuid.UUID, fence int64, tree string) {
	s.t.Helper()
	s.seq++
	data, err := json.Marshal(protocol.Assign{
		Type: protocol.TypeAssign, Kind: protocol.KindCommand, Assignment: run, Run: run, Fence: fence, Seq: s.seq,
		Project: uuid.New(), Tree: tree, Image: s.image, Command: []string{"true"},
	})
	require.NoError(s.t, err)
	require.NoError(s.t, s.Frame(protocol.TypeAssign, data))
}

// give assigns a run of the tree and waits for its finished.
func (s *sick) give(run uuid.UUID, fence int64, tree string) protocol.Finished {
	s.t.Helper()
	s.send(run, fence, tree)
	sent := s.wire.await(s.t, func(frame any) bool {
		f, ok := frame.(protocol.Finished)
		return ok && f.Assignment == run && f.Fence == fence
	})
	require.Eventually(s.t, func() bool { return lastCapacity(s.wire.sent()).SeenSeq == s.seq }, 5*time.Second, 5*time.Millisecond)
	return sent.(protocol.Finished)
}

// offers waits for a capacity of free slots with the reason.
func (s *sick) offers(free int, reason string) {
	s.t.Helper()
	require.Eventually(s.t, func() bool {
		last := lastCapacity(s.wire.sent())
		return last.Free == free && last.Unprepared == reason
	}, 5*time.Second, 5*time.Millisecond, "%d free, %q", free, reason)
}

// Two sandboxes in a row that could not be prepared, of different runs, close the slots; after a
// wait one is offered, a failure there closes them again, a prepared sandbox opens all.
func TestAHostThatCannotPrepareSandboxesHoldsItsSlotsBack(t *testing.T) {
	t.Parallel()
	agent := newSick(t)
	finished := agent.give(uuid.New(), 1, "bad")
	require.Equal(t, &model.Unprepared{Stage: model.PreparationContainer, Timeout: true}, finished.Unprepared)
	agent.offers(4, "")
	agent.give(uuid.New(), 1, "bad")
	agent.offers(0, "container timed out")
	agent.offers(1, "container timed out")
	agent.give(uuid.New(), 1, "bad")
	agent.offers(0, "container timed out")
	agent.offers(1, "container timed out")
	agent.give(uuid.New(), 1, "fine")
	agent.offers(4, "")
}

// One run that fails twice, a prepared sandbox between two failures, and one broken tree checked
// out for two runs say nothing of the host; two broken trees do.
func TestWhatDoesNotHoldSlotsBack(t *testing.T) {
	t.Parallel()
	agent := newSick(t)
	same := uuid.New()
	agent.give(same, 1, "bad")
	agent.give(same, 2, "bad")
	agent.offers(4, "")
	agent.give(uuid.New(), 1, "fine")
	agent.give(uuid.New(), 1, "bad")
	agent.offers(4, "")
	agent.give(uuid.New(), 1, "fine")
	agent.give(uuid.New(), 1, "checkout-a")
	agent.give(uuid.New(), 1, "checkout-a")
	agent.offers(4, "")
	agent.give(uuid.New(), 1, "checkout-b")
	agent.offers(0, "checkout failed")
}
