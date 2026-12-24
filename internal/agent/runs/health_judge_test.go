package runs_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/agent/runs"
	"github.com/govengers/builder/internal/model"
)

// sickOf is a sick machine over executor that offers no slot again within the test.
func sickOf(t *testing.T, executor runs.Executor, change func(options *runs.Options)) *sick {
	t.Helper()
	built := newMachineWith(t, 4, nil, func(options *runs.Options) {
		options.Executor, options.Withhold = executor, time.Hour
		change(options)
	})
	return &sick{machine: built, t: t}
}

func unchanged(*runs.Options) {}

// close holds the machine's slots back with two containers that ran out of time.
func (s *sick) close() {
	s.t.Helper()
	s.give(uuid.New(), 1, "bad")
	s.give(uuid.New(), 1, "bad")
}

// finishedOf waits for the run's finished.
func (s *sick) finishedOf(run uuid.UUID) protocol.Finished {
	s.t.Helper()
	return s.wire.await(s.t, func(frame any) bool {
		f, ok := frame.(protocol.Finished)
		return ok && f.Assignment == run
	}).(protocol.Finished)
}

func TestWhatConfirmsAFailure(t *testing.T) {
	t.Parallel()
	for name, test := range map[string]struct {
		trees, images [2]string
		reason        string
	}{
		"another step":                     {trees: [2]string{"checkout", "network"}, reason: "network failed"},
		"another step, one image":          {trees: [2]string{"network", "x1"}, reason: "container failed"},
		"one image's container twice":      {trees: [2]string{"x1", "x2"}, images: [2]string{"a", "a"}},
		"two images' containers":           {trees: [2]string{"x1", "x2"}, images: [2]string{"a", "b"}, reason: "container failed"},
		"one tree fetched twice":           {trees: [2]string{"unfetched", "unfetched"}},
		"two trees fetched":                {trees: [2]string{"unfetched-a", "unfetched-b"}, reason: "fetch failed"},
		"one tree's network twice":         {trees: [2]string{"network", "network"}, reason: "network failed"},
		"a timed out container, one image": {trees: [2]string{"bad", "bad"}, reason: "container timed out"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			agent := sickOf(t, preparations{}, unchanged)
			for index, tree := range test.trees {
				agent.image = test.images[index]
				agent.give(uuid.New(), 1, tree)
			}
			free := 4
			if test.reason != "" {
				free = 0
			}
			agent.offers(free, test.reason)
		})
	}
}

// waits are the waits the agent's health events said, in milliseconds.
type waits struct {
	mutex sync.Mutex
	said  []int64
}

func (w *waits) emit(event *wideevent.Event) {
	for _, field := range event.Fields() {
		if wait, is := field.Value.(int64); is && field.Key == "agent.health.wait_ms" {
			w.mutex.Lock()
			w.said = append(w.said, wait)
			w.mutex.Unlock()
		}
	}
}

func (w *waits) all() []int64 {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	return append([]int64(nil), w.said...)
}

// Each probe that fails doubles the wait, up to ten times the first.
func TestTheWaitDoublesToItsBound(t *testing.T) {
	t.Parallel()
	said := &waits{}
	agent := sickOf(t, preparations{}, func(options *runs.Options) {
		options.Withhold, options.Emitter = 20*time.Millisecond, wideevent.EmitterFunc(said.emit)
	})
	agent.close()
	for range 5 {
		agent.offers(1, "container timed out")
		agent.give(uuid.New(), 1, "bad")
	}
	require.Equal(t, []int64{20, 40, 80, 160, 200, 200}, said.all())
}

// What was assigned before the slots closed, or beside the probe, fails without counting.
func TestOnlyTheProbeCountsWhileHeld(t *testing.T) {
	t.Parallel()
	said := &waits{}
	agent := sickOf(t, preparations{}, func(options *runs.Options) { options.Emitter = wideevent.EmitterFunc(said.emit) })
	agent.close()
	agent.give(uuid.New(), 1, "bad")
	require.Equal(t, []int64{time.Hour.Milliseconds()}, said.all())
}

// A probe that says nothing of the host leaves the slots held and is followed by another.
func TestAProbeThatSaysNothingIsFollowedByAnother(t *testing.T) {
	t.Parallel()
	agent := sickOf(t, preparations{}, func(options *runs.Options) { options.Withhold = 200 * time.Millisecond })
	agent.close()
	agent.offers(1, "container timed out")
	agent.give(uuid.New(), 1, "mismatch")
	agent.offers(0, "container timed out")
	agent.offers(1, "container timed out")
}

// long is preparations, and "long" is a sandbox prepared and its command started at once that ends
// only when released; "stuck" is a preparation that only the execution's stop ends.
type long struct{ release chan struct{} }

func (l long) Execute(ctx context.Context, assign protocol.Assign, started func(time.Time)) runs.Execution {
	release := func(context.Context) (runs.Release, error) { return runs.Release{}, nil }
	switch assign.Tree {
	case "long":
		started(time.Now())
		<-l.release
		return runs.Execution{Outcome: protocol.Outcome{Verdict: "green"}, Prepared: true, Release: release}
	case "silent": // prepared, its command's start never told
		return runs.Execution{Outcome: protocol.Outcome{Verdict: "errored"}, Prepared: true, Release: release}
	case "stuck":
		<-ctx.Done()
		return runs.Execution{
			Outcome: protocol.Outcome{Verdict: "errored"}, Release: release,
			Unprepared: &model.Unprepared{Stage: model.PreparationContainer, Timeout: true},
		}
	}
	return preparations{}.Execute(ctx, assign, started)
}

// A sandbox opens the slots when its command starts, and a job whose sandbox was prepared before
// the failures says nothing of the host when it ends.
func TestASandboxCountsWhenItsCommandStarts(t *testing.T) {
	t.Parallel()
	t.Run("opens at the start", func(t *testing.T) {
		t.Parallel()
		release := make(chan struct{})
		defer close(release)
		agent := sickOf(t, long{release: release}, unchanged)
		agent.close()
		agent.offers(0, "container timed out")
		agent.send(uuid.New(), 1, "long")
		agent.offers(3, "")
	})
	t.Run("not again at the end", func(t *testing.T) {
		t.Parallel()
		release := make(chan struct{})
		agent := sickOf(t, long{release: release}, unchanged)
		end := sync.OnceFunc(func() { close(release) })
		defer end() // a failure above must not leave the machine waiting
		old := uuid.New()
		agent.send(old, 1, "long")
		agent.wire.await(t, func(frame any) bool {
			e, ok := frame.(protocol.AssignmentEvent)
			return ok && e.Type == protocol.TypeStarted
		})
		agent.close()
		agent.offers(0, "container timed out")
		end()
		agent.finishedOf(old)
		require.Eventually(t, func() bool { return !agent.Holding() }, 5*time.Second, 5*time.Millisecond)
		require.Equal(t, "container timed out", lastCapacity(agent.wire.sent()).Unprepared)
	})
}

// A probe that is given up before it executes, by a settled, a self-fence or a higher fence that
// is given up too, leaves its slot offered again.
func TestAProbeThatNeverExecutesIsOfferedAgain(t *testing.T) {
	t.Parallel()
	settle := func(t *testing.T, agent *sick, run uuid.UUID, fence int64) {
		require.NoError(t, agent.Frame(protocol.TypeSettled, settledFrame(t, run, fence)))
	}
	for name, end := range map[string]func(t *testing.T, agent *sick, probe uuid.UUID){
		"settled":      func(t *testing.T, agent *sick, probe uuid.UUID) { settle(t, agent, probe, 1) },
		"a self-fence": func(_ *testing.T, agent *sick, _ uuid.UUID) { agent.Fence() },
		"replaced, then settled": func(t *testing.T, agent *sick, probe uuid.UUID) {
			agent.send(probe, 2, "fine")
			settle(t, agent, probe, 2)
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			agent := sickOf(t, preparations{}, func(options *runs.Options) { options.Withhold = 100 * time.Millisecond })
			agent.close()
			agent.offers(1, "container timed out")
			agent.Fence() // the assign on its way is taken and waits
			probe := uuid.New()
			agent.send(probe, 1, "fine")
			end(t, agent, probe)
			agent.welcome(2)
			agent.Deliver()
			// the capacity of the new connection, which counts its sequence anew, not one from before
			require.Eventually(t, func() bool { return lastCapacity(agent.wire.sent()).SeenSeq == 0 }, 5*time.Second, 5*time.Millisecond)
			agent.offers(1, "container timed out")
		})
	}
}

// The agent's stop ends a preparation: its finished names the stop, never a step of the host's.
func TestTheAgentsStopDropsTheStep(t *testing.T) {
	t.Parallel()
	agent := sickOf(t, long{}, unchanged)
	run := uuid.New()
	agent.send(run, 1, "stuck")
	require.Eventually(t, agent.Holding, 5*time.Second, 5*time.Millisecond)
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	agent.Stop(ctx)
	finished := agent.finishedOf(run)
	require.Equal(t, runs.SummaryAgentStopped, finished.Outcome.Summary)
	require.Nil(t, finished.Unprepared)
}

// A sandbox whose command's start was never told counts when its execution ends, and the hello of
// a new connection says why the slots are held.
func TestTheEndAndTheHelloSayWhatTheHostDid(t *testing.T) {
	t.Parallel()
	agent := sickOf(t, long{}, unchanged)
	agent.close()
	agent.offers(0, "container timed out")
	require.Equal(t, "container timed out", agent.Hello(uuid.New(), "test", limits()).Capacity.Unprepared)
	agent.give(uuid.New(), 1, "silent")
	agent.offers(4, "")
}
