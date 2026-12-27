package service

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

// waitingPair is a dispatch whose agent was asked for the 45 bytes of an ended run's log, its
// `settled` waiting; timers are the bounds it armed, in order.
type waitingPair struct {
	*given

	run    model.Run
	pair   settlePair
	timers *[]func()
}

func newWaitingPair(t *testing.T) waitingPair {
	t.Helper()
	taking := newGiven(t)
	taking.id = uuid.New()
	timers := []func(){}
	taking.dispatch.afterFunc = func(_ time.Duration, work func()) func() bool {
		timers = append(timers, work)
		return func() bool { return false }
	}
	run := taking.commandRun(1)
	run.State, run.AgentID = model.RunStateFinished, &taking.agent.key
	run.Assignment.State = model.AssignmentStateFinished
	pair := settlePair{agent: taking.agent.key, assignment: taking.id, fence: 1}
	waiting := waitingPair{given: taking, run: run, pair: pair, timers: &timers}
	waiting.declare(45)
	waiting.settle(1)
	require.Equal(t, []string{protocol.TypeResend}, waiting.sent())
	waiting.connection.frames = nil
	return waiting
}

func (waiting waitingPair) declare(named int64) {
	waiting.dispatch.mutex.Lock()
	defer waiting.dispatch.mutex.Unlock()
	waiting.dispatch.declareOutcome(waiting.pair, waiting.agent.generation, named)
}

func (waiting waitingPair) settle(fence int64) {
	frame := protocol.Settled{Type: protocol.TypeSettled, Assignment: waiting.id, Fence: fence, State: string(waiting.run.State)}
	waiting.dispatch.tell(waiting.agent, waiting.dispatch.periodSoFar(), frame, &waiting.run)
}

// sent names the frames the agent was sent.
func (waiting waitingPair) sent() []string {
	types := []string{}
	for _, frame := range waiting.connection.frames {
		switch sent := frame.(type) {
		case protocol.Settled:
			types = append(types, sent.Type)
		case protocol.Resend:
			types = append(types, sent.Type)
		}
	}
	return types
}

func (waiting waitingPair) settled() int {
	return strings.Count(strings.Join(waiting.sent(), " "), protocol.TypeSettled)
}

func (waiting waitingPair) logBytes(t *testing.T, offset, bytes int) {
	t.Helper()
	frame := protocol.EncodeLog(protocol.LogBytes{Assignment: waiting.id, Fence: 1, Offset: int64(offset), Data: make([]byte, bytes)})
	require.NoError(t, waiting.dispatch.ReceivedLog(waiting.agent.key, 0, frame))
}

// quiet lets the bound pass without a byte and fires the newest bound armed.
func (waiting waitingPair) quiet() {
	waiting.dispatch.mutex.Lock()
	if entry := waiting.dispatch.settles[waiting.pair]; entry != nil {
		entry.grown = time.Now().Add(-logCompletion)
	}
	waiting.dispatch.mutex.Unlock()
	(*waiting.timers)[len(*waiting.timers)-1]()
}

// Whatever comes, and in whatever order, the `settled` goes exactly once, never during a pause and
// only once the log is here, the agent sent nothing for the bound, or the server stopped waiting
// for no byte of it.
func TestASettledInEveryOrderOfItsEvents(t *testing.T) {
	t.Parallel()
	events := []string{"append", "pause", "resume", "timer", "withdraw"}
	for _, order := range permutations(events) {
		t.Run(strings.Join(order, " "), func(t *testing.T) {
			t.Parallel()
			waiting := newWaitingPair(t)
			paused, whole, expired := false, false, false
			for _, event := range order {
				before := waiting.settled()
				switch event {
				case "append":
					waiting.logBytes(t, 0, 45)
					whole = true
				case "pause":
					waiting.dispatch.Pause(true)
					paused = true
				case "resume":
					waiting.dispatch.Pause(false)
					paused = false
				case "timer":
					waiting.quiet()
					expired = expired || !paused
				case "withdraw":
					waiting.settle(1)
				}
				if paused && before == 0 { // without standbys a second one of a sent pair goes
					require.Equal(t, before, waiting.settled(), "none during a pause")
				}
				if !whole && !expired {
					require.Zero(t, waiting.settled(), "none before the log is here")
				}
			}
			waiting.dispatch.Pause(false)

			require.LessOrEqual(t, waiting.settled(), 2, "once, and once more for a withdrawal after it went")
			require.Positive(t, waiting.settled())
		})
	}
}

func permutations(values []string) [][]string {
	if len(values) < 2 {
		return [][]string{values}
	}
	all := [][]string{}
	for position, first := range values {
		rest := append(append([]string{}, values[:position]...), values[position+1:]...)
		for _, order := range permutations(rest) {
			all = append(all, append([]string{first}, order...))
		}
	}
	return all
}

// The bound runs from the last byte, so bytes that keep coming keep the `settled` waiting, and
// one that came as the bound fired is seen.
func TestASettledWaitsAsLongAsBytesCome(t *testing.T) {
	t.Parallel()
	waiting := newWaitingPair(t)
	current := waiting.dispatch.copyOf(waiting.id)
	size, err := current.Append(0, make([]byte, 20))
	require.NoError(t, err)

	waiting.quiet() // before the append is reported

	require.Zero(t, waiting.settled())
	waiting.dispatch.copied(waiting.id, current, size)
	waiting.quiet()
	require.Equal(t, 1, waiting.settled())
}

// The agent's logEnd says that it has no more.
func TestALogEndShorterThanNamedEndsTheWait(t *testing.T) {
	t.Parallel()
	waiting := newWaitingPair(t)
	waiting.logBytes(t, 0, 20)

	waiting.dispatch.endLog(waiting.agent.key, protocol.LogEnd{Assignment: waiting.id, Fence: 1, Bytes: 20})

	require.Equal(t, 1, waiting.settled())
	require.Empty(t, waiting.dispatch.settles)
}

// Frames of a pair whose `settled` waits are taken after its copy closed too.
func TestFramesAreTakenAfterTheCopiesBoundWhileTheSettledWaits(t *testing.T) {
	t.Parallel()
	waiting := newWaitingPair(t)
	waiting.dispatch.mutex.Lock()
	waiting.dispatch.finishCopy(waiting.id)
	waiting.dispatch.mutex.Unlock()

	waiting.logBytes(t, 0, 45)

	require.Equal(t, 1, waiting.settled())
}

// A `settled` of another fence or of a run of another agent waits for nothing.
func TestAnothersSettledGoesAtOnce(t *testing.T) {
	t.Parallel()
	for name, moved := range map[string]func(*model.Assignment){
		"a raised fence": func(assignment *model.Assignment) { assignment.Fence = 2 },
		"another agent":  func(assignment *model.Assignment) { assignment.Agent = uuid.New() },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			waiting := newWaitingPair(t)
			moved(waiting.run.Assignment)

			waiting.settle(1)

			require.Equal(t, 1, waiting.settled())
			require.Empty(t, waiting.dispatch.settles)
		})
	}
}

// A queued run given back is no agent's: its former agent's `settled` waits for no log.
func TestTheSettledOfARunGivenBackGoesAtOnce(t *testing.T) {
	t.Parallel()
	waiting := newWaitingPair(t)
	waiting.run.State, waiting.run.AgentID, waiting.run.Assignment = model.RunStateQueued, nil, nil

	waiting.settle(1)

	require.Equal(t, 1, waiting.settled())
	require.Empty(t, waiting.dispatch.settles)
}

// The former agent of a unit that was taken again is settled at once, and the new holder's frames
// are taken: no copy of the log is claimed for the old pair.
func TestTheFormerAgentOfAUnitTakenAgainClaimsNoCopy(t *testing.T) {
	t.Parallel()
	for name, sameAgent := range map[string]bool{"by another agent": false, "under a higher fence": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			taking := newGiven(t)
			taking.id = uuid.New()
			holder := uuid.New()
			if sameAgent {
				holder = taking.agent.key
			}
			taking.units = []model.Assignment{{ID: taking.id, Fence: 2, Agent: holder, State: model.AssignmentStateAssigned}}
			taking.dispatch.running[taking.id] = dispatched{agent: holder, fence: 2}
			pair := settlePair{agent: taking.agent.key, assignment: taking.id, fence: 1}
			taking.dispatch.mutex.Lock()
			taking.dispatch.declareOutcome(pair, 0, 45)
			taking.dispatch.mutex.Unlock()

			require.True(t, taking.dispatch.settleRepeated(t.Context(), taking.agent.key, 0, protocol.Finished{Assignment: taking.id, Fence: 1, LogBytes: 45}))

			require.Len(t, taking.connection.frames, 1)
			require.IsType(t, protocol.Settled{}, taking.connection.frames[0])
			require.Empty(t, taking.dispatch.settles)
			require.Empty(t, taking.dispatch.copies)
			frame := protocol.EncodeLog(protocol.LogBytes{Assignment: taking.id, Fence: 2, Data: []byte("first\n")})
			require.NoError(t, taking.dispatch.ReceivedLog(holder, 0, frame))
			if sameAgent {
				require.Equal(t, int64(2), taking.dispatch.copies[taking.id].fence)
			}
		})
	}
}

// A unit's verdict refused because another holds the unit gets no `settled`: nothing of its
// report stays.
func TestARefusedReportOfAUnitAnotherHoldsLeavesNoEntry(t *testing.T) {
	t.Parallel()
	taking := newGiven(t)
	taking.id = uuid.New()
	taking.units = []model.Assignment{{ID: taking.id, Fence: 2, Agent: uuid.New(), State: model.AssignmentStateAssigned}}
	finished := protocol.Finished{Assignment: taking.id, Fence: 1, LogBytes: 45}
	taking.dispatch.mutex.Lock()
	taking.dispatch.declareOutcome(settlePair{agent: taking.agent.key, assignment: taking.id, fence: 1}, 0, 45)
	taking.dispatch.mutex.Unlock()
	registered := verdictKey{run: taking.id, agent: taking.agent.key}

	require.True(t, taking.dispatch.unitRefused(t.Context(), registered, &pendingVerdict{key: taking.agent.key}, finished, 0))

	require.Empty(t, taking.connection.frames)
	require.Empty(t, taking.dispatch.settles)
}

// What was asked of a connection is asked of the next one anew, however soon it comes: that one
// got no resend.
func TestAReconnectedAgentIsAskedForTheLogAgain(t *testing.T) {
	t.Parallel()
	waiting := newWaitingPair(t)
	next := &recordingConnection{}
	again := &dispatchedAgent{scope: model.NewAgentScope(nil, nil), key: waiting.agent.key, generation: waiting.agent.generation + 1, connection: next, opened: true}
	waiting.dispatch.Disconnected(waiting.agent.key, waiting.agent.generation)
	waiting.dispatch.mutex.Lock()
	waiting.dispatch.agents[again.key] = again
	waiting.dispatch.declareOutcome(waiting.pair, again.generation, 45)
	waiting.dispatch.mutex.Unlock()
	frame := protocol.Settled{Type: protocol.TypeSettled, Assignment: waiting.id, Fence: 1, State: string(waiting.run.State)}

	waiting.dispatch.tell(again, waiting.dispatch.periodSoFar(), frame, &waiting.run)

	require.Len(t, next.frames, 1)
	require.IsType(t, protocol.Resend{}, next.frames[0])
}

// A stopped server leaves no bound armed.
func TestStopDisarmsTheSettlementsBounds(t *testing.T) {
	t.Parallel()
	waiting := newWaitingPair(t)

	waiting.dispatch.Stop()

	waiting.dispatch.mutex.Lock()
	defer waiting.dispatch.mutex.Unlock()
	require.Nil(t, waiting.dispatch.settles[waiting.pair].stop)
}

// A repeated report of a fence the record moved past is answered at once.
func TestARepeatedReportOfAnOldFenceIsSettledAtOnce(t *testing.T) {
	t.Parallel()
	taking := newGiven(t)
	taking.id = uuid.New()
	taking.units = []model.Assignment{{ID: taking.id, Fence: 3, Agent: taking.agent.key, State: model.AssignmentStateFinished}}
	report := protocol.Finished{Assignment: taking.id, Fence: 2, LogBytes: 45}
	taking.dispatch.mutex.Lock()
	taking.dispatch.declareOutcome(settlePair{agent: taking.agent.key, assignment: taking.id, fence: 2}, 0, 45)
	taking.dispatch.mutex.Unlock()

	require.True(t, taking.dispatch.settleRepeated(t.Context(), taking.agent.key, 0, report))

	require.Len(t, taking.connection.frames, 1)
	require.Empty(t, taking.dispatch.settles)
}

// A stopped server sends none: the next leader answers the agent's hello.
func TestAStoppedServerSettlesNothing(t *testing.T) {
	t.Parallel()
	waiting := newWaitingPair(t)
	waiting.dispatch.Stop()

	waiting.logBytes(t, 0, 45)
	waiting.settle(1)

	require.Zero(t, waiting.settled())
}

// An entry is its connection's: it goes with it.
func TestASettlementGoesWithItsConnection(t *testing.T) {
	t.Parallel()
	waiting := newWaitingPair(t)

	waiting.dispatch.Disconnected(waiting.agent.key, waiting.agent.generation)

	require.Empty(t, waiting.dispatch.settles)
}

// Settled pairs leave nothing behind.
func TestASentSettledLeavesNoEntry(t *testing.T) {
	t.Parallel()
	waiting := newWaitingPair(t)

	waiting.logBytes(t, 0, 45)

	require.Empty(t, waiting.dispatch.settles)
}

// Whether the run's upper layers are promoted is asked as the `settled` goes, not as it begins to
// wait: a key revoked meanwhile must not promote (B94).
func TestPromoteIsAskedAsTheSettledGoes(t *testing.T) {
	t.Parallel()
	waiting := newWaitingPair(t)
	waiting.run.Verdict, waiting.run.RequestedBy = model.VerdictGreen, uuid.New()
	waiting.dispatch.cacheWriters = cacheWriterOf{key: waiting.run.RequestedBy, writer: true}
	waiting.settle(1)
	waiting.dispatch.cacheWriters = cacheWriterOf{key: waiting.run.RequestedBy, writer: false}

	waiting.logBytes(t, 0, 45)

	require.Equal(t, 1, waiting.settled())
	require.False(t, waiting.connection.frames[0].(protocol.Settled).Promote)
}

// The welcome's `settled` of a pair with an outcome waits for the log its hello named, and that
// of an abandoned one goes with the welcome.
func TestAWelcomesSettledWaitsForTheNamedLog(t *testing.T) {
	t.Parallel()
	for name, abandoned := range map[string]bool{"held": false, "abandoned": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			taking := newGiven(t)
			taking.id = uuid.New()
			run := taking.commandRun(1)
			run.State, run.AgentID = model.RunStateFinished, &taking.agent.key
			taking.dispatch.mutex.Lock()
			taking.dispatch.declareOutcome(settlePair{agent: taking.agent.key, assignment: taking.id, fence: 1}, 0, 45)
			taking.dispatch.mutex.Unlock()
			frame := protocol.Settled{Type: protocol.TypeSettled, Assignment: taking.id, Fence: 1}
			gone := []model.HeldRun{}
			if abandoned {
				gone = []model.HeldRun{{Run: taking.id, Fence: 1}}
			}

			left, asks := taking.dispatch.welcomeSettled(taking.agent, []protocol.Settled{frame}, map[uuid.UUID]*model.Run{taking.id: &run}, gone)
			for _, ask := range asks {
				ask()
			}

			if abandoned {
				require.Len(t, left, 1)
				require.Empty(t, taking.connection.frames)
				return
			}
			require.Empty(t, left)
			require.Len(t, taking.connection.frames, 1) // the resend
		})
	}
}

// A run cancelled between the hello and the registration of its outcome does not go past the
// wait: the hello's length is entered before anything sees the connection.
func TestAWithdrawalAfterAHelloWaitsForItsLog(t *testing.T) {
	t.Parallel()
	taking := newGiven(t)
	taking.id = uuid.New()
	run := taking.commandRun(1)
	run.AgentID = &taking.agent.key
	taking.dispatch.running[taking.id] = dispatched{agent: taking.agent.key, fence: 1}
	taking.dispatch.mutex.Lock()
	taking.dispatch.declareOutcome(settlePair{agent: taking.agent.key, assignment: taking.id, fence: 1}, 0, 45)
	taking.dispatch.mutex.Unlock()
	run.State = model.RunStateCancelled

	taking.dispatch.Withdraw(run)

	require.Len(t, taking.connection.frames, 1)
	require.IsType(t, protocol.Resend{}, taking.connection.frames[0])
}

// A run cancelled between the welcome's read and the registration of the outcome its hello
// reports does not go past the wait for its log.
func TestAWithdrawalWithinAWelcomeWaitsForTheHellosLog(t *testing.T) {
	t.Parallel()
	taking := newGiven(t)
	taking.id = uuid.New()
	run := taking.commandRun(1)
	run.State, run.AgentID = model.RunStateRunning, &taking.agent.key
	cancelled := run
	cancelled.State = model.RunStateCancelled
	taking.dispatch.running[taking.id] = dispatched{agent: taking.agent.key, fence: 1}
	taking.dispatch.runningOf = func(context.Context, uuid.UUID) ([]model.Run, error) { return []model.Run{run}, nil }
	taking.dispatch.heldUnitsOf = func(context.Context, uuid.UUID) ([]model.Assignment, error) {
		taking.dispatch.Withdraw(cancelled) // the runs are read, nothing of the hello is taken yet
		return nil, nil
	}
	hello := model.AgentConnection{Scope: model.NewAgentScope(nil, nil), Session: uuid.New(), Capacity: 1, Holding: []model.HeldRun{{
		Run: taking.id, Fence: 1, LogBytes: 45, Verdict: &model.AgentVerdict{Agent: taking.agent.key, Fence: 1, LogBytes: 45},
	}}}
	connection := &recordingConnection{}

	welcome, err := taking.dispatch.Connected(t.Context(), taking.agent.key, 1, hello, connection)
	require.NoError(t, err)
	welcome.Sent()

	require.Empty(t, welcome.Settled)
	for _, frame := range connection.frames {
		require.IsNotType(t, protocol.Settled{}, frame)
	}
	require.NotEmpty(t, connection.frames, "the log is asked for")
}

// With standbys a `settled` that waits for its log over a pause is not sent at all, however the
// log comes: the confirmed resume closes the connections and the agents say their pairs again (B162).
func TestAWaitingSettledDoesNotOutliveAPause(t *testing.T) {
	t.Parallel()
	waiting := newWaitingPair(t)
	waiting.dispatch.hub.standbys = true

	waiting.dispatch.Pause(true)
	waiting.logBytes(t, 0, 45)
	waiting.quiet()
	require.Zero(t, waiting.settled(), "none during a pause")
	waiting.dispatch.Pause(false)

	require.Zero(t, waiting.settled())
	require.Empty(t, waiting.dispatch.settles)
}

// An entry goes with its connection or with its own decision: what comes late of an older
// connection, overtaken or not, leaves a newer one's, with the length of the log its hello named
// (B163).
func TestWhatComesOfAnOlderConnectionLeavesANewersEntry(t *testing.T) {
	t.Parallel()
	for name, late := range map[string]func(waiting waitingPair, frame protocol.Settled){
		"an overtaken settled": func(waiting waitingPair, frame protocol.Settled) {
			period := waiting.dispatch.periodSoFar()
			waiting.dispatch.hub.standbys = true
			waiting.dispatch.hub.leader = withdrawnAdmission{}
			waiting.dispatch.tell(waiting.agent, period, frame, &waiting.run)
		},
		"a settled": func(waiting waitingPair, frame protocol.Settled) {
			waiting.dispatch.tell(waiting.agent, waiting.dispatch.periodSoFar(), frame, &waiting.run)
		},
		"a refused report": func(waiting waitingPair, _ protocol.Settled) {
			waiting.dispatch.forgetUndue(waiting.pair, waiting.agent.generation)
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			waiting := newWaitingPair(t)
			newer := waiting.agent.generation + 1
			waiting.dispatch.mutex.Lock()
			waiting.dispatch.declareOutcome(waiting.pair, newer, 45)
			waiting.dispatch.mutex.Unlock()

			late(waiting, protocol.Settled{Type: protocol.TypeSettled, Assignment: waiting.id, Fence: 1, State: string(waiting.run.State)})

			require.Equal(t, newer, waiting.dispatch.settles[waiting.pair].connection)
			require.Equal(t, int64(45), waiting.dispatch.settles[waiting.pair].named)
			require.Zero(t, waiting.settled())
		})
	}
}
