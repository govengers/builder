package service

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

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
// record may have changed in between, and the welcome of the connection anew answers it (B162).
func TestASettledReadBeforeAPauseIsNotSent(t *testing.T) {
	t.Parallel()
	for name, settle := range settleCallers {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				frames := make(sentFrames, 4)
				dispatch, agent, _ := servingDispatch(t, frames)
				dispatch.hub.standbys = true
				writer := slowCacheWriter{&atomic.Bool{}, make(chan struct{}), make(chan struct{})}
				dispatch.cacheWriters = writer
				run := model.Run{ID: uuid.New(), AgentID: &agent.key, Assignment: &model.Assignment{Agent: agent.key, Fence: 1}, State: model.RunStateFinished, Verdict: model.VerdictGreen, RequestedBy: uuid.New()}
				dispatch.readRun = func(context.Context, uuid.UUID) (*model.Run, error) { read := run; return &read, nil }
				done := make(chan struct{})
				go func() {
					defer close(done)
					settle(t.Context(), dispatch, agent, run)
				}()
				<-writer.waiting
				dispatch.Pause(true)
				dispatch.Pause(false)
				close(writer.release)
				<-done
				select {
				case frame := <-frames:
					t.Fatalf("read before the pause, sent %+v", frame)
				case <-time.After(time.Hour): // the bubble's: a send still to come has happened by then
				}
			})
		})
	}
}

// overtakenUnit is a leader with standbys that holds a unit and the agent's verdict of it.
type overtakenUnit struct {
	dispatch   *AgentDispatch
	agent      *dispatchedAgent
	frames     sentFrames
	unit       model.Assignment
	registered verdictKey
	verdict    *pendingVerdict
}

func holdAVerdict(t *testing.T) *overtakenUnit {
	t.Helper()
	frames := make(sentFrames, 4)
	dispatch, agent, _ := servingDispatch(t, frames)
	dispatch.hub.standbys = true
	run := unitsRunOn(agent)
	unit := heldUnitOf(agent, run.ID)
	unit.Payload = unitPayload()
	dispatch.units[unit.ID], dispatch.running[unit.ID] = unit, dispatched{agent: agent.key, fence: unit.Fence}
	dispatch.backstops[unit.ID] = &deadline{stop: func() bool { return true }}
	finished := protocol.Finished{Type: protocol.TypeFinished, Assignment: unit.ID, Fence: unit.Fence}
	held := &overtakenUnit{
		dispatch: dispatch, agent: agent, frames: frames, unit: unit, registered: verdictKey{run: unit.ID, agent: agent.key},
		verdict: &pendingVerdict{key: agent.key, finished: finished, wake: make(chan struct{}, 1), stop: make(chan struct{})},
	}
	dispatch.verdicts[held.registered] = held.verdict
	return held
}

// pauseAndResume is a failover between two of the leader's steps.
func (h *overtakenUnit) pauseAndResume() {
	h.dispatch.Pause(true)
	h.dispatch.Pause(false)
}

// leading is what the dispatch's work runs on now.
func (h *overtakenUnit) leading() context.Context {
	h.dispatch.mutex.Lock()
	defer h.dispatch.mutex.Unlock()
	return h.dispatch.leadingContext()
}

// ended is the unit's row as a failover may take it back.
func (h *overtakenUnit) ended() *model.Assignment {
	row := finishedAt(h.unit, h.unit.Fence)
	row.State = model.AssignmentStateGivenUp
	return &row
}

// A confirmed resume is to the agents as a takeover: their connections go, with the verdicts not
// written and the ends marked, and the run runs on (B162).
func TestAConfirmedResumeForgetsTheConnectionsAndWhatAPauseLeftOfEnds(t *testing.T) {
	t.Parallel()
	for _, standbys := range []bool{true, false} {
		t.Run(fmt.Sprintf("standbys %t", standbys), func(t *testing.T) {
			t.Parallel()
			held := holdAVerdict(t)
			held.dispatch.hub.standbys = standbys
			defer held.dispatch.beginRead()()
			held.dispatch.learntEnd(held.agent.key, endedForGood)

			held.dispatch.Pause(true)
			held.dispatch.learntEnd(held.unit.ID, endedForGood) // a commit answered during the pause
			held.dispatch.Pause(false)

			held.dispatch.mutex.Lock()
			defer held.dispatch.mutex.Unlock()
			require.Contains(t, held.dispatch.units, held.unit.ID, "the run runs on")
			if !standbys {
				require.Same(t, held.agent, held.dispatch.agents[held.agent.key])
				require.Same(t, held.verdict, held.dispatch.verdicts[held.registered])
				require.Contains(t, held.dispatch.endedMeanwhile, held.agent.key)
				return
			}
			require.Empty(t, held.dispatch.agents)
			require.Empty(t, held.dispatch.verdicts)
			require.Empty(t, held.dispatch.endedMeanwhile)
			require.Contains(t, held.dispatch.graces, held.agent.key)
		})
	}
}

// A give-up's row, read back because the write was refused, forgets nothing and tells nothing if a
// pause overtook the attempt or the read, or if it shows the agent still holding the fence.
func TestAGiveUpsRowForgetsNothingThatStillCounts(t *testing.T) {
	t.Parallel()
	for name, arrange := range map[string]func(held *overtakenUnit){
		"a pause in the attempt, the unit still held": func(held *overtakenUnit) {
			held.dispatch.giveUpUnit = func(context.Context, uuid.UUID, model.GiveUp, func(context.Context, model.Assignment) error) (*model.Assignment, error) {
				held.pauseAndResume()
				return nil, model.ErrConflict
			}
			held.dispatch.readAssignment = func(context.Context, uuid.UUID) (*model.Assignment, error) { return &held.unit, nil }
		},
		"a pause in the attempt, the unit ended": func(held *overtakenUnit) {
			held.dispatch.giveUpUnit = func(context.Context, uuid.UUID, model.GiveUp, func(context.Context, model.Assignment) error) (*model.Assignment, error) {
				held.pauseAndResume()
				return nil, model.ErrConflict
			}
			held.dispatch.readAssignment = func(context.Context, uuid.UUID) (*model.Assignment, error) { return held.ended(), nil }
		},
		"a pause in the read": func(held *overtakenUnit) {
			held.dispatch.giveUpUnit = func(context.Context, uuid.UUID, model.GiveUp, func(context.Context, model.Assignment) error) (*model.Assignment, error) {
				return nil, model.ErrConflict
			}
			held.dispatch.readAssignment = func(context.Context, uuid.UUID) (*model.Assignment, error) {
				held.pauseAndResume()
				return held.ended(), nil
			}
		},
		"no pause, the unit still held": func(held *overtakenUnit) {
			held.dispatch.giveUpUnit = func(context.Context, uuid.UUID, model.GiveUp, func(context.Context, model.Assignment) error) (*model.Assignment, error) {
				return nil, model.ErrConflict
			}
			held.dispatch.readAssignment = func(context.Context, uuid.UUID) (*model.Assignment, error) { return &held.unit, nil }
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			held := holdAVerdict(t)
			arrange(held)

			held.dispatch.giveUp(held.leading(), runEnd{run: held.unit.ID, agent: held.agent.key, fence: held.unit.Fence, summary: model.SummaryAgentDidNotReport, unit: true})

			held.dispatch.mutex.Lock()
			defer held.dispatch.mutex.Unlock()
			require.Contains(t, held.dispatch.units, held.unit.ID)
			if len(held.frames) > 0 {
				t.Fatalf("told %+v", <-held.frames)
			}
		})
	}
}

// What a read showed that a pause overtook marks no end, which would keep a welcome from taking the
// assignment.
func TestAnEndReadAcrossAPauseIsNotMarked(t *testing.T) {
	t.Parallel()
	for name, look := range map[string]func(t *testing.T, held *overtakenUnit){
		"after a refused write": func(t *testing.T, held *overtakenUnit) { held.dispatch.markAsRecorded(t.Context(), held.unit.ID) },
		"at a welcome": func(t *testing.T, held *overtakenUnit) {
			_, _, err := held.dispatch.settledOfHeld(t.Context(), model.NewAgentScope(nil, nil), held.agent.key, []model.HeldRun{{Run: held.unit.ID, Fence: held.unit.Fence}}, nil)
			require.NoError(t, err)
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			held := holdAVerdict(t)
			held.dispatch.readRun = func(context.Context, uuid.UUID) (*model.Run, error) {
				held.pauseAndResume()
				return &model.Run{ID: held.unit.ID, State: model.RunStateCancelled}, nil
			}
			defer held.dispatch.beginRead()()

			look(t, held)

			require.NotContains(t, held.dispatch.endedMeanwhile, held.unit.ID)
		})
	}
}

// Without standbys a report sent again while a refusal is read changes nothing: the verdict is done.
func TestWithoutStandbysARepeatedReportDoesNotKeepARefusedVerdict(t *testing.T) {
	t.Parallel()
	held := holdAVerdict(t)
	held.dispatch.hub.standbys = false
	newer := held.unit
	newer.Fence++
	held.dispatch.readAssignment = func(context.Context, uuid.UUID) (*model.Assignment, error) {
		held.dispatch.report(held.agent.key, held.agent.generation, held.verdict.finished, nil)
		return &newer, nil
	}
	ctx := wideevent.NewContext(t.Context(), wideevent.Begin(held.dispatch.emitter, "test"))

	require.True(t, held.dispatch.verdictDone(ctx, held.registered, held.verdict, held.verdict.finished, writtenVerdict{err: model.ErrConflict}))
}

// A cancellation read before a pause and taken up in it forgets the run's verdict; the run is held
// again by the confirmed record, so nothing is told and the agent joins anew to report it (B162).
func TestAWithdrawalAcrossAPauseLeavesTheAgentToReportAgain(t *testing.T) {
	t.Parallel()
	held := holdAVerdict(t)
	now := time.Now()
	id := uuid.New()
	run := model.Run{ID: id, State: model.RunStateRunning, AgentID: &held.agent.key, StartedAt: &now, Assignment: &model.Assignment{ID: id, Agent: held.agent.key, Session: held.agent.session, Fence: 1, Kind: model.AssignmentKindCommand, State: model.AssignmentStateAssigned}}
	recordOf(held.dispatch, func() []model.Run { return []model.Run{run} }, func() []model.Assignment { return nil })
	held.dispatch.hub.standbys = true
	held.dispatch.readRun = func(context.Context, uuid.UUID) (*model.Run, error) { read := run; return &read, nil }
	held.dispatch.units, held.dispatch.running = map[uuid.UUID]model.Assignment{}, map[uuid.UUID]dispatched{}
	held.dispatch.mutex.Lock()
	held.dispatch.registerRun(run, held.agent.key)
	held.dispatch.mutex.Unlock()

	held.dispatch.Pause(true)
	cancelled := run
	cancelled.State = model.RunStateCancelled
	held.dispatch.Withdraw(cancelled)
	require.Empty(t, held.dispatch.Resumed(t.Context()))
	held.dispatch.Pause(false)

	held.dispatch.mutex.Lock()
	defer held.dispatch.mutex.Unlock()
	require.Equal(t, int64(1), held.dispatch.running[id].fence)
	require.Empty(t, held.dispatch.agents, "the agent joins anew")
	require.Empty(t, held.frames)
}

// The end a resume marked before its confirmation failed does not keep the next one from taking
// the assignment, whatever read is still open.
func TestAFailedResumesEndMarkDoesNotOutliveIt(t *testing.T) {
	t.Parallel()
	held := holdAVerdict(t)
	run := unitsRunOn(held.agent)
	run.ID = held.unit.Run
	restored := false
	recordOf(held.dispatch, func() []model.Run { return []model.Run{run} }, func() []model.Assignment {
		if restored {
			return []model.Assignment{held.unit}
		}
		return nil
	})
	held.dispatch.hub.standbys = true
	held.dispatch.readRun = func(context.Context, uuid.UUID) (*model.Run, error) { return nil, model.ErrNotFound }
	held.dispatch.readAssignment = func(context.Context, uuid.UUID) (*model.Assignment, error) {
		if restored {
			return &held.unit, nil
		}
		return held.ended(), nil
	}
	defer held.dispatch.beginRead()() // another read, open through both resumes

	held.dispatch.Pause(true)
	require.Empty(t, held.dispatch.Resumed(t.Context()))
	held.dispatch.Pause(true) // the confirmation failed
	restored = true
	require.Empty(t, held.dispatch.Resumed(t.Context()))
	held.dispatch.Pause(false)

	_, taken := held.dispatch.unitAssignment(held.unit.ID)
	require.True(t, taken)
}

// closedOn is a connection that hands over the code it is closed with.
type closedOn struct {
	sentFrames
	codes chan int
}

func (c closedOn) Close(code int, _ string) { c.codes <- code }

// A read of the record from before a pause, the agent's new hello answered in between and the end
// in the record only afterwards: nothing is told on that read, and nothing would be told at all, so
// the connection is closed once more for the agent to ask anew (B162). While the pause lasts, the
// confirmed resume still to come does that.
func TestASettlementThatMissedTheNewHelloHasTheAgentAskAnew(t *testing.T) {
	t.Parallel()
	for name, telling := range map[string]func(held *overtakenUnit, across func()){
		"a settlement": func(held *overtakenUnit, across func()) {
			period := held.dispatch.periodSoFar()
			across()
			held.dispatch.tell(held.agent, period, settledFrame(held.unit.ID, held.unit.Fence, model.RunStateCancelled, false), nil)
		},
		"a unit's row read back": func(held *overtakenUnit, across func()) {
			leading := held.leading()
			across()
			require.False(t, held.dispatch.readUnitEnded(leading, *held.ended(), held.agent.key, held.unit.Fence))
		},
		"a repeated finished": func(held *overtakenUnit, across func()) {
			held.dispatch.readRun = func(context.Context, uuid.UUID) (*model.Run, error) {
				across()
				return &model.Run{ID: held.unit.ID, State: model.RunStateCancelled}, nil
			}
			require.True(t, held.dispatch.settleRepeated(t.Context(), held.agent.key, held.agent.generation, held.verdict.finished))
		},
	} {
		for _, leading := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s, leading again %t", name, leading), func(t *testing.T) {
				t.Parallel()
				held := holdAVerdict(t)
				anew := closedOn{sentFrames: make(sentFrames, 4), codes: make(chan int, 4)}

				telling(held, func() {
					held.dispatch.Pause(true)
					if !leading {
						return
					}
					held.dispatch.Pause(false)
					held.dispatch.hub.mutex.Lock()
					held.dispatch.hub.current = map[uuid.UUID]*agentLink{held.agent.key: {scope: model.NewAgentScope(nil, nil), connection: anew}}
					held.dispatch.hub.mutex.Unlock()
					held.dispatch.mutex.Lock()
					defer held.dispatch.mutex.Unlock()
					held.dispatch.agents[held.agent.key] = &dispatchedAgent{scope: model.NewAgentScope(nil, nil), key: held.agent.key, generation: held.agent.generation + 1, connection: anew, delivered: deliveries{}}
				})

				if leading {
					select {
					case code := <-anew.codes:
						require.Equal(t, protocol.CloseNotLeader, code)
					case <-time.After(time.Minute): //nolint:forbidigo // bounds the wait for the close
						t.Fatal("the agent is not asked to say anew what it holds")
					}
				}
				require.Empty(t, anew.sentFrames)
				require.Empty(t, held.frames)
			})
		}
	}
}
