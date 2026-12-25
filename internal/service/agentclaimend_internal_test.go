package service

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/runlog"
)

// Frames of bytes the copy already holds do not put a claim's end off (B163).
func TestFramesThatRepeatBytesDoNotKeepAClaim(t *testing.T) {
	taking, _ := claiming(t, nil)
	dispatch := taking.dispatch
	var expire func()
	dispatch.afterFunc = func(_ time.Duration, f func()) func() bool { expire = f; return func() bool { return true } }
	log := taking.ended(8, time.Second)
	dispatch.claimOwed(t.Context(), []OwedLog{log})
	frame := protocol.EncodeLog(protocol.LogBytes{Assignment: log.ID, Fence: log.Fence, Data: []byte("ab")})
	require.NoError(t, dispatch.ReceivedLog(log.Agent, 0, frame))
	for range 4 {
		dispatch.copies[log.ID].grewAt = time.Now().Add(-6 * time.Second)
		require.NoError(t, dispatch.ReceivedLog(log.Agent, 0, frame))
		expire()
		if dispatch.copies[log.ID] == nil {
			return
		}
	}
	t.Fatalf("duplicate frames kept claim through four expirations at %d bytes", dispatch.copies[log.ID].copier.Size())
}

// A welcome long after the run's end does not end the question to the other servers: the first
// reader's claim still asks them once (B163).
func TestAHelloBeforeTheFirstReaderStillAsksTheOtherServers(t *testing.T) {
	source := &onceAsked{data: "abcdefgh"}
	taking, _ := claiming(t, source)
	dispatch := taking.dispatch
	dispatch.ledSince = time.Now().Add(-5 * time.Minute)
	log := taking.ended(8, 30*time.Minute)
	run := &model.Run{ID: log.ID, AgentID: &log.Agent, State: model.RunStateFinished, FinishedAt: log.EndedAt, Assignment: &model.Assignment{Agent: log.Agent, Fence: log.Fence}}
	dispatch.askLackingLocked(taking.agent, []model.HeldRun{{Run: log.ID, Fence: log.Fence, LogBytes: 8, Verdict: &model.AgentVerdict{}}}, map[uuid.UUID]*model.Run{log.ID: run})
	dispatch.claimOwed(t.Context(), []OwedLog{log})
	size, err := dispatch.logs.FileSize(log.ID, 1)
	require.NoError(t, err)
	require.EqualValues(t, 8, size)
	require.EqualValues(t, 1, source.asked.Load())
}

// A logEnd the copy reached before the verdict counts like one behind it (B163).
func TestALogEndBeforeTheVerdictIsRemembered(t *testing.T) {
	taking, _ := claiming(t, nil)
	dispatch := taking.dispatch
	log := taking.ended(8, time.Second)
	owner := dispatched{agent: log.Agent, fence: log.Fence}
	dispatch.running[log.ID] = owner
	require.NoError(t, dispatch.ReceivedLog(log.Agent, 0, protocol.EncodeLog(protocol.LogBytes{Assignment: log.ID, Fence: log.Fence, Data: []byte("abcd")})))
	dispatch.endLog(log.Agent, protocol.LogEnd{Assignment: log.ID, Fence: log.Fence, Bytes: 4})
	dispatch.endCopy(log.ID, owner)
	delete(dispatch.running, log.ID)
	require.Nil(t, dispatch.copies[log.ID])
	dispatch.claimOwed(t.Context(), []OwedLog{log})
	look, err := dispatch.logs.Look(log.ID, 1, uuid.Nil)
	require.NoError(t, err)
	require.False(t, look.Claimed)
}

// An empty file is a log: one that ended long ago is not claimed for it (B163).
func TestAnEmptyFileOfAnOldLogIsWhole(t *testing.T) {
	source := &onceAsked{}
	taking, _ := claiming(t, source)
	log := taking.ended(0, time.Hour)
	log.Length = nil
	file, err := taking.dispatch.logs.Create(log.ID)
	require.NoError(t, err)
	require.NoError(t, file.Close())
	taking.dispatch.claimOwed(t.Context(), []OwedLog{log})
	require.Zero(t, source.asked.Load())
}

// A claim that still grows past its deadline is not ended by a welcome: its own timer ends it
// (B163).
func TestAWelcomeLeavesAStandingClaim(t *testing.T) {
	taking, _ := claiming(t, nil)
	dispatch := taking.dispatch
	dispatch.ledSince = time.Now().Add(-40 * time.Second)
	var expire func()
	dispatch.afterFunc = func(_ time.Duration, f func()) func() bool { expire = f; return func() bool { return true } }
	log := taking.ended(8, 59900*time.Millisecond)
	dispatch.claimOwed(t.Context(), []OwedLog{log})
	require.NoError(t, dispatch.ReceivedLog(log.Agent, 0, protocol.EncodeLog(protocol.LogBytes{Assignment: log.ID, Fence: log.Fence, Data: []byte("abcd")})))
	time.Sleep(time.Until(log.EndedAt.Add(logCompletion))) //nolint:forbidigo // the log's completion time has to pass
	expire()
	require.NotNil(t, dispatch.copies[log.ID])
	run := &model.Run{ID: log.ID, AgentID: &log.Agent, State: model.RunStateFinished, FinishedAt: log.EndedAt, Assignment: &model.Assignment{Agent: log.Agent, Fence: log.Fence}}
	dispatch.askLackingLocked(taking.agent, []model.HeldRun{{Run: log.ID, Fence: log.Fence, LogBytes: 8, Verdict: &model.AgentVerdict{}}}, map[uuid.UUID]*model.Run{log.ID: run})
	look, err := dispatch.logs.Look(log.ID, 1, uuid.Nil)
	require.NoError(t, err)
	require.True(t, look.Claimed)
}

// What is known of a log is forgotten a takeover window after it was decided, a standing claim
// never (B163).
func TestWhatIsKnownOfALogIsForgottenAfterTheTakeoverWindow(t *testing.T) {
	taking, _ := claiming(t, nil)
	dispatch := taking.dispatch
	over, standing := logClaimKey{uuid.New(), 1}, logClaimKey{uuid.New(), 1}
	old := time.Now().Add(-takeoverWindow - time.Second)
	dispatch.claims[over], dispatch.claims[standing] = claimOver, claimStands
	dispatch.reached[over] = 4
	dispatch.decided[over], dispatch.decided[standing] = old, old

	dispatch.rememberLocked(logClaimKey{uuid.New(), 1})

	require.NotContains(t, dispatch.claims, over)
	require.NotContains(t, dispatch.reached, over)
	require.Equal(t, claimStands, dispatch.claims[standing])
}

// lostRun is the record's run of an execution whose agent the server gave up.
func lostRun(log OwedLog) model.Run {
	return model.Run{
		ID: log.ID, AgentID: &log.Agent, State: model.RunStateFinished, FinishedAt: log.EndedAt,
		Summary:    model.SummaryLostAgent,
		Assignment: &model.Assignment{Agent: log.Agent, Fence: log.Fence, State: model.AssignmentStateGivenUp},
	}
}

// An end found after a pause makes the log owed like any other: the other servers are asked
// (B163).
func TestARunFoundEndedAfterAPauseClaimsItsLog(t *testing.T) {
	source := &onceAsked{data: "abcdefgh"}
	taking, _ := claiming(t, source)
	dispatch := taking.dispatch
	dispatch.ctx = t.Context()
	log := taking.ended(8, time.Second)
	run := lostRun(log)
	held := dispatched{agent: log.Agent, fence: log.Fence}
	dispatch.settling[log.ID] = held

	dispatch.settle(t.Context(), log.ID, held, endRead{run: &run, end: endedForGood})

	require.Eventually(t, func() bool { return dispatch.copySize(log.ID) == 8 }, time.Second, 5*time.Millisecond)
}

// So does the end of a build or unit, and the claim of a lost one closes its copy once the other
// servers answered: its agent sends nothing more (B163).
func TestAnEndedUnitClaimsItsLogAndALostOneClosesAfterwards(t *testing.T) {
	source := &onceAsked{data: "abcdefgh"}
	taking, _ := claiming(t, source)
	dispatch := taking.dispatch
	dispatch.ctx = t.Context()
	log := taking.ended(8, time.Second)
	dispatch.running[log.ID] = dispatched{agent: log.Agent, fence: log.Fence}
	require.NoError(t, dispatch.ReceivedLog(log.Agent, 0, protocol.EncodeLog(protocol.LogBytes{Assignment: log.ID, Fence: log.Fence, Data: []byte("ab")})))
	unit := model.Assignment{
		ID: log.ID, Agent: log.Agent, Fence: log.Fence, State: model.AssignmentStateGivenUp,
		EndedAt: log.EndedAt, Outcome: model.Outcome{Summary: model.SummaryLostAgent},
	}

	dispatch.unitEnded(unit, log.Agent, log.Fence)

	require.Eventually(t, func() bool { return dispatch.copyOf(log.ID) == nil }, time.Second, 5*time.Millisecond)
	size, err := dispatch.logs.FileSize(log.ID, log.Fence)
	require.NoError(t, err)
	require.EqualValues(t, 8, size)
}

// Giving a lost agent's build or unit up leaves a claim that still asks alone (B163).
func TestGivingAnAgentUpLeavesAStandingClaim(t *testing.T) {
	taking, _ := claiming(t, nil)
	dispatch := taking.dispatch
	log := taking.ended(8, time.Second)
	dispatch.claimOwed(t.Context(), []OwedLog{log})

	dispatch.releaseLost(model.Assignment{
		ID: log.ID, Fence: log.Fence, State: model.AssignmentStateGivenUp, Outcome: model.Outcome{Summary: model.SummaryLostAgent},
	})

	require.NotNil(t, dispatch.copyOf(log.ID))
}

// A build or unit found ended after a pause reads as a run without an agent: its assignment says
// what is owed (B163).
func TestAUnitFoundEndedAfterAPauseClaimsItsLog(t *testing.T) {
	source := &onceAsked{data: "abcdefgh"}
	taking, _ := claiming(t, source)
	dispatch := taking.dispatch
	dispatch.ctx = t.Context()
	log := taking.ended(8, time.Second)
	run := model.Run{ID: log.ID, State: model.RunStateFinished, FinishedAt: log.EndedAt, Assignment: &model.Assignment{
		ID: log.ID, Agent: log.Agent, Fence: log.Fence, State: model.AssignmentStateFinished, EndedAt: log.EndedAt, LogBytes: log.Length,
	}}
	held := dispatched{agent: log.Agent, fence: log.Fence}
	dispatch.settling[log.ID] = held

	dispatch.settle(t.Context(), log.ID, held, endRead{run: &run, end: endedForGood})

	require.Eventually(t, func() bool { return dispatch.copySize(log.ID) == 8 }, time.Second, 5*time.Millisecond)
}

// A claim made on a copy a welcome had found nobody waiting for holds every reader until it is
// over, not only the first (B163).
func TestAClaimOfAQuietCopyHoldsEveryReader(t *testing.T) {
	taking, _ := claiming(t, nil)
	dispatch := taking.dispatch
	log := taking.ended(8, time.Second)
	owner := dispatched{agent: log.Agent, fence: log.Fence}
	dispatch.endLogIn(log.ID, owner, log.Generation, time.Minute)
	dispatch.quietLocked(logClaimKey{log.ID, log.Fence})

	dispatch.claimOwed(t.Context(), []OwedLog{log})

	look, err := dispatch.logs.Look(log.ID, log.Generation, uuid.Nil)
	require.NoError(t, err)
	require.True(t, look.Claimed)
}

// A claim whose time runs out while its question to the other servers is out ends with their
// answer, not before it (B163).
func TestAClaimsTimeDoesNotCutItsQuestionOff(t *testing.T) {
	source := newSlowSource("abcd")
	taking, _ := claiming(t, source)
	dispatch := taking.dispatch
	var expire func()
	dispatch.afterFunc = func(_ time.Duration, work func()) func() bool {
		expire = work
		return func() bool { return true }
	}
	disarm := func() (armed func()) {
		armed, expire = expire, nil
		return armed
	}
	log := taking.ended(8, time.Second)
	asked := make(chan struct{})
	go func() {
		defer close(asked)
		dispatch.claimOwed(t.Context(), []OwedLog{log})
	}()
	<-source.started

	disarm()()

	require.NotNil(t, dispatch.copyOf(log.ID))
	close(source.answer)
	<-asked
	require.EqualValues(t, 4, dispatch.copySize(log.ID))
	dispatch.mutex.Lock()
	dispatch.copies[log.ID].grewAt = time.Now().Add(-copySettling)
	dispatch.mutex.Unlock()
	require.NotNil(t, expire, "the answer arms the end anew")
	disarm()()
	require.Nil(t, dispatch.copyOf(log.ID))
}

// A merge does not leave a part out as complete while the claim made on a copy a welcome had
// quieted still asks (B163).
func TestAMergeWaitsForAQuietedPartsClaim(t *testing.T) {
	source := newSlowSource("abcdefgh")
	taking, _ := claiming(t, source)
	dispatch := taking.dispatch
	dispatch.mender.claim = dispatch.claimOwed
	dispatch.ledSince = time.Now().Add(-5 * time.Minute)
	log := taking.ended(8, 30*time.Minute)
	part := model.Run{
		ID: log.ID, AgentID: &log.Agent, State: model.RunStateFinished, FinishedAt: log.EndedAt, Verdict: model.VerdictRed,
		Stages:     model.Stages{LogBytes: log.Length},
		Assignment: &model.Assignment{ID: log.ID, Agent: log.Agent, Fence: log.Fence, State: model.AssignmentStateFinished, LogBytes: log.Length},
	}
	held := []model.HeldRun{{Run: log.ID, Fence: log.Fence, LogBytes: 8, Verdict: &model.AgentVerdict{}}}
	dispatch.askLackingLocked(taking.agent, held, map[uuid.UUID]*model.Run{log.ID: &part})
	asked := make(chan struct{})
	go func() {
		defer close(asked)
		dispatch.claimOwed(t.Context(), []OwedLog{log})
	}()
	<-source.started
	parts := PartsService{logs: dispatch.logs, logOwed: dispatch.OwesLog, mender: dispatch.mender}

	ready, late, err := parts.failedLogs(t.Context(), []model.Run{part}, false)
	close(source.answer)
	<-asked

	require.NoError(t, err)
	defer ready.close()
	defer late.close()
	require.Len(t, late, 1)
}

// An old log without a recorded length that has a file here is not asked for, also when its agent
// was given up (B163).
func TestAnOldLostLogWithAFileIsNotAskedFor(t *testing.T) {
	source := &onceAsked{data: "abcdefgh"}
	taking, _ := claiming(t, source)
	log := taking.ended(0, time.Hour)
	log.Length, log.Lost = nil, true
	file, err := taking.dispatch.logs.Create(log.ID)
	require.NoError(t, err)
	require.NoError(t, file.Close())

	taking.dispatch.claimOwed(t.Context(), []OwedLog{log})

	require.Zero(t, source.asked.Load())
}

// Age counts from now, not from the start of the leading period: a log long ended whose claim is
// forgotten is not asked for again (B163).
func TestALogForgottenLongAfterItsEndIsNotAskedForAgain(t *testing.T) {
	source := &onceAsked{data: "abcdefgh"}
	taking, _ := claiming(t, source)
	dispatch := taking.dispatch
	dispatch.ledSince = time.Now().Add(-2 * time.Hour)
	log := taking.ended(0, time.Hour)
	log.Length = nil
	file, err := dispatch.logs.Create(log.ID)
	require.NoError(t, err)
	require.NoError(t, file.Close())

	dispatch.claimOwed(t.Context(), []OwedLog{log})

	require.Zero(t, source.asked.Load())
}

// A unit the resume finds cancelled claims its log (B163).
func TestAResumeThatFindsAUnitCancelledClaimsItsLog(t *testing.T) {
	source := &onceAsked{data: "abcdefgh"}
	taking, _ := claiming(t, source)
	dispatch := taking.dispatch
	dispatch.hub.standbys = true
	log := taking.ended(0, time.Second)
	assignment := model.Assignment{ID: log.ID, Run: uuid.New(), Kind: model.AssignmentKindUnit, Agent: log.Agent, Fence: 2, State: model.AssignmentStateGivenUp, EndedAt: log.EndedAt, Outcome: model.Errored(summaryRunCancelled)}
	dispatch.readAssignment = func(context.Context, uuid.UUID) (*model.Assignment, error) { return &assignment, nil }
	held := dispatched{agent: log.Agent, fence: 2}
	dispatch.running[log.ID] = held
	active := assignment
	active.State = model.AssignmentStateAssigned
	active.EndedAt = nil
	dispatch.units[log.ID] = active
	dispatch.claimLog(log.ID, held, 2)
	taking.resume(t)
	require.Eventually(t, func() bool { return dispatch.copySize(log.ID) == 8 }, time.Second, 5*time.Millisecond)
}

// A pause with standbys forgets what was known of claimed logs, a standing claim too: the end read
// before it may be gone, and the real one claims the log. The old claim's end records nothing
// (B162, B163).
func TestAPauseForgetsWhatWasKnownOfClaimedLogs(t *testing.T) {
	source := &onceAsked{data: "abcdefgh"}
	taking, _ := claiming(t, source)
	dispatch := taking.dispatch
	var expire func()
	dispatch.afterFunc = func(_ time.Duration, work func()) func() bool {
		expire = work
		return func() bool { return true }
	}
	dispatch.hub.standbys = true
	log := taking.ended(16, time.Second)
	key := logClaimKey{log.ID, log.Fence}
	dispatch.claimOwed(t.Context(), []OwedLog{log})
	dispatch.reached[key] = 8

	dispatch.Pause(true)

	require.NotContains(t, dispatch.claims, key)
	require.NotContains(t, dispatch.reached, key)
	require.NotNil(t, dispatch.copyOf(log.ID), "the copy stays until its timer")
	dispatch.copies[log.ID].grewAt = time.Now().Add(-copySettling)
	expire()
	require.Nil(t, dispatch.copyOf(log.ID))
	require.NotContains(t, dispatch.claims, key, "nothing is recorded of an end that may be gone")
	dispatch.claimOwed(t.Context(), []OwedLog{log})
	require.EqualValues(t, 2, source.asked.Load())
}

// A claim the pause forgot records nothing either when the other servers answer late.
func TestAForgottenClaimsAnswerRecordsNothing(t *testing.T) {
	source := newSlowSource("abcd")
	taking, _ := claiming(t, source)
	dispatch := taking.dispatch
	dispatch.hub.standbys, dispatch.ledSince = true, time.Now().Add(-time.Minute)
	log := taking.ended(8, 2*time.Minute)
	owner := dispatched{agent: log.Agent, fence: log.Fence}
	dispatch.claimLog(log.ID, owner, log.Generation) // a copy that was there: the claim does not close it
	asked := make(chan struct{})
	go func() {
		defer close(asked)
		dispatch.claimOwed(t.Context(), []OwedLog{log})
	}()
	<-source.started

	dispatch.Pause(true)
	close(source.answer)
	<-asked

	require.NotContains(t, dispatch.claims, logClaimKey{log.ID, log.Fence})
}

// slowSource is another server that answers once it is let.
type slowSource struct {
	data            string
	started, answer chan struct{}
}

func newSlowSource(data string) *slowSource {
	return &slowSource{data: data, started: make(chan struct{}), answer: make(chan struct{})}
}

func (s *slowSource) LogBytes(ctx context.Context, _ uuid.UUID, _, from, length int64) ([]byte, error) {
	close(s.started)
	select {
	case <-s.answer:
		return []byte(s.data[from:min(from+length, int64(len(s.data)))]), nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// A claim's time may run out while its question still waits for room: the claim waits for the
// question as for a slow answer, and takes what it brings.
func TestAClaimsTimeRunsOutWhileItsQuestionWaitsForRoom(t *testing.T) {
	source := &onceAsked{data: "abcdefgh"}
	taking, _ := claiming(t, source)
	dispatch := taking.dispatch
	expired := make(chan func(), 2)
	dispatch.afterFunc = func(_ time.Duration, f func()) func() bool { expired <- f; return func() bool { return true } }
	log := taking.ended(8, time.Second)
	require.NoError(t, dispatch.mender.room.Acquire(t.Context(), logFetchRoom))
	claimed := make(chan struct{})
	go func() {
		defer close(claimed)
		dispatch.claimOwed(context.Background(), []OwedLog{log})
	}()

	(<-expired)()
	dispatch.mutex.Lock()
	require.NotNil(t, dispatch.copies[log.ID], "the claim went before its question")
	dispatch.mutex.Unlock()
	require.Zero(t, source.asked.Load())
	dispatch.mender.room.Release(logFetchRoom)
	<-claimed

	size, err := dispatch.logs.FileSize(log.ID, 1)
	require.NoError(t, err)
	require.EqualValues(t, 8, size)
}

type toldCopies []string

func (c *toldCopies) FilePut(name string, size int64) {
	*c = append(*c, fmt.Sprintf("%s %d", name, size))
}

// A log that is whole as its agent reports it finished is told to the copies before the verdict
// is written; a shorter one and a report under a former fence are not (B166).
func TestAWholeLogIsToldAsItsAgentFinishes(t *testing.T) {
	taking, _ := claiming(t, nil)
	dispatch := taking.dispatch
	var told toldCopies
	dispatch.mender.TellCopies(&told)
	dispatch.ctx = t.Context()
	log := taking.ended(8, time.Second)
	dispatch.running[log.ID] = dispatched{agent: log.Agent, fence: log.Fence}
	registered := verdictKey{run: log.ID, agent: log.Agent}
	dispatch.verdicts[registered] = &pendingVerdict{wake: make(chan struct{}, 1), stop: make(chan struct{})}
	finish := func(fence int64) {
		dispatch.report(log.Agent, 0, protocol.Finished{Assignment: log.ID, Fence: fence, LogBytes: 8}, nil)
	}
	send := func(offset int64, data string) {
		require.NoError(t, dispatch.ReceivedLog(log.Agent, 0, protocol.EncodeLog(protocol.LogBytes{Assignment: log.ID, Fence: log.Fence, Offset: offset, Data: []byte(data)})))
	}

	send(0, "abcd")
	finish(log.Fence)
	require.Empty(t, told, "shorter than the agent says")
	send(4, "efgh")
	finish(log.Fence + 1)
	require.Empty(t, told, "another fence's report")
	finish(log.Fence)

	require.Equal(t, toldCopies{runlog.Name(log.ID, 1) + " 8"}, told)
}
