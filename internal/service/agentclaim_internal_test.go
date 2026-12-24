package service

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

// onceAsked is another server's copy of every log, which counts its questions.
type onceAsked struct {
	data  string
	asked atomic.Int32 // the logs of one claim are asked for at once
}

func (s *onceAsked) LogBytes(_ context.Context, _ uuid.UUID, _, from, length int64) ([]byte, error) {
	s.asked.Add(1)
	return []byte(s.data[from:min(from+length, int64(len(s.data)))]), nil
}

// claiming is a dispatch of a server with standbys whose leading period began now; delays are the
// bounds it armed.
func claiming(t *testing.T, source LogSource) (given, *[]time.Duration) {
	t.Helper()
	taking := newGiven(t)
	mender, err := NewLogMender(taking.dispatch.logs, source)
	require.NoError(t, err)
	delays := []time.Duration{}
	taking.dispatch.mender, taking.dispatch.ledSince = mender, time.Now()
	taking.dispatch.claims, taking.dispatch.reached, taking.dispatch.decided = map[logClaimKey]claimState{}, map[logClaimKey]int64{}, map[logClaimKey]time.Time{}
	taking.dispatch.afterFunc = func(delay time.Duration, _ func()) func() bool {
		delays = append(delays, delay)
		return func() bool { return true }
	}
	return *taking, &delays
}

func (g given) ended(length int64, ago time.Duration) OwedLog {
	at := time.Now().Add(-ago)
	return OwedLog{ID: uuid.New(), Agent: g.agent.key, Generation: 1, Fence: 1, Length: &length, EndedAt: &at}
}

// A short log is claimed until logCompletion after its end, and at least takeoverLogWait after the
// leader began.
func TestAClaimStandsUntilItsDeadline(t *testing.T) {
	t.Parallel()
	for name, check := range map[string]struct{ ago, above, atMost time.Duration }{
		"ended just now":   {ago: time.Second, above: 58 * time.Second, atMost: 59 * time.Second},
		"ended long ago":   {ago: time.Hour, above: 14 * time.Second, atMost: takeoverLogWait},
		"ended 55 seconds": {ago: 55 * time.Second, above: 14 * time.Second, atMost: takeoverLogWait},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			taking, delays := claiming(t, nil)

			taking.dispatch.claimOwed(t.Context(), []OwedLog{taking.ended(8, check.ago)})

			require.Len(t, *delays, 1)
			require.Greater(t, (*delays)[0], check.above)
			require.LessOrEqual(t, (*delays)[0], check.atMost)
		})
	}
}

// What another server has goes into the claim's copy, and the claim ends once the log is whole; a
// lost log is asked for once and let go.
func TestAClaimTakesWhatAnotherServerHas(t *testing.T) {
	t.Parallel()
	source := &onceAsked{data: "whole log"}
	taking, _ := claiming(t, source)
	whole := taking.ended(9, time.Second)
	lost := taking.ended(20, time.Second)
	lost.Lost = true

	taking.dispatch.claimOwed(t.Context(), []OwedLog{whole})
	taking.dispatch.claimOwed(t.Context(), []OwedLog{lost})

	require.Empty(t, taking.dispatch.copies)
	for _, log := range []OwedLog{whole, lost} {
		size, err := taking.dispatch.logs.FileSize(log.ID, 1)
		require.NoError(t, err)
		require.Equal(t, int64(9), size)
	}
	require.EqualValues(t, 2, source.asked.Load())
}

// A log without a recorded length has its claim once in a leading period, also one that ended
// under this leader; one that ended long before it and has a file here has none.
func TestALogWithoutALengthIsClaimedOnce(t *testing.T) {
	t.Parallel()
	source := &onceAsked{data: "tail"}
	taking, delays := claiming(t, source)
	former := taking.ended(0, time.Second)
	former.Length = nil
	later := taking.ended(0, -time.Second)
	later.Length = nil
	old := taking.ended(0, time.Hour)
	old.Length = nil
	file, err := taking.dispatch.logs.Create(old.ID)
	require.NoError(t, err)
	_, err = file.Write([]byte("he"))
	require.NoError(t, err)
	require.NoError(t, file.Close())

	taking.dispatch.claimOwed(t.Context(), []OwedLog{former, later, old})
	taking.dispatch.claimOwed(t.Context(), []OwedLog{former, later, old})

	require.Len(t, *delays, 2)
	require.EqualValues(t, 2, source.asked.Load())
}

// Only what is new keeps a claim past its bound: frames that add nothing do not.
func TestFramesThatAddNothingDoNotKeepAClaim(t *testing.T) {
	t.Parallel()
	taking, _ := claiming(t, nil)
	dispatch := taking.dispatch
	var expire func()
	dispatch.afterFunc = func(_ time.Duration, work func()) func() bool {
		expire = work
		return func() bool { return true }
	}
	log := taking.ended(8, time.Second)
	dispatch.claimOwed(t.Context(), []OwedLog{log})
	frame := protocol.EncodeLog(protocol.LogBytes{Assignment: log.ID, Fence: log.Fence, Data: []byte("ab")})
	require.NoError(t, dispatch.ReceivedLog(log.Agent, 0, frame))
	dispatch.copies[log.ID].grewAt = time.Now().Add(-copySettling)
	require.NoError(t, dispatch.ReceivedLog(log.Agent, 0, frame))

	expire()

	require.Empty(t, dispatch.copies)
}

// A claim is looked at by whoever waits for the log and made once: a merge asks the other servers
// once for a short part, also where their answer leaves it short.
func TestAMergeAsksOnceForAShortPart(t *testing.T) {
	t.Parallel()
	source := &onceAsked{data: "xy"}
	taking, _ := claiming(t, source)
	dispatch := taking.dispatch
	dispatch.ledSince = time.Now().Add(-time.Hour)
	dispatch.mender.claim = dispatch.claimOwed
	part := taking.ended(10, 30*time.Minute)
	parts := PartsService{logs: dispatch.logs, logOwed: dispatch.OwesLog, mender: dispatch.mender}

	logs, late, err := parts.failedLogs(t.Context(), []model.Run{{
		ID: part.ID, State: model.RunStateFinished, AgentID: &part.Agent, FinishedAt: part.EndedAt, Verdict: model.VerdictRed,
		Stages: model.Stages{LogBytes: part.Length},
	}}, false)

	require.NoError(t, err)
	defer func() { require.NoError(t, errors.Join(logs.close(), late.close())) }()
	require.Empty(t, late)
	require.EqualValues(t, 1, source.asked.Load())
}

// An agent that comes long after its run ended has its bytes taken, and nobody waits for them.
func TestALateHelloHoldsNoReader(t *testing.T) {
	t.Parallel()
	taking, _ := claiming(t, nil)
	dispatch := taking.dispatch
	dispatch.ledSince = time.Now().Add(-time.Hour)
	log := taking.ended(8, 30*time.Minute)
	run := &model.Run{
		ID: log.ID, AgentID: &log.Agent, State: model.RunStateFinished, FinishedAt: log.EndedAt,
		Assignment: &model.Assignment{Agent: log.Agent, Fence: log.Fence},
	}
	held := []model.HeldRun{{Run: log.ID, Fence: log.Fence, LogBytes: 8, Verdict: &model.AgentVerdict{}}}

	resends := dispatch.askLackingLocked(taking.agent, held, map[uuid.UUID]*model.Run{log.ID: run})
	require.Len(t, resends, 1)
	look, err := dispatch.logs.Look(log.ID, 1, uuid.Nil)
	require.NoError(t, err)
	require.False(t, look.Claimed, "before anybody claims")
	dispatch.claimOwed(t.Context(), []OwedLog{log})
	look, err = dispatch.logs.Look(log.ID, 1, uuid.Nil)
	require.NoError(t, err)
	require.False(t, look.Claimed)
	frame := protocol.EncodeLog(protocol.LogBytes{Assignment: log.ID, Fence: log.Fence, Data: []byte("abcd")})
	require.NoError(t, dispatch.ReceivedLog(log.Agent, 0, frame))
	size, err := dispatch.logs.FileSize(log.ID, 1)
	require.NoError(t, err)
	require.Equal(t, int64(4), size)
}
