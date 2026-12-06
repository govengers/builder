package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// cacheWriterOf answers one key's attribute, or fails every read.
type cacheWriterOf struct {
	key    uuid.UUID
	writer bool
	err    error
}

func (c cacheWriterOf) CacheWriter(_ context.Context, key uuid.UUID) (bool, error) {
	if c.err != nil {
		return false, c.err
	}
	return key == c.key && c.writer, nil
}

// promote decides every condition of a settled's promote (B94, B95): each one alone, broken,
// promotes nothing, and a key that cannot be read promotes nothing (fail closed).
func TestEveryConditionOfAPromoteIsItsOwn(t *testing.T) {
	t.Parallel()
	agent, requester := uuid.New(), uuid.New()
	green := func() model.Run {
		return model.Run{
			ID: uuid.New(), State: model.RunStateFinished, Verdict: model.VerdictGreen, RequestedBy: requester, AgentID: &agent,
			Assignment: &model.Assignment{Agent: agent, Fence: 2, State: model.AssignmentStateFinished},
		}
	}
	dispatch := func(writers CacheWriters) *AgentDispatch {
		return &AgentDispatch{cacheWriters: writers, attemptTimeout: time.Second, emitter: wideevent.EmitterFunc(func(*wideevent.Event) {})}
	}
	writer := cacheWriterOf{key: requester, writer: true}
	require.True(t, dispatch(writer).promotes(t.Context(), green(), agent, 2), "every condition holds")

	other := uuid.New()
	for name, broken := range map[string]func(run *model.Run) (uuid.UUID, int64){
		"red":                           func(run *model.Run) (uuid.UUID, int64) { run.Verdict = model.VerdictRed; return agent, 2 },
		"errored":                       func(run *model.Run) (uuid.UUID, int64) { run.Verdict = model.VerdictErrored; return agent, 2 },
		"cancelled":                     func(run *model.Run) (uuid.UUID, int64) { run.State = model.RunStateCancelled; return agent, 2 },
		"still running":                 func(run *model.Run) (uuid.UUID, int64) { run.State = model.RunStateRunning; return agent, 2 },
		"answered":                      func(run *model.Run) (uuid.UUID, int64) { run.AnsweredFrom = new(uuid.New()); return agent, 2 },
		"an earlier fence":              func(*model.Run) (uuid.UUID, int64) { return agent, 1 },
		"a later fence":                 func(*model.Run) (uuid.UUID, int64) { return agent, 3 },
		"another agent's settled":       func(*model.Run) (uuid.UUID, int64) { return other, 2 },
		"the run of another agent":      func(run *model.Run) (uuid.UUID, int64) { run.AgentID = &other; return agent, 2 },
		"an assignment of another":      func(run *model.Run) (uuid.UUID, int64) { run.Assignment.Agent = other; return agent, 2 },
		"no assignment":                 func(run *model.Run) (uuid.UUID, int64) { run.Assignment = nil; return agent, 2 },
		"no agent":                      func(run *model.Run) (uuid.UUID, int64) { run.AgentID = nil; return agent, 2 },
		"requested by no key":           func(run *model.Run) (uuid.UUID, int64) { run.RequestedBy = uuid.Nil; return agent, 2 },
		"requested by a key not writer": func(run *model.Run) (uuid.UUID, int64) { run.RequestedBy = other; return agent, 2 },
	} {
		run := green()
		settledTo, fence := broken(&run)
		require.False(t, dispatch(writer).promotes(t.Context(), run, settledTo, fence), name)
	}
	require.False(t, dispatch(cacheWriterOf{key: requester, writer: false}).promotes(t.Context(), green(), agent, 2), "a key without the attribute")
	require.False(t, dispatch(cacheWriterOf{err: errors.New("the record does not answer")}).promotes(t.Context(), green(), agent, 2), "fail closed")
}
