package service

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/stretchr/testify/assert"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

// A report of another fence and then the agent's own: the record refuses the first, and the
// second arrives while the server still finds out why. It is written all the same; a repeat of
// the same report is not written again.
func TestAReportThatArrivesWhileARefusalIsHandledIsWritten(t *testing.T) {
	t.Parallel()
	for _, unit := range []bool{false, true} {
		for _, repeated := range []bool{false, true} {
			name := map[bool]string{false: "a run", true: "a unit"}[unit] + map[bool]string{false: ", another report", true: ", the same report again"}[repeated]
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				dispatch, agent := newDispatchOf(t, &recordingConnection{})
				dispatch.ctx, dispatch.hub = t.Context(), hubHolding(agent)
				dispatch.hub.current = map[uuid.UUID]*agentLink{agent.key: {generation: 1}}
				dispatch.emitter = wideevent.EmitterFunc(func(*wideevent.Event) {})
				// only the report's own wake ends the wait before the next attempt
				dispatch.verdictBackoff = func(int) time.Duration { return time.Hour }
				run := uuid.New()
				first := protocol.Finished{Assignment: run, Fence: 2, Outcome: protocol.Outcome{Verdict: "green"}}
				second := first
				if !repeated {
					second.Fence = 1
				}
				var written []int64
				reads := 0
				// the read a refusal is followed by is held until the second report is in
				read := func() {
					if reads++; reads == 1 {
						dispatch.report(agent.key, 1, second, nil)
					}
				}
				write := func(fence int64) error {
					written = append(written, fence)
					return model.ErrConflict
				}
				dispatch.finishOnAgent = func(_ context.Context, _ uuid.UUID, verdict model.AgentVerdict) (*model.Run, error) {
					return nil, write(verdict.Fence)
				}
				dispatch.readRun = func(context.Context, uuid.UUID) (*model.Run, error) {
					read()
					return &model.Run{ID: run, State: model.RunStateRunning, AgentID: &agent.key, Assignment: &model.Assignment{Agent: agent.key, Fence: 1}}, nil
				}
				if unit {
					held := model.Assignment{ID: run, Kind: model.AssignmentKindUnit, Agent: agent.key, Fence: 1, State: model.AssignmentStateAssigned}
					dispatch.units[run] = held
					dispatch.finishUnit = func(_ context.Context, _ uuid.UUID, verdict model.AgentVerdict, _ func(context.Context, model.Assignment) error) (*model.Assignment, error) {
						return nil, write(verdict.Fence)
					}
					dispatch.readAssignment = func(context.Context, uuid.UUID) (*model.Assignment, error) {
						read()
						return &held, nil
					}
				}
				registered := verdictKey{run: run, agent: agent.key}
				verdict := &pendingVerdict{key: agent.key, generation: 1, finished: first, wake: make(chan struct{}, 1), stop: make(chan struct{})}
				dispatch.verdicts[registered] = verdict

				dispatch.finish(t.Context(), registered, verdict)

				expected := []int64{first.Fence, second.Fence}
				if repeated {
					expected = expected[:1]
				}
				assert.Equal(t, expected, written)
				assert.Empty(t, dispatch.verdicts)
			})
		}
	}
}
