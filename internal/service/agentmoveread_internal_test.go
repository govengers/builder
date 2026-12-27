package service

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// A run moves off its agent (agentmove.go) while a read of the record from before the move is
// under way: it still shows the run held, and what it registers must not take the move back, or
// the dispatch holds a run the record has queued and gives it to no agent.

// moving is a dispatch whose agent holds a command run that the record moves back to the queue
// within the next read of the agent's runs. announced says whether the run's announcement is taken
// at once, within that read, or left to the caller.
func moving(t *testing.T, announced bool) (fixture *given, queued model.Run, read func()) {
	t.Helper()
	fixture = newGiven(t)
	fixture.id, fixture.command = uuid.New(), true
	dispatch := fixture.dispatch
	dispatch.holding = true // nothing is written: the run is looked for where it waits
	held := fixture.commandRun(1)
	held.Assignment.State = model.AssignmentStateAssigned
	queued, err := held.MoveOff(model.Moved{Agent: fixture.agent.key, Reason: "it failed"}, held.Fence())
	require.NoError(t, err)
	fixture.running = []model.Run{held}
	dispatch.mutex.Lock()
	require.True(t, dispatch.registerRun(held, fixture.agent.key))
	dispatch.mutex.Unlock()
	dispatch.announcingWithin = context.WithTimeout
	dispatch.announceQueued = func(context.Context, uuid.UUID) error {
		if announced {
			dispatch.Offer(queued, time.Now())
		}
		return nil
	}
	moved := false
	read = func() {
		if moved {
			return
		}
		moved = true
		fixture.record(func() { fixture.running = []model.Run{queued} })
		dispatch.movedOff(context.Background(), queued, fixture.agent.key, held.Fence())
	}
	return fixture, queued, read
}

// waitsAnew says the dispatch holds nothing of the run and has it wait for an agent.
func (fixture *given) waitsAnew(t *testing.T) {
	t.Helper()
	fixture.dispatch.mutex.Lock()
	defer fixture.dispatch.mutex.Unlock()
	assert.NotContains(t, fixture.dispatch.running, fixture.id)
	assert.NotContains(t, fixture.dispatch.commands, fixture.id)
	assert.True(t, fixture.dispatch.queue.has(fixture.id), "it waits for an agent")
}

func TestARunMovedOffWhileAResumeReadsItWaitsAnew(t *testing.T) {
	t.Parallel()
	for name, announced := range map[string]bool{"announced during the read": true, "announced after the resume": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			fixture, queued, read := moving(t, announced)
			fixture.reading = read

			fixture.resume(t)
			if !announced {
				fixture.dispatch.Offer(queued, time.Now())
			}

			fixture.waitsAnew(t)
		})
	}
}

func TestARunMovedOffWhileAWelcomeReadsItWaitsAnew(t *testing.T) {
	t.Parallel()
	for name, announced := range map[string]bool{"announced during the read": true, "announced after the welcome": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			fixture, queued, read := moving(t, announced)
			dispatch, held := fixture.dispatch, fixture.running[0]
			dispatch.runningOf = func(context.Context, uuid.UUID) ([]model.Run, error) {
				read()
				return []model.Run{held}, nil
			}
			dispatch.heldUnitsOf = func(context.Context, uuid.UUID) ([]model.Assignment, error) { return nil, nil }

			welcome, err := dispatch.Connected(context.Background(), fixture.agent.key, 2,
				model.AgentConnection{Session: fixture.agent.session, Capacity: 1}, &recordingConnection{})
			require.NoError(t, err)
			if !announced {
				dispatch.Offer(queued, time.Now())
			}

			assert.Empty(t, welcome.Assignments)
			fixture.waitsAnew(t)
		})
	}
}

// Without standbys a welcome that read the run before a resume takes nothing: the move committed
// meanwhile, its answer lost, is in no mark of the dispatch, and the resume has read it.
func TestAWelcomeAResumeOvertookTakesNothing(t *testing.T) {
	t.Parallel()
	for name, settingAside := range map[string]bool{"decided before the resume sets aside": true, "decided after the resume": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			fixture, queued, _ := moving(t, false)
			dispatch, held := fixture.dispatch, fixture.running[0]
			read, decided, resumed := make(chan struct{}), make(chan struct{}), make(chan struct{})
			if settingAside {
				fixture.reading = func() {
					close(read)
					<-decided
				}
			}
			dispatch.readRun = func(context.Context, uuid.UUID) (*model.Run, error) { return &queued, nil }
			resume := func() {
				defer close(resumed)
				fixture.resume(t)
			}
			dispatch.runningOf = func(context.Context, uuid.UUID) ([]model.Run, error) {
				fixture.record(func() { fixture.running = nil }) // the move committed
				if settingAside {
					go resume()
					<-read // the resume has begun its period and read, and set nothing aside yet
				} else {
					resume()
				}
				return []model.Run{held}, nil
			}
			dispatch.heldUnitsOf = func(context.Context, uuid.UUID) ([]model.Assignment, error) { return nil, nil }

			_, err := dispatch.Connected(context.Background(), fixture.agent.key, 2,
				model.AgentConnection{Session: uuid.New(), Capacity: 1}, &recordingConnection{})
			close(decided)
			<-resumed
			dispatch.Offer(queued, time.Now())

			assert.ErrorIs(t, err, errNotConfirmed)
			fixture.waitsAnew(t)
		})
	}
}
