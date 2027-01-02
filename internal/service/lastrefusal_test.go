package service_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
)

// looks are what a test does around the dispatch's reads of the record for work that goes last.
type looks struct{ before, after atomic.Pointer[func()] }

func (l *looks) options(options testapplication.ExecutionOptions) testapplication.ExecutionOptions {
	call := func(hook *atomic.Pointer[func()]) func() {
		return func() {
			if run := hook.Load(); run != nil {
				(*run)()
			}
		}
	}
	options.OnAgents = true
	// the run that comes and goes is one older than it holds anything back: it is not to expire
	options.WaitingDeadline = time.Hour
	options.Dispatched = func(dispatch *service.AgentDispatch) { dispatch.AroundLook(call(&l.before), call(&l.after)) }
	return options
}

// comingBetween has a run that waits for its source arrive between every look and the writes that
// follow it, until ended: a push requested, never made, which the record counts as on its way only
// while it is new. A look holds the mutex from before its read until the run is new again, and ended
// takes it too: else a look under way could make the run new after ended made it old, and it would
// hold the last work back for its whole ten minutes.
func (l *looks) comingBetween(t *testing.T, application *testapplication.Application) (ended func()) {
	t.Helper()
	requested, err := application.Client(t, testapplication.AdminKey).
		RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	age := func(created string) func() {
		return func() {
			// a failure shows as the test's: the run then holds nothing back, or for good
			ctx, cancel := context.WithTimeout(context.Background(), testapplication.AwaitDeadline)
			defer cancel()
			_, _ = application.Pool.Exec(ctx, "UPDATE runs SET created_at = "+created+" WHERE id = $1", requested.ID)
		}
	}
	old, now := age("now() - interval '11 minutes'"), age("now()")
	old()
	var look sync.Mutex
	over := false
	before := func() {
		look.Lock()
		if !over {
			old()
		}
	}
	after := func() {
		defer look.Unlock()
		if !over {
			now()
		}
	}
	l.before.Store(&before)
	l.after.Store(&after)
	return func() {
		look.Lock()
		defer look.Unlock()
		over = true
		old()
		require.Equal(t, model.RunStateWaiting, awaitRun(t, application, requested.ID, func(model.Run) bool { return true }).State,
			"it was there all along")
	}
}

// Work that arrives between a look and the assignment of a run that goes last is seen by the
// assignment's own transaction: the run stays queued, and starts once a look and its write find
// nothing.
func TestWorkArrivingAfterTheLookRefusesTheRun(t *testing.T) {
	t.Parallel()
	looks := &looks{}
	application := testapplication.NewWithExecution(t, postgres, looks.options(testapplication.ExecutionOptions{}))
	_, commit := project(t, application)
	agent := agentWithSlots(t, application, "agent-1", 1)
	ended := looks.comingBetween(t, application)

	last := requestLast(t, application, "builder", commit)

	requireHeldBack(t, application, last)
	ended()
	agent.assigned(t, last)
}
