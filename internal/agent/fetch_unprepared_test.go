package agent_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent"
	"github.com/govengers/builder/internal/agent/hostshare"
	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

// A fetch of the run's objects that failed on the host names its step; one the server or the
// repository failed, or the execution's stop, names none.
func TestAFetchThatFailsOnTheHostNamesItsStep(t *testing.T) {
	t.Parallel()
	for name, test := range map[string]struct {
		failure error
		stopped bool
		want    *model.Unprepared
	}{
		"a full disk":     {failure: errors.New("git index-pack: write error: no space left on device"), want: &model.Unprepared{Stage: model.PreparationFetch}},
		"out of its time": {failure: hostshare.ErrTimedOut, want: &model.Unprepared{Stage: model.PreparationFetch, Timeout: true}},
		"no repository":   {failure: hostshare.ErrNoRepository},
		"a stop":          {failure: errors.New("killed"), stopped: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			objects := &objectsFailing{failures: []error{test.failure}}
			executions := agent.ExecutionsOf(agent.ExecutionsOptions{Objects: objects, Limits: protocol.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64}, ProbeImage: "example.com/agent:1"})
			running(t, executions.Background)
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			if test.stopped {
				stop()
			}
			execution := executions.Execute(ctx, protocol.Assign{Assignment: uuid.New(), Fence: 1, Project: uuid.New(), Commit: "0123456789abcdef0123456789abcdef01234567"}, func(time.Time) {})
			require.Equal(t, test.want, execution.Unprepared)
			require.False(t, execution.Prepared)
		})
	}
}
