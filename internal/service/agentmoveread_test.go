package service_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
)

// An agent reconnects while the move of its run off it is being written: the welcome reads the run
// as held, the move lands, and the run's announcement arrives after the welcome. The second agent
// gets the run. The real agent holds its finished until it is settled: its hello names the pair
// with that outcome and it sends the finished again, either of which alone takes a run held again
// off it. An agent that holds nothing of the run tells the server neither.
func TestAReconnectWhileARunMovesOffLosesNothing(t *testing.T) {
	t.Parallel()
	for name, agent := range map[string]struct{ holds, resends bool }{
		"the agent holds its finished and sends it again": {holds: true, resends: true},
		"the agent holds its finished, the hello alone":   {holds: true},
		"the agent holds nothing of the run":              {},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
				OnAgents: true, RecordAttemptTimeout: time.Minute,
			})
			first, second, assign := twoAgents(t, application)
			report := unprepared(assign, model.PreparationContainer, "the sandbox could not be prepared")
			read, moved, welcomed := make(chan struct{}), make(chan struct{}), make(chan struct{})
			await := func(signal chan struct{}, what string) {
				select {
				case <-signal:
				case <-time.After(30 * time.Second):
					t.Error(what + " never came")
				}
			}
			application.Execution.Dispatcher.AfterNextRunningRead(func() {
				close(read)
				await(moved, "the move")
			})
			application.Execution.Dispatcher.BeforeNextMovedAnnouncement(func() {
				close(moved)
				await(welcomed, "the welcome")
			})

			lock, err := application.Pool.Begin(t.Context())
			require.NoError(t, err)
			defer func() { _ = lock.Rollback(t.Context()) }()
			_, err = lock.Exec(t.Context(), "SELECT id FROM runs WHERE id = $1 FOR NO KEY UPDATE", assign.Assignment)
			require.NoError(t, err)
			first.Send(report)
			require.Eventually(t, func() bool {
				var waiting bool
				err := application.Pool.QueryRow(t.Context(),
					"SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock')").Scan(&waiting)
				return err == nil && waiting
			}, 30*time.Second, 10*time.Millisecond, "the move waits for the row")

			held, err := json.Marshal(protocol.Held{
				Assignment: report.Assignment, Fence: report.Fence, Outcome: &report.Outcome, Unprepared: report.Unprepared,
			})
			require.NoError(t, err)
			hello := first.hello
			if agent.holds {
				hello.Holding = []json.RawMessage{held}
			}
			again := application.DialAgent(t, testapplication.AgentDial{Key: first.keyOf})
			again.Send(hello)
			await(read, "the welcome's read")
			require.NoError(t, lock.Commit(t.Context()))
			var welcome protocol.Welcome
			again.Read(protocol.TypeWelcome, &welcome)
			if agent.resends {
				again.Send(report)
			}
			close(welcomed)
			second.Capacity(1, 1, 0)

			var next protocol.Assign
			second.Read(protocol.TypeAssign, &next)
			require.Equal(t, assign.Assignment, next.Assignment)
			require.Greater(t, next.Fence, assign.Fence)
		})
	}
}
