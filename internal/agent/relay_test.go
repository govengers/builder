package agent_test

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/telemetry"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent"
	"github.com/govengers/builder/internal/agent/checkout"
	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/agent/relay"
	"github.com/govengers/builder/internal/agent/runs"
	"github.com/govengers/builder/internal/agent/socket"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/runlog"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/apiclient"
)

// loggingRuns is an Executor whose executions write output into the run's log as the executor
// does, through the Logs the relay follows, and end green.
type loggingRuns struct {
	logs     *runlog.Logs
	output   []byte
	executed chan<- uuid.UUID // told each run whose execution ended, if set
	// untilCancelled holds each execution until the leader settles its run (a cancel), then writes
	// the output: a cancelled run's tail, owed after its settled (B89).
	untilCancelled bool
	// relay is the host's relay once built, told of each pair's log as the executor tells it.
	relay *atomic.Pointer[relay.Relay]
}

func (l loggingRuns) Execute(ctx context.Context, assign protocol.Assign, started func(at time.Time)) runs.Execution {
	started(time.Now())
	if l.untilCancelled {
		<-ctx.Done()
	}
	writer, err := l.logs.Create(assign.Assignment)
	if err != nil {
		panic(err)
	}
	l.relay.Load().Opened(assign.Assignment, assign.Fence)
	for written := 0; written < len(l.output); written += 32 << 10 { // the runner's output in frames
		_, _ = writer.Write(l.output[written:min(written+32<<10, len(l.output))])
	}
	if err := writer.CloseDurably(); err != nil {
		panic(err)
	}
	l.logs.End(assign.Assignment)
	l.relay.Load().Ended(assign.Assignment, assign.Fence, writer.Size())
	if l.executed != nil {
		l.executed <- assign.Assignment
	}
	exit := 0
	return runs.Execution{
		Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit}, Digest: "sha256:" + string(make64('a')), LogBytes: writer.Size(),
		Stages: json.RawMessage(`{}`),
		Release: func(context.Context) (runs.Release, error) {
			return runs.Release{Sandbox: "sandbox-" + assign.Assignment.String()}, nil
		},
	}
}

// droppingSender loses one binary frame, the second, as a connection that dropped it would: the
// leader sees a gap and answers `resend` (B89).
type droppingSender struct {
	*socket.Socket
	sent atomic.Int32
}

func (d *droppingSender) SendBinary(generation int64, data []byte) error {
	if d.sent.Add(1) == 2 {
		return nil
	}
	return d.Socket.SendBinary(generation, data)
}

// hostWithRelay runs a Host whose runs write output, with the log relay on its socket.
func hostWithRelay(t *testing.T, application *testapplication.Application, key string, output []byte, drop bool) {
	t.Helper()
	stop, ended := startHostWithRelay(t, application, key, loggingRuns{output: output}, func(sender *socket.Socket) relay.Sender {
		if drop {
			return &droppingSender{Socket: sender}
		}
		return sender
	})
	t.Cleanup(func() {
		stop()
		require.NoError(t, <-ended)
	})
}

// startHostWithRelay starts a Host whose runs write output, with the log relay sending through
// what through makes of its socket; stop stops it and ended answers its Start.
func startHostWithRelay(
	t *testing.T, application *testapplication.Application, key string, runs loggingRuns, through func(*socket.Socket) relay.Sender,
) (stop func(), ended <-chan error) {
	t.Helper()
	stop, ended, _ = startHostRecorded(t, application, key, runs, through)
	return stop, ended
}

// startHostRecorded is startHostWithRelay, with the host's and the relay's wide events kept.
func startHostRecorded(
	t *testing.T, application *testapplication.Application, key string, runs loggingRuns, through func(*socket.Socket) relay.Sender,
) (stop func(), ended <-chan error, recorded *events) {
	t.Helper()
	logs, err := runlog.New(&runlog.Options{DataDirectory: filepath.Join(t.TempDir(), "agent")})
	require.NoError(t, err)
	built := &atomic.Pointer[relay.Relay]{}
	recorded = newEvents()
	runtimeSocket, _ := runtimeAnswering(t)
	host, err := agent.NewHost(&agent.HostOptions{
		Architecture:    architecture,
		WorkspaceBounds: &checkout.Bounds{},
		ServerURL:       application.Server.URL, Key: key, Runtime: dockerAt(runtimeSocket), Runs: 2,
		Limits: protocol.Limits{CPUs: 2, Memory: 1 << 30, Processes: 512}, Version: "test", Emitter: recorded.emitter(),
		Registerer: telemetry.NewRegistry(), Namespace: "builder", Executions: fakeExecutionsOf(loggingRuns{logs: logs, output: runs.output, executed: runs.executed, untilCancelled: runs.untilCancelled, relay: built}, nil),
		Store:  newMemoryStore(),
		Rhythm: socket.Rhythm{PingInterval: 200 * time.Millisecond, IdleTimeout: time.Second, BackoffFirst: 50 * time.Millisecond, BackoffCap: 400 * time.Millisecond},
		Relay: func(sender *socket.Socket) agent.Relay {
			copying, err := relay.New(relay.Options{Logs: logs, Sender: through(sender), Emitter: recorded.emitter()})
			require.NoError(t, err)
			built.Store(copying)
			return copying
		},
	})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	result := make(chan error, 1)
	go func() { result <- host.Start(ctx, agent.Identity{Instance: uuid.New(), Session: uuid.New()}) }()
	return cancel, result, recorded
}

// patterned is output whose every byte says where it is.
func patterned(size int) []byte {
	data := make([]byte, size)
	for index := range data {
		data[index] = byte('a' + index%26)
	}
	return data
}

// A run's output reaches the leader's log byte for byte through the relay, and the verdict is
// written once the leader's copy holds the length `finished` named (B89).
func TestARunsLogReachesTheLeaderByteForByte(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	commit := project(t, application)
	output := patterned(300 << 10)
	hostWithRelay(t, application, key, output, false)
	run := requestRef(t, application, commit)
	finished := awaitRun(t, application, run, func(run model.Run) bool { return run.State == model.RunStateFinished })
	require.Equal(t, model.VerdictGreen, finished.Verdict)
	copied, err := os.ReadFile(application.Execution.Logs.Path(run))
	require.NoError(t, err)
	require.True(t, bytes.Equal(output, copied), "the leader's log is the agent's, %d bytes against %d", len(copied), len(output))
}

// A frame lost on the way leaves a gap the leader answers with `resend`; the relay sends again
// from there and the log is whole (B89).
func TestALostFrameIsSentAgainOnTheLeadersResend(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	commit := project(t, application)
	output := patterned(300 << 10) // five frames of 64 KiB: the second is lost
	hostWithRelay(t, application, key, output, true)
	run := requestRef(t, application, commit)
	awaitRun(t, application, run, func(run model.Run) bool { return run.State == model.RunStateFinished })
	copied, err := os.ReadFile(application.Execution.Logs.Path(run))
	require.NoError(t, err)
	require.True(t, bytes.Equal(output, copied), "whole after the resend: %d bytes against %d", len(copied), len(output))
}

// A log past B71's bound reaches the leader as the agent cut it: the head, the cut line and the
// last mebibyte, the leader's copy equal to the agent's file (B71, B89).
func TestACutLogReachesTheLeaderAsCut(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	commit := project(t, application)
	output := patterned(17 << 20)
	hostWithRelay(t, application, key, output, false)
	run := requestRef(t, application, commit)
	awaitRun(t, application, run, func(run model.Run) bool { return run.State == model.RunStateFinished })
	copied, err := os.ReadFile(application.Execution.Logs.Path(run))
	require.NoError(t, err)
	require.Less(t, len(copied), len(output), "cut")
	require.True(t, bytes.HasPrefix(copied, output[:runlog.HeadBytes]), "the head whole")
	require.True(t, bytes.HasSuffix(copied, output[len(output)-runlog.TailBytes:]), "the last mebibyte whole")
	require.Contains(t, string(copied[runlog.HeadBytes:len(copied)-runlog.TailBytes]), "were cut here")
}

// gatedSocket holds the log's binary frames until its gate opens: a server slow to take them.
type gatedSocket struct {
	*socket.Socket
	gate <-chan struct{}
}

func (g gatedSocket) SendBinary(generation int64, data []byte) error {
	<-g.gate
	return g.Socket.SendBinary(generation, data)
}

// A stop while a cancelled run's tail is still on its way flushes it within the stop's bound, the
// socket still delivering: the leader's copy of the cancelled run completes (B86, B89). Nothing
// else waits for that tail: the run is settled, so the machine's stop does not.
func TestAStopMidCopyDeliversTheLog(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	commit := project(t, application)
	output := patterned(300 << 10)
	gate := make(chan struct{})
	executed := make(chan uuid.UUID, 1)
	stop, ended, recorded := startHostRecorded(t, application, key, loggingRuns{output: output, executed: executed, untilCancelled: true},
		func(sender *socket.Socket) relay.Sender { return gatedSocket{Socket: sender, gate: gate} })
	run := requestRef(t, application, commit)
	awaitRun(t, application, run, func(run model.Run) bool { return run.State == model.RunStateRunning })
	_, err := application.Client(t, testapplication.AdminKey).CancelRun(t.Context(), apiclient.CancelRunParameters{ID: run}, nil)
	require.NoError(t, err)
	require.Equal(t, run, <-executed, "settled: the execution ended and wrote its tail, still owed to the leader")
	stop()
	time.AfterFunc(time.Second, func() { close(gate) }) // the server takes frames again, after the stop's Flush began
	require.NoError(t, <-ended)
	if !assert.Eventually(t, func() bool {
		copied, err := os.ReadFile(application.Execution.Logs.Path(run))
		return err == nil && bytes.Equal(output, copied)
	}, liveness, 10*time.Millisecond, "the stop flushed the cancelled run's tail") {
		recorded.mutex.Lock()
		defer recorded.mutex.Unlock()
		for _, fields := range recorded.fields { // what the agent and its relay said, for the diagnosis
			t.Log(fields)
		}
	}
	recorded.mutex.Lock()
	defer recorded.mutex.Unlock()
	var closes []any
	for _, fields := range recorded.fields {
		if fields["name"] == "agent.stop" {
			closes = append(closes, fields["agent"].(map[string]any)["close"])
		}
	}
	require.Equal(t, []any{socket.StopAnswered}, closes, "the leader answered the stop's close: it read the tail first (B89)")
}
