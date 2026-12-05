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
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent"
	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/agent/relay"
	"github.com/govengers/builder/internal/agent/runs"
	"github.com/govengers/builder/internal/agent/socket"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/runlog"
	"github.com/govengers/builder/internal/testapplication"
)

// loggingRuns is an Executor whose executions write output into the run's log as the executor
// does, through the Logs the relay follows, and end green.
type loggingRuns struct {
	logs   *runlog.Logs
	output []byte
}

func (l loggingRuns) Execute(_ context.Context, assign protocol.Assign, started func(at time.Time)) runs.Execution {
	started(time.Now())
	writer, err := l.logs.Create(assign.Run)
	if err != nil {
		panic(err)
	}
	for written := 0; written < len(l.output); written += 32 << 10 { // the runner's output in frames
		_, _ = writer.Write(l.output[written:min(written+32<<10, len(l.output))])
	}
	if err := writer.CloseDurably(); err != nil {
		panic(err)
	}
	l.logs.End(assign.Run)
	exit := 0
	return runs.Execution{
		Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit}, Digest: "sha256:" + string(make64('a')), LogBytes: writer.Size(),
		Stages: json.RawMessage(`{}`),
		Release: func(context.Context) (runs.Release, error) {
			return runs.Release{Sandbox: "sandbox-" + assign.Run.String()}, nil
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
	logs, err := runlog.New(&runlog.Options{DataDirectory: filepath.Join(t.TempDir(), "agent")})
	require.NoError(t, err)
	runtimeSocket, _ := runtimeAnswering(t)
	host, err := agent.NewHost(&agent.HostOptions{
		ServerURL: application.Server.URL, Key: key, DockerSocket: runtimeSocket, Runs: 2,
		Limits: protocol.Limits{CPUs: 2, Memory: 1 << 30, Processes: 512}, Version: "test", Emitter: newEvents().emitter(),
		Registerer: telemetry.NewRegistry(), Namespace: "builder", Executions: fakeExecutionsOf(loggingRuns{logs: logs, output: output}, nil),
		Store:  newMemoryStore(),
		Rhythm: socket.Rhythm{PingInterval: 200 * time.Millisecond, IdleTimeout: time.Second, BackoffFirst: 50 * time.Millisecond, BackoffCap: 400 * time.Millisecond},
		Relay: func(sender *socket.Socket) agent.Relay {
			var through relay.Sender = sender
			if drop {
				through = &droppingSender{Socket: sender}
			}
			built, err := relay.New(relay.Options{Logs: logs, Sender: through})
			require.NoError(t, err)
			return built
		},
	})
	require.NoError(t, err)
	ctx, stop := context.WithCancel(context.WithoutCancel(t.Context()))
	ended := make(chan error, 1)
	go func() { ended <- host.Start(ctx, agent.Identity{Instance: uuid.New(), Session: uuid.New()}) }()
	t.Cleanup(func() {
		stop()
		require.NoError(t, <-ended)
	})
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
