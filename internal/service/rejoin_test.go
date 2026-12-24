package service_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
)

// rejoining is a leader with standbys under one run an agent holds.
type rejoining struct {
	application *testapplication.Application
	observer    *pgx.Conn
	resumes     gate
	key         string
	hello       protocol.Hello
	agent       *testapplication.FakeAgent
	assign      protocol.Assign
	run         uuid.UUID
}

func assignedUnderStandbys(t *testing.T) *rejoining {
	t.Helper()
	application, observer, resumes := pausedLeadingWith(t, testapplication.ExecutionOptions{OnAgents: true, AgentStandbys: true})
	_, key := application.IssueAgentKey(t, "agent-1")
	held := &rejoining{application: application, observer: observer, resumes: resumes, key: key, hello: testapplication.NewHello()}
	held.agent = application.DialAgent(t, testapplication.AgentDial{Key: key})
	held.agent.Hello(held.hello)
	held.agent.Capacity(1, 1, 0)
	_, commit := project(t, application)
	held.run = requestRef(t, application, commit)
	held.agent.Read(protocol.TypeAssign, &held.assign)
	return held
}

func (r *rejoining) begin(t *testing.T) {
	t.Helper()
	r.agent.Send(protocol.AssignmentEvent{Type: protocol.TypeAccepted, Assignment: r.run, Fence: r.assign.Fence, Sandbox: "ready", At: time.Now()})
	r.agent.SendLog(protocol.LogBytes{Assignment: r.run, Fence: r.assign.Fence, Data: []byte("hel")})
	require.Eventually(t, func() bool { return r.log() == "hel" }, 5*time.Second, 10*time.Millisecond)
}

func (r *rejoining) log() string {
	data, err := os.ReadFile(r.application.Execution.Logs.Path(r.run))
	if err != nil {
		return ""
	}
	return string(data)
}

func (r *rejoining) pause(t *testing.T) {
	t.Helper()
	terminateLockSession(t, r.observer, r.application.Leader)
	awaitLeaderState(t, r.application.Leader, leadership.StatePaused)
}

func (r *rejoining) write(t *testing.T, statement string) {
	t.Helper()
	_, err := r.observer.Exec(t.Context(), statement, r.run)
	require.NoError(t, err)
}

// resume has the leader confirmed anew and answers the code its agent's connection ends with,
// after requiring that no `settled` went ahead of it.
func (r *rejoining) resume(t *testing.T) {
	t.Helper()
	r.resumes <- struct{}{}
	for {
		frame, err := r.agent.Next(time.Minute)
		if err != nil {
			var closed *websocket.CloseError
			require.True(t, errors.As(err, &closed), "the connection ended with %v", err)
			require.Equal(t, protocol.CloseNotLeader, closed.Code)
			awaitLeaderState(t, r.application.Leader, leadership.StateLeading)
			return
		}
		require.NotContains(t, string(frame), protocol.TypeSettled)
	}
}

// rejoin dials anew as the same agent, saying what it holds.
func (r *rejoining) rejoin(t *testing.T, held ...string) protocol.Welcome {
	t.Helper()
	hello := r.hello
	hello.Holding = []json.RawMessage{}
	for _, entry := range held {
		hello.Holding = append(hello.Holding, json.RawMessage(entry))
	}
	r.agent = r.application.DialAgent(t, testapplication.AgentDial{Key: r.key})
	return r.agent.Hello(hello)
}

func (r *rejoining) holding(outcome string) string {
	entry := fmt.Sprintf(`{"assignment":%q,"fence":%d`, r.run, r.assign.Fence)
	if outcome != "" {
		entry += `,"outcome":{"verdict":"` + outcome + `","exitCode":0,"summary":""},"digest":"","logBytes":11,"stages":{}`
	}
	return entry + "}"
}

const (
	cancelRun  = `UPDATE runs SET state = 'cancelled', cancelled_at = now() WHERE id = $1`
	giveUpRun  = `UPDATE runs SET state = 'finished', verdict = 'errored', summary = 'the agent was lost', finished_at = now() WHERE id = $1`
	restoreRun = `UPDATE runs SET state = 'running', verdict = NULL, summary = '', finished_at = NULL, cancelled_at = NULL WHERE id = $1`
)

// meanwhile is what was written about a run during a pause, and whether the failover kept it.
type meanwhile struct {
	written string
	kept    bool
	ends    model.RunState
}

// Whatever an agent has of a run when a leader with standbys pauses, and whatever the failover
// keeps of what was written about it meanwhile: after the confirmed resume the agent joins anew and
// the record, confirmed now, decides. It holds the agent's outcome or the end it kept, and no run
// ends because its agent did not report (B162).
func TestAConfirmedResumeHasTheAgentSayWhatItHolds(t *testing.T) {
	t.Parallel()
	records := map[string]meanwhile{
		"nothing written":     {ends: model.RunStateFinished},
		"a cancellation lost": {written: cancelRun, ends: model.RunStateFinished},
		"a cancellation kept": {written: cancelRun, kept: true, ends: model.RunStateCancelled},
		"a give-up lost":      {written: giveUpRun, ends: model.RunStateFinished},
		"a give-up kept":      {written: giveUpRun, kept: true, ends: model.RunStateFinished},
	}
	for _, state := range []string{notBegun, running, unreported, reportedInPause} {
		for name, record := range records {
			t.Run(state+", "+name, func(t *testing.T) {
				t.Parallel()
				pauseOver(t, state, record)
			})
		}
	}
}

// What an agent has of its run as the leader pauses.
const (
	notBegun        = "not begun"
	running         = "running"
	unreported      = "finished and not reported"
	reportedInPause = "reported in the pause"
)

func pauseOver(t *testing.T, state string, record meanwhile) {
	t.Helper()
	held := assignedUnderStandbys(t)
	if state != notBegun {
		held.begin(t)
	}
	held.pause(t)
	outcome := ""
	if state == unreported || state == reportedInPause {
		outcome = "green"
	}
	if state == reportedInPause {
		held.send(t, 3)
		held.finish()
	}
	if record.written != "" {
		held.write(t, record.written)
		if !record.kept {
			held.write(t, restoreRun)
		}
	}
	held.resume(t)

	held.rejoin(t, held.holding(outcome))

	// An agent that reported an outcome is told nothing until the server has its log (B163).
	if !record.kept || outcome != "" {
		held.send(t, len(held.log()))
		if outcome == "" { // it runs on and ends
			held.finish()
		}
	}
	ended := awaitRun(t, held.application, held.run, func(run model.Run) bool { return run.State.Ended() })
	require.Equal(t, record.ends, ended.State)
	// What the agent is told to forget is the record's end, and nothing before it.
	var settled protocol.Settled
	held.agent.Read(protocol.TypeSettled, &settled)
	require.Equal(t, held.run, settled.Assignment)
	require.Equal(t, string(record.ends), settled.State)
	if !record.kept || outcome != "" {
		require.Equal(t, fullLog, held.log(), "no gap and no piece twice")
	}
	switch {
	case !record.kept:
		require.Equal(t, model.VerdictGreen, ended.Verdict, ended.Summary)
	case record.written == giveUpRun:
		require.Equal(t, "the agent was lost", ended.Summary)
	}
}

const fullLog = "hello world"

// send sends the log from offset to its end.
func (r *rejoining) send(t *testing.T, offset int) {
	t.Helper()
	r.agent.SendLog(protocol.LogBytes{Assignment: r.run, Fence: r.assign.Fence, Offset: int64(offset), Data: []byte(fullLog[offset:])})
}

func (r *rejoining) finish() {
	r.agent.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: r.run, Fence: r.assign.Fence, Outcome: protocol.Outcome{Verdict: "green", ExitCode: new(int)}, LogBytes: int64(len(fullLog)), Stages: json.RawMessage("{}")})
}
