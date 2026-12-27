package agent_test

import (
	"testing"

	wideevent "github.com/govengers/wide-event-logger"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent"
	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/agent/runs"
	"github.com/govengers/builder/internal/model"
)

func TestOnlyAnErrorNobodyAskedForFailsAnExecutionsEvent(t *testing.T) {
	t.Parallel()
	errored := protocol.Outcome{Verdict: string(model.VerdictErrored), Summary: "the agent stopped"}
	for name, ended := range map[string]struct {
		byCaller  bool
		execution runs.Execution
		outcome   string
		said      string
	}{
		"green":               {execution: runs.Execution{Outcome: protocol.Outcome{Verdict: string(model.VerdictGreen)}}, outcome: wideevent.OutcomeSuccess},
		"errored":             {execution: runs.Execution{Outcome: errored}, outcome: wideevent.OutcomeFailure, said: "error"},
		"cancelled or fenced": {byCaller: true, execution: runs.Execution{Outcome: errored}, outcome: wideevent.OutcomeSuccess, said: "ended_by_caller"},
		"a moved image":       {execution: runs.Execution{Outcome: errored, Stale: map[string]string{}}, outcome: wideevent.OutcomeSuccess, said: "stale"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			we := wideevent.Begin(nil, "agent.execution")
			agent.Conclude(we, ended.byCaller, ended.execution)
			fields := we.FieldsMap()
			require.Equal(t, ended.outcome, fields["outcome"])
			said, _ := fields["execution"].(map[string]any)
			require.Equal(t, ended.said == "error", fields["error"] != nil)
			require.Equal(t, ended.said == "ended_by_caller", said["ended_by_caller"] == true)
			require.Equal(t, ended.said == "stale", said["stale"] == true)
		})
	}
}
