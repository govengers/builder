//go:build e2e

package e2e

import (
	"encoding/json"
	"io/fs"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/units"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// The leader's machine is gone for good: the server is killed, its data directory moved away and
// the agent cut off, so that nobody can say a log again. What had ended has its log whole at the
// next leader, byte for byte.

// copiedLogs is by when a standby has every log of what has ended.
const copiedLogs = 30 * time.Second

func TestTakeoverKeepsAnEndedRunsLogOfAGoneLeader(t *testing.T) {
	t.Parallel()
	installed := startInstallation(t, recipe("done", 60, "echo", "done"))
	run := installed.finish(t).id

	installed.requireLogsOutliveTheLeader(t, runLog(run))
}

func TestTakeoverKeepsASplitRunsLogOfAGoneLeader(t *testing.T) {
	t.Parallel()
	installed := startInstallation(t, api.Recipe{
		Name: "split", Kind: api.RecipeKindCheck, TimeoutSeconds: 60,
		Parts: []api.RecipePart{{Name: "one", Command: []string{"echo", "one"}}, {Name: "two", Command: []string{"echo", "two"}}},
	})
	run := installed.front.submit(t, installed.admin, "split").ID
	log, ended := installed.follow(t, run.String(), "").ended(t)
	installed.requireVerdict(t, run.String(), ended, log, 0)
	parts, err := installed.admin.GetRunParts(t.Context(), apiclient.RunPartsParameters{ID: run})
	require.NoError(t, err)
	require.Len(t, parts.Items, 2)
	logs := []logAt{runLog(run.String())}
	for _, part := range parts.Items {
		logs = append(logs, runLog(part.ID.String()))
	}

	installed.requireLogsOutliveTheLeader(t, logs...)
}

// A cancelled run's log ends where the cancel cut its command off, with no verdict of an agent's.
func TestTakeoverKeepsACancelledRunsLogOfAGoneLeader(t *testing.T) {
	t.Parallel()
	command := held(t, 0)
	command.quiet = true
	installed := startInstallation(t, command.recipe("count"))
	run := installed.front.submit(t, installed.admin, "count").ID
	followed := installed.follow(t, run.String(), heldMarker)
	followed.awaitMarker(t)
	_, err := installed.admin.CancelRun(t.Context(), apiclient.CancelRunParameters{ID: run}, nil)
	require.NoError(t, err)
	_, ended := followed.ended(t)
	require.Equal(t, "cancelled", ended.State)

	// A cancelled run records no log length, so the next leader serves the end of its log only at the
	// claim's deadline: logCompletion after the cancel, and takeoverLogWait after it began to lead at
	// the earliest (TestAClaimStandsUntilItsDeadline holds both). The cancel is put back, so the case
	// waits for the second.
	_, err = connect(t, installed.database).Exec(t.Context(),
		"UPDATE runs SET cancelled_at = cancelled_at - interval '50 seconds' WHERE id = $1", run)
	require.NoError(t, err)

	installed.requireLogsOutliveTheLeader(t, runLog(run.String()))
	// From the next leader's word that it leads, not from the kill: a slow takeover must not count as
	// the wait. A second short of takeoverLogWait, since the server writes that event beside its
	// reconciliation, which is what starts the wait.
	led := installed.standby.events.readAt(t, leads)
	require.GreaterOrEqual(t, time.Since(led), 14*time.Second, "the next leader waits takeoverLogWait for the log's end")
}

// A units run has three kinds of log: the run's, which the leader writes, the build's and every
// unit's.
func TestTakeoverKeepsAUnitsRunsLogsOfAGoneLeader(t *testing.T) {
	t.Parallel()
	leader, standby := startStandbys(t)
	admin := leader.client(t, adminKey)
	project := createUnitsProject(t, leader)
	agent := dialUnitAgent(t, leader, project, "agent-1")
	agent.Capacity(1, 1, 0)
	requested, err := admin.RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "units"}, nil)
	require.NoError(t, err)
	pushUnitsModule(t, leader, requested)
	build := agent.assigned(t)
	agent.say(build, "built\n")
	agent.build(t, build)
	seen := build.Seq
	for range build.Build.Plan.Candidates {
		agent.Capacity(1, 1, seen)
		assign := agent.assigned(t)
		seen = assign.Seq
		agent.say(assign, "ran "+assign.Unit.Directory+"\n")
		agent.run(t, assign, units.OutcomeGreen)
	}
	_, frame := leader.follow(t, requested.ID.String())
	require.Equal(t, "finished", frame.State)

	run := requested.ID.String()
	logs := []logAt{runLog(run), {run: run, route: "build-log"}}
	for _, unit := range []string{".", "a", "b"} {
		logs = append(logs, logAt{run: run, route: "unit-log", query: url.Values{"unit": {unit}}})
	}
	requireLogsOutlive(t, leader, standby, standby, logs...)
}

// say sends the assignment's log, which is all it wrote.
func (a unitAgent) say(assign protocol.Assign, text string) {
	a.said[assign.Assignment] = int64(len(text))
	a.SendLog(protocol.LogBytes{Assignment: assign.Assignment, Fence: assign.Fence, Data: []byte(text)})
}

// logAt is one of a run's logs: the route below the run that serves it.
type logAt struct {
	run, route string
	query      url.Values
}

func runLog(run string) logAt { return logAt{run: run, route: "log"} }

// read answers the log as the server serves it, from its start to its end frame. A unit's and a
// build's stream says which log it serves in a text frame before the first byte.
func (l logAt) read(t *testing.T, server *builder) string {
	t.Helper()
	query := url.Values{"offset": {"0"}}
	maps.Copy(query, l.query)
	stream := server.openStream(t, "/api/v1/runs/"+uuid.MustParse(l.run).String()+"/"+l.route+"?"+query.Encode())
	for {
		kind, data := stream.read(t)
		if kind == websocket.BinaryMessage {
			stream.log.Write(data)
			continue
		}
		var frame end
		require.NoError(t, json.Unmarshal(data, &frame))
		if frame.Type == "end" {
			return stream.log.String()
		}
	}
}

// requireLogsOutliveTheLeader loses the agent and the leader's machine and reads the logs at the
// next leader.
func (i *installation) requireLogsOutliveTheLeader(t *testing.T, logs ...logAt) {
	t.Helper()
	i.standby.awaitCopies(t)
	i.agentLink.cut.Store(true)
	requireLogsOutlive(t, i.leader, i.standby, i.front, logs...)
}

// requireLogsOutlive holds the logs the leader serves against those the next leader serves at
// reached, once the standby has a copy of every log file and the leader's machine is gone.
func requireLogsOutlive(t *testing.T, leader, standby, reached *builder, logs ...logAt) {
	t.Helper()
	served := make([]string, len(logs))
	for index, log := range logs {
		served[index] = log.read(t, leader)
		require.NotEmpty(t, served[index], "the %s of %s", log.route, log.run)
	}
	var missing []string
	require.Eventuallyf(t, func() bool {
		missing = logsMissing(leader.data, standby.data)
		return len(missing) == 0
	}, copiedLogs, 100*time.Millisecond, "the standby has a copy of every log, not yet of %s", &missing)

	require.NoError(t, leader.process.Process.Kill())
	<-leader.exited
	*leader.exit = nil // killed on purpose
	require.NoError(t, os.Rename(leader.data, leader.data+".gone"))
	standby.events.await(t, lateTakeover, leads)
	// the event is out before the server says that it serves: until then reached has nobody to reach
	require.Eventually(t, func() bool { return ready(reached) }, takeover, 100*time.Millisecond, "the next leader serves")

	for index, log := range logs {
		require.Equal(t, served[index], log.read(t, reached), "the %s of %s %s", log.route, log.run, log.query)
	}
}

// logsMissing are the log files of the runs below the leader's directory that the standby's
// does not hold with the same bytes. A directory that cannot be read counts as one.
func logsMissing(leader, standby string) []string {
	missing := map[string]bool{}
	err := filepath.WalkDir(filepath.Join(leader, "runs"), func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() || entry.Name() != "log" {
			return err
		}
		name := strings.TrimPrefix(path, leader)
		held, err := os.ReadFile(path) //nolint:gosec // G304: a file of this test's server
		if err != nil {
			return err
		}
		copied, err := os.ReadFile(standby + name) //nolint:gosec // G304: a file of this test's server
		if err != nil || string(copied) != string(held) {
			missing[name] = true
		}
		return nil
	})
	if err != nil {
		missing[err.Error()] = true
	}
	return slices.Sorted(maps.Keys(missing))
}
