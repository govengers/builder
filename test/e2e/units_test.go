//go:build e2e

package e2e

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/internal/units"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// unitsModule is the pushed tree's module; its packages are the root, a and b.
const unitsModule = "example.com/builder"

// unitsImage is the project's image, which the fake agents report to hold.
const unitsImage = "example.com/sandbox:1"

// lossBound bounds the wait for an assignment, a lost agent's unit among them.
const lossBound = time.Minute

// unitAgent is a fake agent that builds and runs units over the server's real routes.
type unitAgent struct {
	*testapplication.FakeAgent
	server, key, name string
	hello             protocol.Hello
	// said is how long the log of each assignment is that the agent has sent.
	said map[uuid.UUID]int64
}

// assigned waits for the agent's next assignment.
func (a unitAgent) assigned(t *testing.T) protocol.Assign {
	t.Helper()
	deadline := time.Now().Add(lossBound)
	for {
		data, err := a.Next(time.Until(deadline))
		require.NoError(t, err)
		kind, err := protocol.TypeOf(data)
		require.NoError(t, err, string(data))
		if kind == protocol.TypeAssign {
			var assign protocol.Assign
			require.NoError(t, protocol.DecodeFrame(data, &assign), string(data))
			return assign
		}
	}
}

// finish ends the assignment with its results, as an agent does (B123).
func (a unitAgent) finish(assign protocol.Assign, verdict string, exit int, results []byte, timedOut ...bool) {
	frame, reference, err := protocol.NewUnitResults(assign.Assignment, assign.Fence, results)
	if err != nil {
		panic(err) // the test's own results
	}
	a.Send(frame)
	a.Send(protocol.Finished{
		Type: protocol.TypeFinished, Assignment: assign.Assignment, Fence: assign.Fence,
		Outcome: protocol.Outcome{Verdict: verdict, ExitCode: &exit, TimedOut: slices.Contains(timedOut, true)}, UnitResults: &reference,
		LogBytes: a.said[assign.Assignment],
	})
	a.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: assign.Assignment, Fence: assign.Fence, Bytes: a.said[assign.Assignment]})
}

// transfer moves a test binary between the agent and the server for an assignment, which query
// names (B144), and answers the body.
func (a unitAgent) transfer(t *testing.T, method, sha string, query url.Values, content []byte) []byte {
	t.Helper()
	request, err := http.NewRequestWithContext(t.Context(), method, a.server+"/api/v1/agents/blobs/"+sha+"?"+query.Encode(), bytes.NewReader(content))
	require.NoError(t, err)
	request.SetBasicAuth("agent", a.key)
	response, err := http.DefaultClient.Do(request)
	require.NoError(t, err)
	body, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	require.Less(t, response.StatusCode, http.StatusMultipleChoices, string(body))
	return body
}

// build compiles the plan's packages: a stored binary each, and the report of them.
func (a unitAgent) build(t *testing.T, assign protocol.Assign) {
	t.Helper()
	require.Equal(t, protocol.KindBuild, assign.Kind)
	var report []units.ReportEntry
	var binaries []units.BuiltBinary
	for index, directory := range assign.Build.Plan.Candidates {
		content := []byte("test binary of " + directory)
		sum := sha256.Sum256(content)
		sha := hex.EncodeToString(sum[:])
		a.transfer(t, http.MethodPut, sha, url.Values{"assignment": {assign.Assignment.String()}, "name": {"binaries/" + units.BinaryName(index)}}, content)
		importPath := unitsModule
		if directory != "." {
			importPath += "/" + directory
		}
		report = append(report, units.ReportEntry{Directory: directory, ImportPath: importPath, State: units.StateCompiled, Tests: true, Binary: &index})
		binaries = append(binaries, units.BuiltBinary{Index: index, SHA256: sha, Bytes: int64(len(content))})
	}
	encodedReport, err := json.Marshal(report)
	require.NoError(t, err)
	results, err := units.EncodeBuildResults(units.BuildResults{Report: encodedReport, Binaries: binaries, Logs: []units.CompileLog{}})
	require.NoError(t, err)
	a.finish(assign, "green", 0, results)
}

// run fetches the unit's binary and ends the unit with outcome.
func (a unitAgent) run(t *testing.T, assign protocol.Assign, outcome units.Outcome, timedOut ...bool) {
	t.Helper()
	require.Equal(t, protocol.KindUnit, assign.Kind)
	content := a.transfer(t, http.MethodGet, assign.Unit.Binary.SHA256, url.Values{"assignment": {assign.Assignment.String()}}, nil)
	require.Equal(t, "test binary of "+assign.Unit.Directory, string(content))
	exit := 0
	if outcome == units.OutcomeRed {
		exit = 1
	}
	results, err := units.EncodeUnitRunResults(units.UnitRunResults{
		ExitStatus: exit, Evidence: units.Evidence{Outcome: outcome, Complete: true}, Notice: units.NotCachedNotice,
	})
	require.NoError(t, err)
	a.finish(assign, string(outcome), exit, results, timedOut...)
}

// forgotten loses the agent without waiting for its grace (B85): its connection ends, an admin
// declares it gone, and the same session's next hello gives up what it held, as lost.
func (a unitAgent) forgotten(t *testing.T, admin *apiclient.Client) {
	t.Helper()
	require.NoError(t, a.Connection.Close())
	listed, err := admin.GetAgents(t.Context())
	require.NoError(t, err)
	index := slices.IndexFunc(listed.Items, func(agent api.AgentItem) bool { return agent.Name == a.name })
	require.GreaterOrEqual(t, index, 0)
	forget := apiclient.ForgetAgentParameters{ID: listed.Items[index].ID}
	// refused while the server has not yet seen the connection end
	require.Eventually(t, func() bool {
		_, err := admin.ForgetAgent(t.Context(), forget, nil)
		return err == nil
	}, 20*time.Second, 50*time.Millisecond)
	again := testapplication.DialAgentAt(t, a.server, testapplication.AgentDial{Key: a.key})
	again.Hello(a.hello)
}

// dialUnitAgent makes a key for a fake agent of that name and dials the server with it: it has
// said hello and holds the project's image, without which the server waits its grace for one that
// does.
func dialUnitAgent(t *testing.T, server *builder, project uuid.UUID, name string) unitAgent {
	t.Helper()
	issued, err := server.client(t, adminKey).CreateKey(t.Context(), api.CreateKeyRequest{Name: name, Role: api.RoleAgent}, nil)
	require.NoError(t, err)
	agent := unitAgent{
		FakeAgent: testapplication.DialAgentAt(t, server.serverURL, testapplication.AgentDial{Key: issued.Key}),
		server:    server.serverURL, key: issued.Key, name: name, hello: testapplication.NewHello(),
		said: map[uuid.UUID]int64{},
	}
	agent.Hello(agent.hello)
	agent.Send(protocol.Pool{Type: protocol.TypePool, Projects: []protocol.PoolProject{{
		Project: project, Digests: map[string]string{unitsImage: "sha256:" + strings.Repeat("a", 64)},
	}}})
	return agent
}

// pushUnitsModule pushes the units module for the requested run: the root, a and b.
func pushUnitsModule(t *testing.T, server *builder, requested *api.RequestedRunItem) {
	t.Helper()
	caller := testapplication.NewCheckout(t)
	caller.Write("go.mod", "module "+unitsModule+"\n")
	caller.Write("main.go", "package main\n")
	caller.Write("a/a.go", "package a\n")
	caller.Write("b/b.go", "package b\n")
	output, err := caller.Push(server.serverURL+"/git/builder.git", requested.ID.String(), *requested.PushToken, caller.Snapshot()+":"+requested.RefName)
	require.NoError(t, err, output)
}

// A units run over two agents (B120, B123, B143): one builds, both run units, and one is lost
// with its unit, which the other runs. The run is judged by its units.
func TestAUnitsRunOutlivesALostAgent(t *testing.T) {
	t.Parallel()
	for name, ending := range map[string]struct {
		outcome  units.Outcome
		timedOut bool
		exit     int
	}{"green": {units.OutcomeGreen, false, 0}, "a red unit": {units.OutcomeRed, false, 1}, "a unit that timed out": {units.OutcomeRed, true, 6}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			unitsRunLosingAnAgent(t, ending.outcome, ending.timedOut, ending.exit)
		})
	}
}

// unitsRunLosingAnAgent runs the scenario with the first unit of the remaining agent ending with
// outcome, timed out or not, every other unit green; the CLI then exits with exit.
func unitsRunLosingAnAgent(t *testing.T, outcome units.Outcome, timedOut bool, exit int) {
	t.Helper()
	server := startWith(t, launch{
		database: maintained.Database(t), data: t.TempDir(), until: "startup.lead",
		without: []string{"EXECUTION"},
		// no floor under the free disk of the host that runs the suite
		environment: []string{"DOCKER_BINARY=/nonexistent/docker", "BLOB_DISK_FLOOR_GIBIBYTES=0"},
	})
	admin := server.client(t, adminKey)
	project := createUnitsProject(t, server)
	dial := func(name string) unitAgent { return dialUnitAgent(t, server, project, name) }
	builds, lost := dial("agent-1"), dial("agent-2")
	builds.Capacity(1, 1, 0)
	lost.Capacity(1, 0, 0)

	requested, err := admin.RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "units"}, nil)
	require.NoError(t, err)
	pushUnitsModule(t, server, requested)

	build := builds.assigned(t)
	lost.Capacity(1, 1, 0)
	builds.build(t, build)
	held := lost.assigned(t)
	require.Equal(t, protocol.KindUnit, held.Kind)
	builds.Capacity(1, 1, build.Seq)
	first := builds.assigned(t)
	lost.forgotten(t, admin)

	ran := []string{}
	for assign, ending := first, outcome; ; ending = units.OutcomeGreen {
		builds.run(t, assign, ending, timedOut && len(ran) == 0)
		ran = append(ran, assign.Unit.Directory)
		if len(ran) == len(build.Build.Plan.Candidates) {
			break
		}
		builds.Capacity(1, 1, assign.Seq)
		assign = builds.assigned(t)
	}
	require.ElementsMatch(t, []string{".", "a", "b"}, ran, "the lost agent's unit %s among them", held.Unit.Directory)
	log, frame := server.follow(t, requested.ID.String())
	require.Equal(t, "finished", frame.State)
	require.Equal(t, string(outcome), *frame.Verdict)
	code, _, _ := server.cli(t, t.TempDir(), "log", requested.ID.String())
	require.Equal(t, exit, code)
	// the run's log is the leader's index (B128): a line for every unit
	for _, unit := range []string{"", "/a", "/b"} {
		require.Regexp(t, `\[builder\] (ok|FAIL) `+regexp.QuoteMeta(unitsModule+unit)+" ", log)
	}
}

// With the server executing itself a units run is refused at its request (B80).
func TestAUnitsRunIsRefusedWhereTheServerExecutes(t *testing.T) {
	t.Parallel()
	server := start(t)
	admin := server.client(t, adminKey)
	createUnitsProject(t, server)
	_, err := admin.RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "units"}, nil)
	requireStatus(t, err, http.StatusBadRequest)
}

// createUnitsProject creates the project builder with the units recipe units and answers its id.
func createUnitsProject(t *testing.T, server *builder) uuid.UUID {
	t.Helper()
	created, err := server.client(t, adminKey).CreateProject(t.Context(), api.CreateProjectRequest{Name: "builder", Image: unitsImage, Recipes: []api.Recipe{{
		Name: "units", Kind: api.RecipeKindCheck, TimeoutSeconds: 60,
		Units: &api.RecipeUnits{Kind: api.UnitKindGo, Packages: []string{"./..."}},
	}}}, nil)
	require.NoError(t, err)
	return created.ID
}
