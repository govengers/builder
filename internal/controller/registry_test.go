package controller_test

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/govengers/livewire"
	"github.com/govengers/livewire/client"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/govengers/builder/internal/agent/hostshare"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/internal/testdatabase"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// The controllers are tested through the router, the engine and the generated Go client
// (TST-012), on a database of each test's own.

var postgres = testdatabase.NewServer()

// maintained gives the databases a leading test application starts on (testdatabase.Maintained).
var maintained = testdatabase.Maintained(postgres)

func TestMain(m *testing.M) {
	// The test binary is also the fetch's supervisor of an agent's real store (B117 (6)).
	if len(os.Args) > 2 && os.Args[1] == "agent" && os.Args[2] == hostshare.SupervisorCommand {
		os.Exit(hostshare.Supervise(os.Args[3:], os.Stdin, os.Stderr))
	}
	gin.SetMode(gin.ReleaseMode)
	goleak.VerifyTestMain(postgres.Main(m))
}

const commitHash = "0123456789abcdef0123456789abcdef01234567"

func projectRequest(name string) api.CreateProjectRequest {
	return api.CreateProjectRequest{
		Name: name, Image: "ghcr.io/example/sandbox:1", OriginURL: new("https://example.com/" + name + ".git"), DefaultBranch: new("main"),
		Recipes: []api.Recipe{{Name: "check", Command: []string{"just", "check"}, TimeoutSeconds: 600, Kind: api.RecipeKindCheck}},
	}
}

// requireRefusal requires err to be the API's refusal with the status and answers the fields it
// names.
func requireRefusal(t *testing.T, err error, status int) map[string]string {
	t.Helper()
	var refusal *client.Error
	require.ErrorAs(t, err, &refusal)
	require.Equal(t, status, refusal.Status, refusal.Error())
	return refusal.Fields
}

func TestProjects(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	admin := application.Client(t, testapplication.AdminKey)
	_, memberKey := application.IssueKey(t, "member", model.RoleMember)
	member := application.Client(t, memberKey)
	ctx := t.Context()

	created, err := admin.CreateProject(ctx, projectRequest("builder"), nil)
	require.NoError(t, err)
	require.Equal(t, "builder", created.Name)
	require.Len(t, created.Recipes, 1)

	_, err = member.CreateProject(ctx, projectRequest("other"), nil)
	requireRefusal(t, err, http.StatusForbidden)
	_, err = admin.CreateProject(ctx, projectRequest("builder"), nil)
	requireRefusal(t, err, http.StatusConflict)
	invalid := projectRequest("a_b/c")
	invalid.Recipes[0].Kind = "slow"
	refusal := requireRefusal(t, func() error { _, err := admin.CreateProject(ctx, invalid, nil); return err }(), http.StatusBadRequest)
	require.Contains(t, refusal, "recipes[0].kind")
	overflowing := projectRequest("overflow")
	overflowing.Recipes[0].TimeoutSeconds = 36028797018963969 // times a second wraps to one second
	refusal = requireRefusal(t, func() error { _, err := admin.CreateProject(ctx, overflowing, nil); return err }(), http.StatusBadRequest)
	require.Contains(t, refusal, "recipes[0].timeoutSeconds")

	read, err := member.GetProjectsItem(ctx, apiclient.ProjectsItemParameters{Name: "builder"})
	require.NoError(t, err)
	require.Equal(t, created.ID, read.ID)
	page, err := member.GetProjects(ctx, apiclient.ProjectsListQuery{})
	require.NoError(t, err)
	require.Equal(t, 1, page.Total)
}

func TestUpdateProject(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	admin := application.Client(t, testapplication.AdminKey)
	ctx := t.Context()
	created, err := admin.CreateProject(ctx, projectRequest("builder"), nil)
	require.NoError(t, err)

	same, err := admin.UpdateProject(ctx, apiclient.UpdateProjectParameters{Name: "builder"}, api.UpdateProjectRequest{Image: new(created.Image)}, nil)
	require.NoError(t, err)
	require.Equal(t, created.UpdatedAt, same.UpdatedAt, "a change that changes nothing writes nothing (INT-003)")

	full := api.Recipe{Name: "full", Command: []string{"just", "check-all"}, TimeoutSeconds: 3600, Kind: api.RecipeKindFull}
	updated, err := admin.UpdateProject(ctx, apiclient.UpdateProjectParameters{Name: "builder"}, api.UpdateProjectRequest{
		ClearOriginURL: true, Recipes: []api.Recipe{full},
	}, nil)
	require.NoError(t, err)
	require.Nil(t, updated.OriginURL)
	require.Equal(t, []api.Recipe{full}, updated.Recipes)

	_, err = admin.UpdateProject(ctx, apiclient.UpdateProjectParameters{Name: "missing"}, api.UpdateProjectRequest{Image: new("x")}, nil)
	requireRefusal(t, err, http.StatusNotFound)
}

func TestFetchOriginAnswersItsRefusals(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres) // a server that fetches no origin
	admin := application.Client(t, testapplication.AdminKey)
	ctx := t.Context()
	_, err := admin.CreateProject(ctx, projectRequest("mirrored"), nil)
	require.NoError(t, err)
	pushed := projectRequest("pushed")
	pushed.OriginURL, pushed.DefaultBranch = nil, nil
	_, err = admin.CreateProject(ctx, pushed, nil)
	require.NoError(t, err)

	_, err = admin.FetchOrigin(ctx, apiclient.FetchOriginParameters{Name: "missing"}, nil)
	requireRefusal(t, err, http.StatusNotFound)
	_, err = admin.FetchOrigin(ctx, apiclient.FetchOriginParameters{Name: "pushed"}, nil)
	require.Contains(t, requireRefusal(t, err, http.StatusBadRequest), "name")
	_, err = admin.FetchOrigin(ctx, apiclient.FetchOriginParameters{Name: "mirrored"}, nil)
	requireRefusal(t, err, http.StatusConflict)
}

func TestAClientClearsAListWithAnEmptyOneAndLeavesItWithNone(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	admin := application.Client(t, testapplication.AdminKey)
	ctx := t.Context()
	request := projectRequest("builder")
	request.ProtectedBranches = []string{"main", "release/*"}
	_, err := admin.CreateProject(ctx, request, nil)
	require.NoError(t, err)
	parameters := apiclient.UpdateProjectParameters{Name: "builder"}

	kept, err := admin.UpdateProject(ctx, parameters, api.UpdateProjectRequest{Image: new("sandbox:2")}, nil)
	require.NoError(t, err)
	require.Equal(t, []string{"main", "release/*"}, kept.ProtectedBranches, "no list in the request: the list stays")

	cleared, err := admin.UpdateProject(ctx, parameters, api.UpdateProjectRequest{ProtectedBranches: &[]string{}}, nil)
	require.NoError(t, err)
	require.Empty(t, cleared.ProtectedBranches, "an empty list from Go clears it")

	emptied, err := admin.UpdateProject(ctx, parameters, api.UpdateProjectRequest{DefaultBranch: new("")}, nil)
	requireRefusal(t, err, http.StatusBadRequest)
	require.Nil(t, emptied, "an https origin keeps its default branch")
}

func TestRequestAndCancelRuns(t *testing.T) {
	t.Parallel()
	// Idle: the run of a commit the repository lacks waits for its intake, for the cancel.
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	admin := application.Client(t, testapplication.AdminKey)
	_, requesterKey := application.IssueKey(t, "requester", model.RoleMember)
	_, otherKey := application.IssueKey(t, "other", model.RoleMember)
	requester, other := application.Client(t, requesterKey), application.Client(t, otherKey)
	ctx := t.Context()
	_, err := admin.CreateProject(ctx, projectRequest("builder"), nil)
	require.NoError(t, err)

	waiting, err := requester.RequestRun(ctx, api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	require.Equal(t, api.RunStateWaiting, waiting.Run.State)
	require.Equal(t, "refs/runs/"+waiting.ID.String(), waiting.RefName)
	require.NotNil(t, waiting.PushToken)
	require.Regexp(t, `^bldpush_[A-Za-z0-9_-]{43}$`, *waiting.PushToken)
	require.Equal(t, []string{"just", "check"}, waiting.Run.Command, "the run carries the recipe it copied (B61)")
	require.Equal(t, 600, waiting.Run.TimeoutSeconds)
	require.Equal(t, api.RecipeKindCheck, waiting.Run.Kind)
	require.Equal(t, "ghcr.io/example/sandbox:1", waiting.Run.Image)
	require.Nil(t, waiting.Run.ImageDigest)

	withRef, err := requester.RequestRun(ctx, api.RequestRunRequest{Project: "builder", Recipe: "check", Ref: new(commitHash)}, nil)
	require.NoError(t, err)
	require.Equal(t, api.RunStateWaiting, withRef.Run.State, "it waits for its intake, which counts its tree after the request (B92)")
	require.Equal(t, commitHash, *withRef.Run.Commit)
	require.Nil(t, withRef.PushToken, "nothing is pushed for a commit on the origin")
	require.Nil(t, withRef.Run.QueuedAt)

	refusal := requireRefusal(t, func() error {
		_, err := requester.RequestRun(ctx, api.RequestRunRequest{Project: "builder", Recipe: "full"}, nil)
		return err
	}(), http.StatusBadRequest)
	require.Contains(t, refusal, "recipe")

	_, err = other.CancelRun(ctx, apiclient.CancelRunParameters{ID: waiting.ID}, nil)
	requireRefusal(t, err, http.StatusForbidden)
	cancelled, err := requester.CancelRun(ctx, apiclient.CancelRunParameters{ID: waiting.ID}, nil)
	require.NoError(t, err)
	require.Equal(t, api.RunStateCancelled, cancelled.State)
	require.NotNil(t, cancelled.CancelledAt)
	_, err = requester.CancelRun(ctx, apiclient.CancelRunParameters{ID: waiting.ID}, nil)
	requireRefusal(t, err, http.StatusConflict)
	adminCancelled, err := admin.CancelRun(ctx, apiclient.CancelRunParameters{ID: withRef.ID}, nil)
	require.NoError(t, err)
	require.Equal(t, api.RunStateCancelled, adminCancelled.State)

	page, err := other.GetRuns(ctx, apiclient.RunsListQuery{})
	require.NoError(t, err)
	require.Equal(t, 2, page.Total)
	require.Equal(t, withRef.ID, page.Items[0].ID, "newest first")
}

func TestRunsFilterAndSortByTheirEnd(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	admin := application.Client(t, testapplication.AdminKey)
	ctx := t.Context()
	_, err := admin.CreateProject(ctx, api.CreateProjectRequest{Name: "ends", Image: "sandbox:1", Recipes: []api.Recipe{{Name: "check", Command: []string{"true"}, TimeoutSeconds: 60, Kind: api.RecipeKindCheck}}}, nil)
	require.NoError(t, err)
	before := time.Now().Add(-time.Second)
	first, err := admin.RequestRun(ctx, api.RequestRunRequest{Project: "ends", Recipe: "check"}, nil)
	require.NoError(t, err)
	second, err := admin.RequestRun(ctx, api.RequestRunRequest{Project: "ends", Recipe: "check"}, nil)
	require.NoError(t, err)
	_, err = admin.RequestRun(ctx, api.RequestRunRequest{Project: "ends", Recipe: "check"}, nil)
	require.NoError(t, err)
	// cancelled in the other order than requested: the end decides, not the request
	_, err = admin.CancelRun(ctx, apiclient.CancelRunParameters{ID: second.ID}, nil)
	require.NoError(t, err)
	_, err = admin.CancelRun(ctx, apiclient.CancelRunParameters{ID: first.ID}, nil)
	require.NoError(t, err)
	ended, err := admin.GetRuns(ctx, apiclient.RunsListQuery{
		Filter: &apiclient.RunsFilter{Where: new(apiclient.RunsEndedAtGreaterOrEqual(client.At(before)))},
		Sort:   []apiclient.RunsSortTerm{apiclient.RunsSortEndedAtDescending},
	})
	require.NoError(t, err)
	require.Equal(t, 2, ended.Total, "the open run has not ended")
	require.Equal(t, []uuid.UUID{first.ID, second.ID}, []uuid.UUID{ended.Items[0].ID, ended.Items[1].ID})
}

func TestRunsAreLive(t *testing.T) {
	t.Parallel()
	// Runs go to agents and none connects: nothing but the test changes the run. livewire pushes the
	// current state, and changes during a re-run collapse into one, so an executor that finishes the
	// run first could make the queueing's push read "finished".
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true})
	admin := application.Client(t, testapplication.AdminKey)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	_, err := admin.CreateProject(ctx, projectRequest("builder"), nil)
	require.NoError(t, err)
	requested, err := admin.RequestRun(ctx, api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)

	pushes, err := admin.SubscribeRunsItem(ctx, apiclient.RunsItemParameters{ID: requested.ID})
	require.NoError(t, err)
	snapshot := testapplication.Receive(t, pushes, testapplication.AwaitDeadline, "the run's snapshot")
	require.NoError(t, snapshot.Err)
	require.Equal(t, api.RunStateWaiting, snapshot.Data.State)

	_, err = application.Runs.Queue(ctx, requested.ID, model.Snapshot{Commit: commitHash, Tree: commitHash}, model.TreeTotals{}, model.Stages{})
	require.NoError(t, err)
	queued := testapplication.Receive(t, pushes, testapplication.AwaitDeadline, "the push of the run queued")
	require.NoError(t, queued.Err)
	require.Equal(t, api.RunStateQueued, queued.Data.State)
	require.Equal(t, livewire.PushReplace, queued.Kind)
}

func TestKeys(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	admin := application.Client(t, testapplication.AdminKey)
	ctx := t.Context()

	issued, err := admin.CreateKey(ctx, api.CreateKeyRequest{Name: "ci", Role: api.RoleMember}, nil)
	require.NoError(t, err)
	require.Regexp(t, `^bld_`, issued.Key)
	member := application.Client(t, issued.Key)
	_, err = member.GetRuns(ctx, apiclient.RunsListQuery{})
	require.NoError(t, err)
	_, err = member.GetKeys(ctx)
	requireRefusal(t, err, http.StatusForbidden)

	keys, err := admin.GetKeys(ctx)
	require.NoError(t, err)
	require.Len(t, keys.Items, 2)
	bootstrap := keys.Items[1]
	require.Equal(t, "bootstrap", bootstrap.Name)

	revoked, err := admin.RevokeKey(ctx, apiclient.RevokeKeyParameters{ID: issued.ID}, nil)
	require.NoError(t, err)
	require.NotNil(t, revoked.RevokedAt)
	_, err = member.GetRuns(ctx, apiclient.RunsListQuery{})
	requireRefusal(t, err, http.StatusUnauthorized)

	_, err = admin.RevokeKey(ctx, apiclient.RevokeKeyParameters{ID: bootstrap.ID}, nil)
	requireRefusal(t, err, http.StatusConflict)
	_, err = admin.CreateKey(ctx, api.CreateKeyRequest{Name: "", Role: "owner"}, nil)
	requireRefusal(t, err, http.StatusBadRequest)
}

// An admin sets a key's cacheWriter (B94); a member is refused, and a revoked key is not found.
func TestAKeysCacheWriterIsAnAdminsSetting(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	admin := application.Client(t, testapplication.AdminKey)
	ctx := t.Context()
	issued, err := admin.CreateKey(ctx, api.CreateKeyRequest{Name: "ci", Role: api.RoleMember}, nil)
	require.NoError(t, err)
	member := application.Client(t, issued.Key)

	_, err = member.SetKeyCacheWriter(ctx, apiclient.SetKeyCacheWriterParameters{ID: issued.ID}, api.SetKeyCacheWriterRequest{CacheWriter: true}, nil)
	requireRefusal(t, err, http.StatusForbidden)
	set, err := admin.SetKeyCacheWriter(ctx, apiclient.SetKeyCacheWriterParameters{ID: issued.ID}, api.SetKeyCacheWriterRequest{CacheWriter: true}, nil)
	require.NoError(t, err)
	require.True(t, set.CacheWriter)
	keys, err := admin.GetKeys(ctx)
	require.NoError(t, err)
	require.True(t, keys.Items[0].CacheWriter, "the list shows it")

	_, err = admin.RevokeKey(ctx, apiclient.RevokeKeyParameters{ID: issued.ID}, nil)
	require.NoError(t, err)
	_, err = admin.SetKeyCacheWriter(ctx, apiclient.SetKeyCacheWriterParameters{ID: issued.ID}, api.SetKeyCacheWriterRequest{CacheWriter: false}, nil)
	requireRefusal(t, err, http.StatusNotFound)
}

// The API's stages are the model's, in the same order (B8): a stage the model adds and the API
// misses would reach clients as a value outside the Stage enum they were generated from (the
// agent's assign, deliver and report did, from W8d until W15a).
func TestTheAPINamesEveryStageOfTheModel(t *testing.T) {
	t.Parallel()
	fromModel := make([]api.Stage, 0, len(model.AllStages()))
	for _, stage := range model.AllStages() {
		fromModel = append(fromModel, api.Stage(stage))
	}
	require.Equal(t, fromModel, api.Stages())
}

// The agents' running runs are an admin's read (the Fleet page): a member is refused (403) over
// HTTP and on the socket, and an agent key authenticates nothing outside the agents' socket (401,
// B82).
func TestOnlyAnAdminReadsTheAgentsRunningRuns(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	_, memberKey := application.IssueKey(t, "member", model.RoleMember)
	member := application.Client(t, memberKey)
	_, err := member.GetAgentRuns(t.Context(), apiclient.AgentRunsListQuery{})
	requireRefusal(t, err, http.StatusForbidden)
	pushes, err := member.SubscribeAgentRuns(t.Context(), apiclient.AgentRunsListQuery{})
	if err == nil {
		push := <-pushes
		err = push.Err
	}
	requireRefusal(t, err, http.StatusForbidden)

	_, agentKey := application.IssueAgentKey(t, "agent-1")
	_, err = application.Client(t, agentKey).GetAgentRuns(t.Context(), apiclient.AgentRunsListQuery{})
	requireRefusal(t, err, http.StatusUnauthorized)

	admin := application.Client(t, testapplication.AdminKey)
	_, err = admin.GetAgentRuns(t.Context(), apiclient.AgentRunsListQuery{})
	require.NoError(t, err)
}

// agentRuns holds exactly the running runs an agent holds: not a queued run, not a running run
// without an agent, not an agent's finished or cancelled run; and a run leaves it when it finishes
// and when it is cancelled, on the read and on the live subscription (B1). The rows are written
// directly, with an idle dispatcher, so each state is exactly as written.
func TestTheAgentsRunningRunsAreTheRunningRunsAgentsHold(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	admin := application.Client(t, testapplication.AdminKey)
	_, err := admin.CreateProject(t.Context(), projectRequest("fleet"), nil)
	require.NoError(t, err)
	template, err := admin.RequestRun(t.Context(), api.RequestRunRequest{Project: "fleet", Recipe: "check"}, nil)
	require.NoError(t, err)
	agent, _ := application.IssueAgentKey(t, "agent-1")
	insert := func(fields string) uuid.UUID {
		t.Helper()
		id := uuid.New()
		_, err := application.Pool.Exec(t.Context(), `
			INSERT INTO runs SELECT (jsonb_populate_record(r, jsonb_build_object('id', $2::uuid, 'push_token_hash', NULL,
				'commit_hash', $3::text) || $4::jsonb)).* FROM runs r WHERE r.id = $1`, template.ID, id, commitHash, fields)
		require.NoError(t, err)
		return id
	}
	onAgent := fmt.Sprintf(`"agent_id": %q, "agent_session": %q`, agent, uuid.New())
	held := insert(`{"state": "running", ` + onAgent + `}`)
	other := insert(`{"state": "running", ` + onAgent + `}`)
	insert(`{"state": "running"}`) // the server's own execution: no agent
	insert(`{"state": "queued"}`)
	insert(`{"state": "finished", "verdict": "green", "finished_at": "2026-12-05T10:00:00Z", ` + onAgent + `}`)
	insert(`{"state": "cancelled", "cancelled_at": "2026-12-05T10:00:00Z", ` + onAgent + `}`)

	read := func() []uuid.UUID {
		t.Helper()
		page, err := admin.GetAgentRuns(t.Context(), apiclient.AgentRunsListQuery{})
		require.NoError(t, err)
		ids := make([]uuid.UUID, 0, len(page.Items))
		for _, run := range page.Items {
			ids = append(ids, run.ID)
		}
		return ids
	}
	require.ElementsMatch(t, []uuid.UUID{held, other}, read())
	live := followIDs(t, admin)
	live.await(t, held, other)

	_, err = application.Pool.Exec(t.Context(), `UPDATE runs SET state = 'finished', verdict = 'green', finished_at = now() WHERE id = $1`, held)
	require.NoError(t, err)
	live.await(t, other)
	require.Equal(t, []uuid.UUID{other}, read())
	_, err = application.Pool.Exec(t.Context(), `UPDATE runs SET state = 'cancelled', cancelled_at = now() WHERE id = $1`, other)
	require.NoError(t, err)
	live.await(t)
	require.Empty(t, read())
}

// liveIDs are the ids a subscription of agentRuns holds, as its pushes say.
type liveIDs struct {
	pushes <-chan client.Push[livewire.ListResponse[api.RunItem]]
	ids    map[uuid.UUID]bool
}

func followIDs(t *testing.T, admin *apiclient.Client) *liveIDs {
	t.Helper()
	pushes, err := admin.SubscribeAgentRuns(t.Context(), apiclient.AgentRunsListQuery{})
	require.NoError(t, err)
	return &liveIDs{pushes: pushes, ids: map[uuid.UUID]bool{}}
}

// await takes pushes until the subscription holds exactly want, within 10 s.
func (l *liveIDs) await(t *testing.T, want ...uuid.UUID) {
	t.Helper()
	expected := map[uuid.UUID]bool{}
	for _, id := range want {
		expected[id] = true
	}
	deadline := time.After(10 * time.Second)
	for !maps.Equal(l.ids, expected) {
		select {
		case push := <-l.pushes:
			require.NoError(t, push.Err)
			l.apply(t, push)
		case <-deadline:
			t.Fatalf("the subscription holds %v, not %v", l.ids, expected)
		}
	}
}

func (l *liveIDs) apply(t *testing.T, push client.Push[livewire.ListResponse[api.RunItem]]) {
	t.Helper()
	if push.Kind == livewire.PushSnapshot {
		clear(l.ids)
		for _, run := range push.Data.Items {
			l.ids[run.ID] = true
		}
		return
	}
	if push.Change == nil {
		return
	}
	for _, removed := range push.Change.Removes {
		delete(l.ids, uuid.MustParse(removed))
	}
	for _, upserted := range push.Change.Upserts {
		var run api.RunItem
		require.NoError(t, json.Unmarshal(upserted, &run))
		l.ids[run.ID] = true
	}
}

// The Insights read (B118): every active key reads it but an agent's; a run that ended reaches it
// through its fact and the rollup; its subscription re-runs when the rollups change, not on a
// change of the runs alone, and a weeks outside 1 to 26 is refused.
func TestInsights(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	admin := application.Client(t, testapplication.AdminKey)
	_, err := admin.CreateProject(t.Context(), projectRequest("builder"), nil)
	require.NoError(t, err)
	_, memberKey := application.IssueKey(t, "member", model.RoleMember)
	_, err = application.Client(t, memberKey).GetInsights(t.Context(), apiclient.InsightsParameters{})
	require.NoError(t, err, "a member reads it")
	_, agentKey := application.IssueAgentKey(t, "agent-1")
	_, err = application.Client(t, agentKey).GetInsights(t.Context(), apiclient.InsightsParameters{})
	requireRefusal(t, err, http.StatusUnauthorized)
	_, err = admin.GetInsights(t.Context(), apiclient.InsightsParameters{Weeks: new(int64(27))})
	requireRefusal(t, err, http.StatusBadRequest)

	insights, err := admin.GetInsights(t.Context(), apiclient.InsightsParameters{Weeks: new(int64(2))})
	require.NoError(t, err)
	require.Equal(t, "all", insights.ID)
	require.Equal(t, "UTC", insights.TimeZone)
	require.Len(t, insights.Weeks, 2)
	require.Equal(t, time.Now().UTC().Format(time.DateOnly), insights.Days[len(insights.Days)-1].Day, "today last")
	require.Equal(t, time.Monday, mustDate(t, insights.Days[0].Day).Weekday(), "the first week's Monday first")

	// the subscription takes its snapshot; a run that waits for its push changes the runs alone
	pushes, err := admin.SubscribeInsights(t.Context(), apiclient.InsightsParameters{})
	require.NoError(t, err)
	snapshot := <-pushes
	require.NoError(t, snapshot.Err)
	_, err = admin.RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	select {
	case push := <-pushes:
		t.Fatalf("a change of the runs alone re-ran insights: %+v", push)
	case <-time.After(time.Second):
	}
	// a run that ends: its fact's batch rolls it up, and the subscription is pushed
	_, err = admin.RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check", Ref: new(commitHash)}, nil)
	require.NoError(t, err)
	select {
	case push := <-pushes:
		require.NoError(t, push.Err)
		require.Equal(t, 1, push.Data.Days[len(push.Data.Days)-1].Errored)
	case <-time.After(20 * time.Second):
		t.Fatal("the rollup of the ended run was not pushed")
	}
	byProject, err := admin.GetInsights(t.Context(), apiclient.InsightsParameters{Project: new("builder")})
	require.NoError(t, err)
	require.Equal(t, "builder", byProject.ID)
	require.Equal(t, 1, byProject.Days[len(byProject.Days)-1].Runs)
}

func mustDate(t *testing.T, day string) time.Time {
	t.Helper()
	parsed, err := time.Parse(time.DateOnly, day)
	require.NoError(t, err)
	return parsed
}
