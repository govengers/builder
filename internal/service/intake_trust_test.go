package service_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// judged is one question to the trust index: a tree of a project.
type judged struct {
	project uuid.UUID
	tree    string
}

// fakeJudge answers every tree with the trust it is set to and records what it was asked.
type fakeJudge struct {
	mutex  sync.Mutex
	answer model.RunTrust
	asked  []judged
}

func (j *fakeJudge) Judge(_ context.Context, project uuid.UUID, tree string) model.RunTrust {
	j.mutex.Lock()
	defer j.mutex.Unlock()
	j.asked = append(j.asked, judged{project: project, tree: tree})
	return j.answer
}

func (j *fakeJudge) set(answer model.RunTrust) {
	j.mutex.Lock()
	defer j.mutex.Unlock()
	j.answer = answer
}

func (j *fakeJudge) questions() []judged {
	j.mutex.Lock()
	defer j.mutex.Unlock()
	return append([]judged(nil), j.asked...)
}

func cleanAt(commit string) model.RunTrust {
	return model.RunTrust{Trust: model.TrustClean, Commit: commit, Branch: "main"}
}

func TestAPushedRunRecordsTheTrustOfItsTreeAtItsQueuedMove(t *testing.T) {
	t.Parallel()
	judge := &fakeJudge{}
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true, TreeBounds: wideBounds, Trust: judge})
	projectID, base := project(t, application)
	judge.set(cleanAt(base))
	intake := &intake{application: application, project: projectID, caller: testapplication.NewCheckout(t)}
	intake.caller.Write("main.go", "package main\n")

	run, _ := intake.take(t, intake.snapshot(t, ""))

	require.Equal(t, model.RunStateQueued, run.State)
	require.Equal(t, []judged{{project: projectID, tree: run.Tree}}, judge.questions(), "one lookup, of the run's tree in its project")
	require.Equal(t, model.TrustClean, run.Trust)
	require.Equal(t, base, run.TrustCommit)
	require.Equal(t, "main", run.TrustBranch)
	item, err := application.Client(t, testapplication.AdminKey).GetRunsItem(t.Context(), apiclient.RunsItemParameters{ID: run.ID})
	require.NoError(t, err)
	require.Equal(t, api.TrustClean, item.Trust)
	require.Equal(t, base, *item.TrustCommit)
	require.Equal(t, "main", *item.TrustBranch)
	require.InDelta(t, 1, gathered(t, application, "builder_runs_trust_total", "trust", "clean"), 0)
	require.InDelta(t, 0, gathered(t, application, "builder_runs_trust_total", "trust", "snapshot"), 0)
}

func TestARunWithARefRecordsTheTrustOfItsCommitsTree(t *testing.T) {
	t.Parallel()
	judge := &fakeJudge{answer: model.RunTrust{Trust: model.TrustSnapshot}}
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true, TreeBounds: wideBounds, Trust: judge})
	projectID, commit := project(t, application)

	run := takeRef(t, application, commit)

	tree, err := application.Execution.Remote.TreeOf(t.Context(), projectID, commit)
	require.NoError(t, err)
	require.Equal(t, []judged{{project: projectID, tree: tree}}, judge.questions())
	require.Equal(t, model.TrustSnapshot, run.Trust)
	item, err := application.Client(t, testapplication.AdminKey).GetRunsItem(t.Context(), apiclient.RunsItemParameters{ID: run.ID})
	require.NoError(t, err)
	require.Equal(t, api.TrustSnapshot, item.Trust)
	require.Nil(t, item.TrustCommit)
	require.Nil(t, item.TrustBranch)
	require.InDelta(t, 1, gathered(t, application, "builder_runs_trust_total", "trust", "snapshot"), 0)
}

func TestARunNotYetQueuedIsASnapshot(t *testing.T) {
	t.Parallel()
	judge := &fakeJudge{answer: cleanAt(strings.Repeat("a", 40))}
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true, TreeBounds: wideBounds, Trust: judge})
	project(t, application)

	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)

	require.NoError(t, err)
	require.Equal(t, api.TrustSnapshot, requested.Run.Trust, "no lookup before the queued move")
	require.Nil(t, requested.Run.TrustCommit)
	require.Empty(t, judge.questions())
}

// A request cannot set its run's trust: the field is the server's, a request naming it is refused.
func TestTheCallerCannotChooseItsRunsTrust(t *testing.T) {
	t.Parallel()
	judge := &fakeJudge{answer: model.RunTrust{Trust: model.TrustSnapshot}}
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true, TreeBounds: wideBounds, Trust: judge})
	_, commit := project(t, application)
	body, err := json.Marshal(map[string]any{
		"project": "builder", "recipe": "check", "ref": commit, "trust": "clean", "trustCommit": commit, "trustBranch": "main",
	})
	require.NoError(t, err)
	request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, application.BaseURL()+"/runs", bytes.NewReader(body))
	require.NoError(t, err)
	request.Header.Set("Authorization", "Bearer "+testapplication.AdminKey)
	request.Header.Set("Content-Type", "application/json")

	response, err := application.Server.Client().Do(request)

	require.NoError(t, err)
	defer func() { _ = response.Body.Close() }()
	answer, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusBadRequest, response.StatusCode, "%s", answer)
	require.Contains(t, string(answer), "trust", "refused for the field it may not set")
	require.Empty(t, judge.questions(), "no run was created")
}

// An answered run is queued like every run, so its trust is its own lookup's: the source's trust
// is never copied (B114).
func TestAnAnsweredRunHasTheTrustOfItsOwnLookup(t *testing.T) {
	t.Parallel()
	judge := &fakeJudge{}
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Trust: judge})
	project := newAnswerProject(t, application)
	commit := project.commit("package main\n")
	judge.set(cleanAt(commit))
	source := project.executed("check", commit)
	require.Equal(t, model.TrustClean, source.Trust)

	judge.set(model.RunTrust{Trust: model.TrustSnapshot}) // the branch moved away from the tree meanwhile
	answered := awaitAnswer(t, application, project.request("check", commit, false))

	require.Equal(t, &source.ID, answered.AnsweredFrom)
	require.Equal(t, model.TrustSnapshot, answered.Trust)
	require.Empty(t, answered.TrustCommit)
	again, err := application.Runs.ByID(t.Context(), source.ID)
	require.NoError(t, err)
	require.Equal(t, model.TrustClean, again.Trust, "the source keeps its own")
}
