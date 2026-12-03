package service_test

import (
	"context"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

const sandboxImage = "example.com/sandbox:1"

// answerProject is the project builder with a check and a full recipe and a checkout whose
// trees its repository holds; commit adds a tree.
type answerProject struct {
	t           *testing.T
	application *testapplication.Application
	id          uuid.UUID
	name        string
	caller      *testapplication.Checkout
}

func newAnswerProject(t *testing.T, application *testapplication.Application) *answerProject {
	t.Helper()
	return newNamedAnswerProject(t, application, "builder", sandboxImage)
}

func newNamedAnswerProject(t *testing.T, application *testapplication.Application, name, image string) *answerProject {
	t.Helper()
	created, err := application.Client(t, testapplication.AdminKey).CreateProject(t.Context(), api.CreateProjectRequest{
		Name: name, Image: image,
		Recipes: []api.Recipe{
			{Name: "check", Command: []string{"just", "check"}, TimeoutSeconds: 600, Kind: api.RecipeKindCheck},
			{Name: "all", Command: []string{"just", "check"}, TimeoutSeconds: 600, Kind: api.RecipeKindFull},
		},
	}, nil)
	require.NoError(t, err)
	require.NoError(t, application.Execution.Remote.Ensure(t.Context(), created.ID))
	return &answerProject{t: t, application: application, id: created.ID, name: name, caller: testapplication.NewCheckout(t)}
}

// commit writes main.go with content and answers the snapshot commit, which the repository holds.
func (p *answerProject) commit(content string) string {
	p.t.Helper()
	p.caller.Write("main.go", content)
	commit := p.caller.Snapshot()
	p.caller.Git("push", "--quiet", p.application.Execution.Remote.Path(p.id), commit+":refs/bases/"+commit)
	return commit
}

// request requests a run of recipe for commit: it is queued at once.
func (p *answerProject) request(recipe, commit string, fresh bool) uuid.UUID {
	p.t.Helper()
	request := api.RequestRunRequest{Project: p.name, Recipe: recipe, Ref: &commit}
	if fresh {
		request.Fresh = &fresh
	}
	requested, err := p.application.Client(p.t, testapplication.AdminKey).RequestRun(p.t.Context(), request, nil)
	require.NoError(p.t, err)
	return requested.ID
}

// executed runs recipe on commit and answers the finished run, which a sandbox judged.
func (p *answerProject) executed(recipe, commit string) *model.Run {
	p.t.Helper()
	return awaitExecution(p.t, p.application, p.request(recipe, commit, false))
}

// awaitAnswer waits for the record's decision on run and answers the run once it is decided:
// answered, or executed.
func awaitAnswer(t *testing.T, application *testapplication.Application, run uuid.UUID) *model.Run {
	t.Helper()
	event := application.Events.AwaitFields(t, map[string]string{"name": "run.answer", "run.id": run.String()})
	if found, _ := event["answer"].(map[string]any)["found"].(bool); found {
		answered, err := application.Runs.ByID(t.Context(), run)
		require.NoError(t, err)
		return answered
	}
	return awaitExecution(t, application, run)
}

func jobsOf(application *testapplication.Application, run uuid.UUID) int {
	count := 0
	for _, job := range application.Execution.Sandboxes.Jobs() {
		if job.Run == run {
			count++
		}
	}
	return count
}

func TestTheSameTreeTwiceIsAnsweredFromTheRecord(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	project := newAnswerProject(t, application)
	commit := project.commit("package main\n")
	source := project.executed("check", commit)
	require.Equal(t, model.VerdictGreen, source.Verdict)
	require.Nil(t, source.AnsweredFrom)

	answered := awaitAnswer(t, application, project.request("check", commit, false))

	require.Equal(t, model.RunStateFinished, answered.State)
	require.Equal(t, model.VerdictGreen, answered.Verdict)
	require.Equal(t, new(0), answered.ExitCode)
	require.Equal(t, &source.ID, answered.AnsweredFrom)
	require.NotNil(t, answered.SavedSeconds)
	require.Equal(t, source.Tree, answered.Tree)
	require.Equal(t, source.ImageDigest, answered.ImageDigest)
	require.Nil(t, answered.StartedAt, "never ran")
	require.True(t, strings.HasPrefix(answered.Summary, "answered from run "+source.ID.String()+", green "), answered.Summary)
	require.Equal(t, 0, jobsOf(application, answered.ID), "no sandbox for an answered run")
	log, err := os.ReadFile(application.Execution.Logs.Path(answered.ID))
	require.NoError(t, err)
	require.Equal(t, "[builder] "+answered.Summary+": the same tree, recipe and image were green there (design B74); its log: builder log --source "+answered.ID.String()+"\n", string(log))

	item, err := application.Client(t, testapplication.AdminKey).GetRunsItem(t.Context(), apiclient.RunsItemParameters{ID: answered.ID})
	require.NoError(t, err)
	require.True(t, item.Replayed)
	require.Equal(t, &source.ID, item.SourceRun)
	require.Equal(t, answered.SavedSeconds, item.SavedSeconds)
}

func TestARunTheRecordCannotAnswerExecutes(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		// prepare makes the record unable to answer a check of commit after source: it answers
		// the run to request.
		prepare func(t *testing.T, application *testapplication.Application, project *answerProject, commit string, source *model.Run) uuid.UUID
	}{
		{name: "a changed tree", prepare: func(_ *testing.T, _ *testapplication.Application, project *answerProject, _ string, _ *model.Run) uuid.UUID {
			return project.request("check", project.commit("package main // changed\n"), false)
		}},
		{name: "fresh", prepare: func(_ *testing.T, _ *testapplication.Application, project *answerProject, commit string, _ *model.Run) uuid.UUID {
			return project.request("check", commit, true)
		}},
		{name: "another recipe", prepare: func(_ *testing.T, _ *testapplication.Application, project *answerProject, commit string, _ *model.Run) uuid.UUID {
			return project.request("all", commit, false)
		}},
		{name: "a new image", prepare: func(_ *testing.T, application *testapplication.Application, project *answerProject, commit string, _ *model.Run) uuid.UUID {
			application.Execution.Sandboxes.SetDigest(sandboxImage, testapplication.DigestOf("example.com/sandbox:2"))
			return project.request("check", commit, false)
		}},
		{name: "an image the runtime does not hold", prepare: func(_ *testing.T, application *testapplication.Application, project *answerProject, commit string, _ *model.Run) uuid.UUID {
			application.Execution.Sandboxes.SetDigest(sandboxImage, "")
			return project.request("check", commit, false)
		}},
		{name: "a source whose log is gone", prepare: func(t *testing.T, application *testapplication.Application, project *answerProject, commit string, source *model.Run) uuid.UUID {
			require.NoError(t, os.Remove(application.Execution.Logs.Path(source.ID)))
			return project.request("check", commit, false)
		}},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			application := testapplication.New(t, postgres)
			project := newAnswerProject(t, application)
			commit := project.commit("package main\n")
			source := project.executed("check", commit)
			require.Equal(t, model.VerdictGreen, source.Verdict)

			run := awaitAnswer(t, application, testCase.prepare(t, application, project, commit, source))

			require.Nil(t, run.AnsweredFrom)
			require.Nil(t, run.SavedSeconds)
			require.NotNil(t, run.StartedAt, "it ran")
			require.Equal(t, 1, jobsOf(application, run.ID))
		})
	}
}

func TestAFullRecipeIsNeverAnswered(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	project := newAnswerProject(t, application)
	commit := project.commit("package main\n")
	require.Equal(t, model.VerdictGreen, project.executed("all", commit).Verdict)

	run := awaitAnswer(t, application, project.request("all", commit, false))

	require.Nil(t, run.AnsweredFrom)
	require.Equal(t, 1, jobsOf(application, run.ID))
}

func TestARedRunNeverAnswers(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	project := newAnswerProject(t, application)
	commit := project.commit("package main\n")
	application.Execution.Sandboxes.SetScript(testapplication.Exits("FAIL\n", 1))
	require.Equal(t, model.VerdictRed, project.executed("check", commit).Verdict)
	application.Execution.Sandboxes.SetScript(testapplication.Exits("ok\n", 0))

	run := awaitAnswer(t, application, project.request("check", commit, false))

	require.Nil(t, run.AnsweredFrom)
	require.Equal(t, model.VerdictGreen, run.Verdict)
	require.Equal(t, 1, jobsOf(application, run.ID))
}

func TestAnAnsweredRunNeverAnswersInTurn(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	project := newAnswerProject(t, application)
	commit := project.commit("package main\n")
	source := project.executed("check", commit)
	first := awaitAnswer(t, application, project.request("check", commit, false))
	require.Equal(t, &source.ID, first.AnsweredFrom)

	second := awaitAnswer(t, application, project.request("check", commit, false))

	require.Equal(t, &source.ID, second.AnsweredFrom, "the evidence is the execution, never another answer")
}

func TestAnAnswerDoesNotOutliveItsEvidence(t *testing.T) {
	t.Parallel()
	var offset atomic.Int64
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		AnswerMaximumAge: 7 * 24 * time.Hour,
		Now:              func() time.Time { return time.Now().Add(time.Duration(offset.Load())) },
	})
	project := newAnswerProject(t, application)
	commit := project.commit("package main\n")
	source := project.executed("check", commit)

	offset.Store(int64(6 * 24 * time.Hour))
	young := awaitAnswer(t, application, project.request("check", commit, false))
	require.Equal(t, &source.ID, young.AnsweredFrom)
	require.Contains(t, young.Summary, ", green 6 d ago")

	offset.Store(int64(8 * 24 * time.Hour))
	old := awaitAnswer(t, application, project.request("check", commit, false))
	require.Nil(t, old.AnsweredFrom)
	require.Equal(t, 1, jobsOf(application, old.ID))
}

func TestTwoIdenticalRunsQueuedAtOnceEachEndOnce(t *testing.T) {
	t.Parallel()
	for _, withSource := range []bool{true, false} {
		name := "without a source"
		if withSource {
			name = "with a source"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			application := testapplication.New(t, postgres)
			project := newAnswerProject(t, application)
			commit := project.commit("package main\n")
			var source *model.Run
			if withSource {
				source = project.executed("check", commit)
			}
			runs := make([]uuid.UUID, 2)
			var requests sync.WaitGroup
			for index := range runs {
				requests.Go(func() { runs[index] = project.request("check", commit, false) })
			}
			requests.Wait()

			for _, id := range runs {
				run := awaitAnswer(t, application, id)
				require.Equal(t, model.VerdictGreen, run.Verdict)
				if withSource {
					require.Equal(t, &source.ID, run.AnsweredFrom, "both are answered")
					require.Equal(t, 0, jobsOf(application, id))
				} else {
					require.Nil(t, run.AnsweredFrom)
					require.Equal(t, 1, jobsOf(application, id), "each executes once")
				}
			}
		})
	}
}

func TestAnAnswerAndACancelRaceCleanly(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	project := newAnswerProject(t, application)
	commit := project.commit("package main\n")
	admin := asAdmin(t, application)
	source := project.request("check", commit, false)
	tree, err := application.Execution.Remote.TreeOf(t.Context(), project.id, commit)
	require.NoError(t, err)
	_, err = application.Runs.Start(admin, source, testapplication.DigestOf(sandboxImage), tree)
	require.NoError(t, err)
	_, err = application.Runs.Finish(admin, source, model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0)})
	require.NoError(t, err)
	log, err := application.Execution.Logs.Create(source)
	require.NoError(t, err)
	require.NoError(t, log.Close())
	require.NotEmpty(t, tree)

	queued, err := application.Runs.ByID(t.Context(), project.request("check", commit, false))
	require.NoError(t, err)
	_, err = application.Runs.Cancel(admin, queued.ID)
	require.NoError(t, err)

	require.False(t, application.Execution.Answers.Answer(admin, *queued), "the cancel won")
	cancelled, err := application.Runs.ByID(t.Context(), queued.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateCancelled, cancelled.State)
	require.Nil(t, cancelled.AnsweredFrom)

	again, err := application.Runs.ByID(t.Context(), project.request("check", commit, false))
	require.NoError(t, err)
	require.True(t, application.Execution.Answers.Answer(admin, *again))
	require.False(t, application.Execution.Answers.Answer(admin, *again), "answered once")
	answered, err := application.Runs.ByID(t.Context(), again.ID)
	require.NoError(t, err)
	require.Equal(t, &source, answered.AnsweredFrom)
	require.Equal(t, tree, answered.Tree)
}

func TestTheNewestVerdictOfTheKeyStands(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	project := newAnswerProject(t, application)
	commit := project.commit("package main\n")
	require.Equal(t, model.VerdictGreen, project.executed("check", commit).Verdict)
	application.Execution.Sandboxes.SetScript(testapplication.Exits("FAIL\n", 1))
	red := awaitExecution(t, application, project.request("check", commit, true))
	require.Equal(t, model.VerdictRed, red.Verdict, "a fresh run that went red")

	afterRed := awaitAnswer(t, application, project.request("check", commit, false))
	require.Nil(t, afterRed.AnsweredFrom, "a red after a green is never hidden by the older green")
	require.Equal(t, model.VerdictRed, afterRed.Verdict)

	application.Execution.Sandboxes.SetScript(testapplication.Exits("ok\n", 0))
	green := awaitAnswer(t, application, project.request("check", commit, true))
	require.Equal(t, model.VerdictGreen, green.Verdict)
	afterGreen := awaitAnswer(t, application, project.request("check", commit, false))
	require.Equal(t, &green.ID, afterGreen.AnsweredFrom, "a green after a red answers")
}

func TestALookupThatRunsIntoItsDeadlineExecutes(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{LookupDeadline: 100 * time.Millisecond})
	project := newAnswerProject(t, application)
	commit := project.commit("package main\n")
	source := project.executed("check", commit)
	application.Execution.Sandboxes.OnDigest(func(ctx context.Context, _ string) { <-ctx.Done() }) // a runtime that hangs

	run := awaitAnswer(t, application, project.request("check", commit, false))

	require.Nil(t, run.AnsweredFrom, "not answered from %s", source.ID)
	require.Equal(t, model.VerdictGreen, run.Verdict)
	require.Equal(t, 1, jobsOf(application, run.ID))
}

func TestRunsAreOfferedInTheOrderTheyWereQueued(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Slots: 1})
	older := newNamedAnswerProject(t, application, "older", "example.com/older:1")
	younger := newNamedAnswerProject(t, application, "younger", "example.com/younger:1")
	olderCommit, youngerCommit := older.commit("package older\n"), younger.commit("package younger\n")
	release := make(chan struct{})
	application.Execution.Sandboxes.OnDigest(func(ctx context.Context, image string) {
		if image == "example.com/older:1" {
			select { // the older run's lookup is slow
			case <-release:
			case <-ctx.Done():
			}
		}
	})

	first := older.request("check", olderCommit, false)
	second := younger.request("check", youngerCommit, false)
	application.Events.AwaitFields(t, map[string]string{"name": "run.answer", "run.id": second.String()})
	close(release)
	awaitExecution(t, application, first)
	awaitExecution(t, application, second)

	jobs := application.Execution.Sandboxes.Jobs()
	require.Len(t, jobs, 2)
	require.Equal(t, first, jobs[0].Run, "the older run took the one slot first, though its lookup ended last")
}

func TestTheLogOfAnAnswerIsWrittenFromTheRecordWhenAServerStoppedBeforeIt(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	project := newAnswerProject(t, application)
	commit := project.commit("package main\n")
	project.executed("check", commit)
	answered := awaitAnswer(t, application, project.request("check", commit, false))
	path := application.Execution.Logs.Path(answered.ID)
	require.NoError(t, os.Truncate(path, 0), "the server stopped between the answer and its line")

	reader, err := application.Execution.LogService.Follow(t.Context(), answered.ID)
	require.NoError(t, err)
	require.NoError(t, reader.Close())

	log, err := os.ReadFile(path) //nolint:gosec // G304: the test's own data directory
	require.NoError(t, err)
	require.Equal(t, answered.AnswerLine(), string(log))
}
