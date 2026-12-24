package service_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	livewireclient "github.com/govengers/livewire/client"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	gitclient "github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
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

// request requests a run of recipe for commit and answers it once its intake queued it (B92).
func (p *answerProject) request(recipe, commit string, fresh bool) uuid.UUID {
	p.t.Helper()
	request := api.RequestRunRequest{Project: p.name, Recipe: recipe, Ref: &commit}
	if fresh {
		request.Fresh = &fresh
	}
	requested, err := p.application.Client(p.t, testapplication.AdminKey).RequestRun(p.t.Context(), request, nil)
	require.NoError(p.t, err)
	return p.application.AwaitIntake(p.t, requested.ID).ID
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
	require.Equal(t, "[builder] "+answered.Summary+": the same tree, recipe and image were green there (design B74); its log: builder log --source "+answered.ID.String()+"\n",
		readLog(t, application, answered.ID))
	require.NoFileExists(t, application.Execution.Logs.Path(answered.ID), "its log is made from the record")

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
	application := testapplication.New(t, postgres)
	project := newAnswerProject(t, application)
	commit := project.commit("package main\n")
	source := project.executed("check", commit)
	// The age is the database's (B74): the source is made older in the record itself.
	age := func(days int) {
		_, err := application.Pool.Exec(t.Context(), "UPDATE runs SET finished_at = now() - make_interval(days => $2) WHERE id = $1", source.ID, days)
		require.NoError(t, err)
	}

	age(6)
	young := awaitAnswer(t, application, project.request("check", commit, false))
	require.Equal(t, &source.ID, young.AnsweredFrom)
	require.Contains(t, young.Summary, ", green 6 d ago")

	age(8)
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
	_, err = application.Runs.Start(admin, source, model.Start{
		ImageDigest: testapplication.DigestOf(sandboxImage), Tree: tree, WorkspaceCommit: commit, ExecutionPolicy: application.Execution.Policy,
	}, model.Stages{})
	require.NoError(t, err)
	_, err = application.Runs.Finish(admin, source, model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0)}, model.Stages{})
	require.NoError(t, err)
	log, err := application.Execution.Logs.Create(source)
	require.NoError(t, err)
	require.NoError(t, log.Close())
	require.NotEmpty(t, tree)

	queued, err := application.Runs.ByID(t.Context(), project.request("check", commit, false))
	require.NoError(t, err)
	_, err = application.Runs.Cancel(admin, queued.ID)
	require.NoError(t, err)

	require.False(t, application.Execution.Answers.Answer(admin, *queued, claimed), "the cancel won")
	cancelled, err := application.Runs.ByID(t.Context(), queued.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateCancelled, cancelled.State)
	require.Nil(t, cancelled.AnsweredFrom)
	require.NoFileExists(t, application.Execution.Logs.Path(queued.ID), "an answer never opens a log")
	require.InDelta(t, 0, counterValue(t, application, "builder_runs_answered_total"), 0, "an answer that changed nothing counts nowhere")

	again, err := application.Runs.ByID(t.Context(), project.request("check", commit, false))
	require.NoError(t, err)
	require.True(t, application.Execution.Answers.Answer(admin, *again, claimed))
	require.False(t, application.Execution.Answers.Answer(admin, *again, claimed), "answered once")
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

func TestAClaimTakenElsewhereLeavesTheRunAsItIs(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	project := newAnswerProject(t, application)
	commit := project.commit("package main\n")
	source := project.request("check", commit, false)
	application.Execution.Executions.Execute(t.Context(), source)
	run, err := application.Runs.ByID(t.Context(), project.request("check", commit, false))
	require.NoError(t, err)

	require.False(t, application.Execution.Answers.Answer(asAdmin(t, application), *run, func() bool { return false }),
		"the deadline gave the run to the executor first")

	unchanged, err := application.Runs.ByID(t.Context(), run.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateQueued, unchanged.State)
	require.InDelta(t, 0, counterValue(t, application, "builder_runs_answered_total"), 0)
}

// claimed is a lookup's decision that the answer may move the run.
func claimed() bool { return true }

// readLog reads a run's whole log as the log stream serves it (B72).
func readLog(t *testing.T, application *testapplication.Application, run uuid.UUID) string {
	t.Helper()
	return readLogFrom(t, application, run, 0)
}

func TestACommitTheRecordCannotCheckOutIsNeverAnswered(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	project := newAnswerProject(t, application)
	commit := project.commit("package main\n")
	source := project.executed("check", commit)

	// a ref that names the commit's tree, not a commit: its intake refuses it (B69, B92), so no
	// lookup ever sees it
	run, err := application.Runs.ByID(t.Context(), project.request("check", source.Tree, false))
	require.NoError(t, err)

	require.Nil(t, run.AnsweredFrom)
	require.Equal(t, model.RunStateFinished, run.State)
	require.Equal(t, model.VerdictErrored, run.Verdict)
	require.Empty(t, run.Tree, "a tree is no commit, so the run has no tree to be answered by")
}

func TestAnotherExecutionPolicyIsNoSource(t *testing.T) {
	t.Parallel()
	for name, policy := range map[string]any{"another policy": "sha256:" + strings.Repeat("b", 64), "none, from before policies": nil} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			application := testapplication.New(t, postgres)
			project := newAnswerProject(t, application)
			commit := project.commit("package main\n")
			source := project.executed("check", commit)
			require.Equal(t, application.Execution.Policy, source.ExecutionPolicy, "an execution records its policy")
			_, err := application.Pool.Exec(t.Context(), "UPDATE runs SET execution_policy = $2 WHERE id = $1", source.ID, policy)
			require.NoError(t, err)

			run := awaitAnswer(t, application, project.request("check", commit, false))

			require.Nil(t, run.AnsweredFrom)
			require.Equal(t, 1, jobsOf(application, run.ID))
		})
	}
}

func TestAPushedTreeIsCheckedOutAtItsSnapshotWhateverItsParent(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	project := newAnswerProject(t, application)
	push := func(commit string, fresh bool) uuid.UUID {
		request := api.RequestRunRequest{Project: "builder", Recipe: "check"}
		if fresh {
			request.Fresh = &fresh
		}
		requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), request, nil)
		require.NoError(t, err)
		output, err := project.caller.Push(application.Server.URL+"/git/builder.git", requested.ID.String(), *requested.PushToken, commit+":"+requested.RefName)
		require.NoError(t, err, output)
		return requested.ID
	}
	project.caller.Write("main.go", "package main\n")
	snapshot := project.caller.Snapshot() // parentless, as a base must be (B68)
	tree := project.caller.Git("rev-parse", snapshot+"^{tree}")
	base, err := application.Execution.Remote.SnapshotCommit(t.Context(), project.id, tree) // P(T), B67
	require.NoError(t, err)
	write := exec.CommandContext(t.Context(), "git", "-C", project.caller.Directory, "hash-object", "-w", "-t", "commit", "--stdin")
	write.Stdin = bytes.NewReader(gitclient.BaseCommit(tree))
	written, err := write.Output()
	require.NoError(t, err)
	require.Equal(t, base, strings.TrimSpace(string(written)))
	onParent := project.caller.Git("commit-tree", tree, "-p", base, "-m", "the same tree on the first run's base")

	first := awaitAnswer(t, application, push(snapshot, false))
	require.Nil(t, first.AnsweredFrom)
	require.Equal(t, base, first.WorkspaceCommit, "the workspace sits at P(T), not at the pushed commit")

	// the same tree on the first run's base (B68): another pushed commit, the same workspace
	second := awaitAnswer(t, application, push(onParent, false))
	require.Equal(t, onParent, second.Commit, "the pushed commit is recorded")
	require.Equal(t, &first.ID, second.AnsweredFrom, "the same tree pushed on another parent is the same workspace")
	require.Equal(t, base, second.WorkspaceCommit)

	executed := awaitAnswer(t, application, push(onParent, true))
	require.Nil(t, executed.AnsweredFrom)
	require.Equal(t, base, executed.WorkspaceCommit)
}

func TestARunAnEarlierAttemptDecidedIsNotLookedUp(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	project := newAnswerProject(t, application)
	commit := project.commit("package main\n")
	admin := asAdmin(t, application)
	source := project.request("check", commit, false)
	application.Execution.Executions.Execute(t.Context(), source)
	executed, err := application.Runs.ByID(t.Context(), source)
	require.NoError(t, err)
	require.Equal(t, model.VerdictGreen, executed.Verdict)

	run, err := application.Runs.ByID(t.Context(), project.request("check", commit, false))
	require.NoError(t, err)
	directory := application.Execution.Logs.Directory(run.ID)
	require.NoError(t, os.MkdirAll(directory, 0o750))
	kept, err := json.Marshal(model.Errored("the sandbox did not start: an earlier attempt"))
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(directory, "outcome.json"), kept, 0o600))

	require.False(t, application.Execution.Answers.Answer(admin, *run, claimed), "the earlier attempt's verdict stands (B66)")
	application.Execution.Executions.Execute(t.Context(), run.ID)
	finished, err := application.Runs.ByID(t.Context(), run.ID)
	require.NoError(t, err)
	require.Equal(t, model.VerdictErrored, finished.Verdict)
}

func TestAPanickingLookupStillLetsTheRunExecute(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	project := newAnswerProject(t, application)
	commit := project.commit("package main\n")
	application.Execution.Sandboxes.OnDigest(func(context.Context, string) { panic("the runtime client broke") })

	run := awaitExecution(t, application, project.request("check", commit, false))

	require.Equal(t, model.VerdictGreen, run.Verdict)
	require.Equal(t, 1, jobsOf(application, run.ID))
}

func TestTheAnswersAreCounted(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	project := newAnswerProject(t, application)
	commit := project.commit("package main\n")
	source := project.executed("check", commit)
	_, err := application.Pool.Exec(t.Context(), "UPDATE runs SET started_at = finished_at - interval '83 seconds' WHERE id = $1", source.ID)
	require.NoError(t, err)
	for range 2 {
		require.NotNil(t, awaitAnswer(t, application, project.request("check", commit, false)).AnsweredFrom)
	}
	require.Nil(t, awaitAnswer(t, application, project.request("check", commit, true)).AnsweredFrom, "a miss")

	problems, err := testutil.GatherAndLint(application.Execution.Metrics, "builder_runs_answered_total", "builder_runs_saved_seconds_total")
	require.NoError(t, err)
	require.Empty(t, problems)
	series, err := testutil.GatherAndCount(application.Execution.Metrics, "builder_runs_answered_total", "builder_runs_saved_seconds_total")
	require.NoError(t, err)
	require.Equal(t, 2, series, "one series each, no labels")
	require.InDelta(t, 2, counterValue(t, application, "builder_runs_answered_total"), 0)
	require.InDelta(t, 166, counterValue(t, application, "builder_runs_saved_seconds_total"), 0)
}

// counterValue is the value of the test application's counter named name.
func counterValue(t *testing.T, application *testapplication.Application, name string) float64 {
	t.Helper()
	families, err := application.Execution.Metrics.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() == name {
			return family.GetMetric()[0].GetCounter().GetValue()
		}
	}
	t.Fatalf("no metric %s", name)
	return 0
}

// A queued run whose log an earlier attempt began (the image's pull, then the server stopped
// before the start) is never answered: it executes, and its log goes on, the same for a reader
// that followed it early and one that resumes by offset (B72, B74).
func TestARunWithABegunLogExecutesAndItsLogGoesOn(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	project := newAnswerProject(t, application)
	commit := project.commit("package main\n")
	source := project.request("check", commit, false)
	application.Execution.Executions.Execute(t.Context(), source)
	run, err := application.Runs.ByID(t.Context(), project.request("check", commit, false))
	require.NoError(t, err)
	begun, err := application.Execution.Logs.Create(run.ID)
	require.NoError(t, err)
	_, err = io.WriteString(begun, "pulling the image\n")
	require.NoError(t, err)
	require.NoError(t, begun.Close()) // the server stopped
	early, err := application.Execution.LogService.Follow(t.Context(), run.ID)
	require.NoError(t, err)
	defer func() { require.NoError(t, early.Close()) }()

	require.False(t, application.Execution.Answers.Answer(asAdmin(t, application), *run, claimed), "an answer would be a second log")
	application.Execution.Executions.Execute(t.Context(), run.ID)

	executed, err := application.Runs.ByID(t.Context(), run.ID)
	require.NoError(t, err)
	require.Nil(t, executed.AnsweredFrom)
	require.Equal(t, "pulling the image\nok\n", readFrom(t, early, 0), "the early reader")
	require.Equal(t, "ok\n", readLogFrom(t, application, run.ID, int64(len("pulling the image\n"))), "a reader that resumes")
}

// A panic inside an execution leaves no writer open: the run's next attempt writes its log.
func TestAnExecutionThatPanickedLeavesTheLogToTheNextAttempt(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	project := newAnswerProject(t, application)
	run := project.request("check", project.commit("package main\n"), false)
	application.Execution.Sandboxes.OnCreate(func(model.Job) { panic("the runtime client broke") })
	func() {
		defer func() { require.NotNil(t, recover()) }()
		application.Execution.Executions.Execute(t.Context(), run)
	}()
	application.Execution.Sandboxes.OnCreate(func(model.Job) {})

	application.Execution.Executions.Execute(t.Context(), run)

	executed, err := application.Runs.ByID(t.Context(), run)
	require.NoError(t, err)
	require.Equal(t, model.VerdictGreen, executed.Verdict, "not errored: the log could be written")
}

// readFrom reads a log reader from offset to the log's end.
func readFrom(t *testing.T, reader *service.LogReader, offset int64) string {
	t.Helper()
	var read bytes.Buffer
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	for {
		size, complete, err := reader.Wait(ctx, offset)
		require.NoError(t, err)
		chunk := make([]byte, max(size-offset, 0))
		count := 0
		if len(chunk) > 0 { // a log without a file has nothing to read
			if count, err = reader.ReadAt(chunk, offset); count == 0 && errors.Is(err, io.EOF) {
				err = nil
			}
			require.NoError(t, err)
		}
		read.Write(chunk[:count])
		offset += int64(count)
		if complete && offset >= size {
			return read.String() + string(reader.Lacking(offset)) // as the stream sends it before its end
		}
	}
}

// readLogFrom reads a run's log from offset as the log stream serves it (B72).
func readLogFrom(t *testing.T, application *testapplication.Application, run uuid.UUID, offset int64) string {
	t.Helper()
	reader, err := application.Execution.LogService.Follow(t.Context(), run)
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()
	return readFrom(t, reader, offset)
}

// An answered run executed nothing: its stages end at its queue, the time to the answer is its
// record stage, and its fact and the Live figures say whose verdict it took and what it saved
// (B8, B41, B43, B74).
func TestAnAnsweredRunsStagesFactAndFigures(t *testing.T) {
	t.Parallel()
	// Today's figures, in a day around noon: two runs a few seconds apart never fall on two days.
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{TimeZone: testapplication.NoonZone(time.Now())})
	project := newAnswerProject(t, application)
	commit := project.commit("package main\n")
	source := project.executed("check", commit)
	figures, err := application.Client(t, testapplication.AdminKey).SubscribeRunFigures(t.Context(), apiclient.RunFiguresParameters{})
	require.NoError(t, err)

	answered := awaitAnswer(t, application, project.request("check", commit, false))
	require.Equal(t, &source.ID, answered.AnsweredFrom)
	require.Nil(t, answered.Stages.SlotGranted, "no slot")
	require.Nil(t, answered.Stages.CheckoutBegan, "no checkout")
	require.Nil(t, answered.Stages.CommandStarted, "no command")
	require.Nil(t, answered.Stages.LogBytes, "no log file")
	require.NotEmpty(t, answered.ServerVersion, "the answering server's")
	var stages []model.Stage
	for _, duration := range answered.StageDurations() {
		stages = append(stages, duration.Stage)
	}
	require.Equal(t, []model.Stage{model.StageIntake, model.StageRecord, model.StageTimeToVerdict}, stages,
		"a run with a ref, so no push: intake from its request to its queue, record from its queue to the answer")

	require.NoError(t, application.Facts.CatchUp(t.Context()))
	var replayed bool
	var answeredFrom uuid.UUID
	var savedSeconds int64
	var slot, command *int64
	require.NoError(t, application.Pool.QueryRow(t.Context(),
		"SELECT replayed, answered_from, saved_seconds, slot_milliseconds, command_milliseconds FROM run_facts WHERE run_id = $1", answered.ID).
		Scan(&replayed, &answeredFrom, &savedSeconds, &slot, &command))
	require.True(t, replayed)
	require.Equal(t, source.ID, answeredFrom)
	require.Equal(t, int64(*answered.SavedSeconds), savedSeconds)
	require.Nil(t, slot)
	require.Nil(t, command)

	bound := time.After(testapplication.AwaitDeadline)
	for {
		var pushed livewireclient.Push[api.RunFiguresItem]
		select {
		case next, open := <-figures:
			require.True(t, open, "the figures' subscription ended")
			pushed = next
		case <-bound:
			t.Fatalf("the figures never counted two green runs within %s", testapplication.AwaitDeadline)
		}
		require.NoError(t, pushed.Err)
		if pushed.Data.Green == 2 {
			require.Equal(t, int64(*answered.SavedSeconds), pushed.Data.SavedSeconds, "today's saved seconds are the answered runs'")
			return
		}
	}
}

// The lookup's event splits its duration into its steps (B99): the run's files, the key's commit
// and image digest, and the record's query; a lookup that found no source ends there.
func TestTheLookupsEventSplitsItsDuration(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	_, commit := project(t, application)
	run := requestRef(t, application, commit)
	looked := application.Events.AwaitFields(t, map[string]string{"name": "run.answer", "run.id": run.String()})
	steps, ok := looked["answer"].(map[string]any)["time"].(map[string]any)
	require.True(t, ok, "%v", looked)
	for _, step := range []string{"files", "commit", "digest", "record"} {
		spent, found := steps[step].(time.Duration)
		require.True(t, found, "%s in %v", step, steps)
		require.GreaterOrEqual(t, spent, time.Duration(0))
	}
	require.NotContains(t, steps, "finish", "no source, no answer written")
}

// answerSteps answers the step times on the lookup event of run.
func answerSteps(t *testing.T, application *testapplication.Application, run uuid.UUID) map[string]any {
	t.Helper()
	looked := application.Events.AwaitFields(t, map[string]string{"name": "run.answer", "run.id": run.String()})
	steps, ok := looked["answer"].(map[string]any)["time"].(map[string]any)
	require.True(t, ok, "%v", looked)
	return steps
}

// A lookup that ends at a step still says what it spent there, and nothing of a step it never
// took: each early end records its step's time before it judges the result (B99).
func TestALookupThatEndsAtAStepRecordsThatStep(t *testing.T) {
	t.Parallel()
	for name, testCase := range map[string]struct {
		// arrange makes the lookup end early and answers the run to look up and its claim.
		arrange       func(t *testing.T, application *testapplication.Application, project *answerProject) (model.Run, func() bool)
		recorded, not string
	}{
		"a log an earlier attempt began": {
			arrange: func(t *testing.T, application *testapplication.Application, project *answerProject) (model.Run, func() bool) {
				t.Helper()
				run := queuedRun(t, application, project, project.commit("package main\n"))
				begun, err := application.Execution.Logs.Create(run.ID)
				require.NoError(t, err)
				_, err = io.WriteString(begun, "pulling the image\n")
				require.NoError(t, err)
				require.NoError(t, begun.Close())
				return run, claimed
			},
			recorded: "files", not: "commit",
		},
		"the tree of a commit the repository lacks": {
			arrange: func(t *testing.T, application *testapplication.Application, project *answerProject) (model.Run, func() bool) {
				t.Helper()
				run := queuedRun(t, application, project, project.commit("package main\n"))
				run.Tree, run.Commit, run.Pushed = "", strings.Repeat("c", 40), false // a run with ref read before its intake
				return run, claimed
			},
			recorded: "tree", not: "commit",
		},
		"an image the runtime does not hold": {
			arrange: func(t *testing.T, application *testapplication.Application, project *answerProject) (model.Run, func() bool) {
				t.Helper()
				run := queuedRun(t, application, project, project.commit("package main\n"))
				application.Execution.Sandboxes.SetDigest(run.Image, "")
				return run, claimed
			},
			recorded: "digest", not: "record",
		},
		"a source whose log is gone": {
			arrange: func(t *testing.T, application *testapplication.Application, project *answerProject) (model.Run, func() bool) {
				t.Helper()
				commit := project.commit("package main\n")
				source := executedSource(t, application, project, commit)
				require.NoError(t, os.Remove(application.Execution.Logs.Path(source)))
				return queuedRun(t, application, project, commit), claimed
			},
			recorded: "source_log", not: "claim",
		},
		"a claim the deadline took": {
			arrange: func(t *testing.T, application *testapplication.Application, project *answerProject) (model.Run, func() bool) {
				t.Helper()
				commit := project.commit("package main\n")
				executedSource(t, application, project, commit)
				return queuedRun(t, application, project, commit), func() bool { return false }
			},
			recorded: "claim", not: "finish",
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
			project := newAnswerProject(t, application)
			run, claim := testCase.arrange(t, application, project)

			require.False(t, application.Execution.Answers.Answer(asAdmin(t, application), run, claim))
			steps := answerSteps(t, application, run.ID)
			require.Contains(t, steps, testCase.recorded, "the step it ended at")
			require.NotContains(t, steps, testCase.not, "a step it never took")
		})
	}
}

// queuedRun requests a run of commit and answers it as the record holds it, queued.
func queuedRun(t *testing.T, application *testapplication.Application, project *answerProject, commit string) model.Run {
	t.Helper()
	run, err := application.Runs.ByID(t.Context(), project.request("check", commit, false))
	require.NoError(t, err)
	return *run
}

// executedSource executes a run of commit to its green verdict on the idle application and
// answers its id: the source a later run's lookup finds.
func executedSource(t *testing.T, application *testapplication.Application, project *answerProject, commit string) uuid.UUID {
	t.Helper()
	source := project.request("check", commit, false)
	application.Execution.Executions.Execute(t.Context(), source)
	executed, err := application.Runs.ByID(t.Context(), source)
	require.NoError(t, err)
	require.Equal(t, model.VerdictGreen, executed.Verdict)
	return source
}

// An answered run's lookup records every step it took: its files, the key, the record, the
// source's log, the claim and the answer's write (B99).
func TestAnAnsweredLookupRecordsEveryStep(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	project := newAnswerProject(t, application)
	commit := project.commit("package main\n")
	project.executed("check", commit)
	answered := awaitAnswer(t, application, project.request("check", commit, false))

	steps := answerSteps(t, application, answered.ID)
	for _, step := range []string{"files", "commit", "digest", "record", "source_log", "claim", "finish"} {
		require.Contains(t, steps, step)
	}
}
