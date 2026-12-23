package service_test

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
)

// A part with inputs judges the tree of what they name, at that tree's commit, pinned for the
// part: a change outside answers it from the record, a change inside executes it, and inputs that
// name nothing are red without executing.
func TestAPartWithInputsJudgesOnlyWhatTheyName(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	project, _ := splitProject(t, application,
		api.RecipePart{Name: "ui", Inputs: []string{"ui/...", "run.sh"}},
		api.RecipePart{Name: "all"},
		api.RecipePart{Name: "gone", Inputs: []string{"missing/..."}},
	)
	client := application.Client(t, testapplication.AdminKey)
	caller := testapplication.NewCheckout(t)
	caller.Write("ui/src/app.ts", "app\n")
	caller.Write("run.sh", "exit 0\n")
	require.NoError(t, os.Chmod(filepath.Join(caller.Directory, "run.sh"), 0o700)) //nolint:gosec // G302: an executable of the tree
	require.NoError(t, os.Symlink("src/app.ts", filepath.Join(caller.Directory, "ui/link")))
	caller.Write("main.go", "package main\n")
	push := func() (model.Run, map[string]model.Run) {
		requested, err := client.RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
		require.NoError(t, err)
		output, err := caller.Push(application.Server.URL+"/git/builder.git", requested.ID.String(), *requested.PushToken, caller.Snapshot()+":"+requested.RefName)
		require.NoError(t, err, output)
		run := awaitEnd(t, application, requested.ID)
		return run, partsOfRun(t, application, run.ID)
	}
	repository := application.Execution.Remote.Path(project)
	listing := func(revision string) string {
		return caller.Git("--git-dir="+repository, "ls-tree", "-r", "--format=%(objectmode) %(path)", revision)
	}

	run, parts := push()

	require.Equal(t, model.VerdictRed, run.Verdict, logOf(t, application, run.ID))
	require.Equal(t, "1 of 3 parts red: gone", run.Summary)
	require.Equal(t, model.SummaryNoInputs, parts["gone"].Summary)
	require.Nil(t, parts["gone"].StartedAt)
	ui := parts["ui"]
	require.Equal(t, model.VerdictGreen, ui.Verdict)
	require.Equal(t, "100755 run.sh\n120000 ui/link\n100644 ui/src/app.ts", listing(ui.Tree))
	workspace, err := application.Execution.Remote.SnapshotCommitID(ui.Tree)
	require.NoError(t, err)
	require.Equal(t, workspace, ui.Commit)
	require.Equal(t, ui.Commit, caller.Git("--git-dir="+repository, "rev-parse", "refs/pins/"+ui.ID.String()))
	require.Equal(t, int64(3), ui.TreeTotals.Files)
	require.Equal(t, run.Tree, parts["all"].Tree)

	caller.Write("main.go", "package main // changed\n")
	_, parts = push()
	require.NotNil(t, parts["ui"].AnsweredFrom, "a change outside its inputs")
	require.Equal(t, ui.Tree, parts["ui"].Tree)
	require.Nil(t, parts["all"].AnsweredFrom)

	caller.Write("ui/src/app.ts", "changed\n")
	_, parts = push()
	require.Nil(t, parts["ui"].AnsweredFrom, "a change inside its inputs")
	require.NotEqual(t, ui.Tree, parts["ui"].Tree)
}

// A run with ref cuts its parts from the ref's tree; the shards of a part judge one cut tree, each
// under a pin of its own, which goes with the run's files.
func TestARefRunsShardsShareOneCutTreeAndDropTheirPins(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	project, seed := splitProject(t, application, api.RecipePart{Name: "go", Inputs: []string{"main.go"}, Shards: new(2)}, api.RecipePart{Name: "all"})
	repository := application.Execution.Remote.Path(project)
	caller := testapplication.NewCheckout(t)
	caller.Git("fetch", "--quiet", repository, "refs/bases/seed")
	caller.Git("checkout", "--quiet", seed, "--", "main.go")
	caller.Write("notes.txt", "outside the inputs\n")
	commit := caller.Snapshot()
	caller.Git("push", "--quiet", repository, commit+":refs/bases/two-files")

	run := awaitEnd(t, application, requestRef(t, application, commit))

	require.Equal(t, model.VerdictGreen, run.Verdict, logOf(t, application, run.ID))
	parts := partsOfRun(t, application, run.ID)
	first, second := parts["go 1/2"], parts["go 2/2"]
	require.Equal(t, commit, parts["all"].Commit)
	require.NotEqual(t, run.Tree, first.Tree)
	require.Equal(t, "main.go", caller.Git("--git-dir="+repository, "ls-tree", "--name-only", first.Tree))
	require.Equal(t, first.Tree, second.Tree)
	require.Equal(t, first.Commit, second.Commit)
	pins := func() string {
		return caller.Git("--git-dir="+repository, "for-each-ref", "--format=%(refname)", "refs/pins")
	}
	for _, shard := range []model.Run{first, second} {
		require.Contains(t, pins(), "refs/pins/"+shard.ID.String())
	}

	_, err := application.Pool.Exec(t.Context(), "UPDATE run_files SET ended_at = now() - interval '40 days'")
	require.NoError(t, err)
	require.NoError(t, application.Execution.Housekeeping.Pass(t.Context()))
	for _, shard := range []model.Run{first, second} {
		require.NotContains(t, pins(), shard.ID.String())
	}
}

// A part with inputs runs in a workspace without the other files: a command that reads one of them
// fails, and the split run takes its exit code, not the empty one of a part before it that never ran.
func TestACommandThatReadsAnUndeclaredFileFails(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	project, _ := splitProject(t, application,
		api.RecipePart{Name: "gone", Inputs: []string{"missing/..."}},
		api.RecipePart{Name: "narrow", Inputs: []string{"notes.txt"}},
		api.RecipePart{Name: "all"},
	)
	reads := func(_ context.Context, job model.Job, _ io.Writer) model.Termination {
		if _, err := os.ReadFile(filepath.Join(job.Workspace, "main.go")); err != nil {
			return testapplication.Exits("", 17)(context.Background(), job, io.Discard)
		}
		return testapplication.Exits("", 0)(context.Background(), job, io.Discard)
	}
	application.Execution.Sandboxes.SetScript(reads)
	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", "package main\n")
	caller.Write("notes.txt", "declared\n")
	commit := caller.Snapshot()
	caller.Git("push", "--quiet", application.Execution.Remote.Path(project), commit+":refs/bases/two-files")

	run := awaitEnd(t, application, requestRef(t, application, commit))

	parts := partsOfRun(t, application, run.ID)
	require.Equal(t, model.VerdictRed, parts["narrow"].Verdict, logOf(t, application, run.ID))
	require.Equal(t, model.VerdictGreen, parts["all"].Verdict)
	require.Equal(t, new(17), run.ExitCode)
}

// The cut of the parts' inputs counts against a push's duration (B66, B141): a push that runs
// over while it is cut is cancelled, not queued.
func TestAPushThatRunsOverDuringTheCutIsNotQueued(t *testing.T) {
	t.Parallel()
	var passed atomic.Int64
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		Now:          func() time.Time { return time.Now().Add(time.Duration(passed.Load())) },
		IntakeRemote: func(remote *git.Repositories) service.Remote { return slowCut{remote, &passed} },
	})
	splitProject(t, application, api.RecipePart{Name: "go", Inputs: []string{"main.go"}})
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", "package main\n")

	output, err := caller.Push(application.Server.URL+"/git/builder.git", requested.ID.String(), *requested.PushToken, caller.Snapshot()+":"+requested.RefName)
	require.NoError(t, err, output) // git's status says the pack arrived, the run says the rest

	run := awaitEnd(t, application, requested.ID)
	require.Equal(t, model.RunStateCancelled, run.State)
	require.Nil(t, run.QueuedAt)
	require.Empty(t, partsOfRun(t, application, run.ID))
}

// slowCut is a remote whose cut takes longer than a push may.
type slowCut struct {
	*git.Repositories
	passed *atomic.Int64
}

func (s slowCut) Cut(ctx context.Context, project uuid.UUID, tree string, keeps []func(string) bool) ([]model.CutTree, error) {
	s.passed.Store(int64(service.PushDuration + time.Minute))
	return s.Repositories.Cut(ctx, project, tree, keeps)
}

// A cut that fails for a passing reason leaves the run waiting with its pushed ref, and the next
// try takes it as after a restart, with every part (B141).
func TestARunWhoseCutFailedIsTakenAgainWithAllItsParts(t *testing.T) {
	t.Parallel()
	var failed atomic.Bool
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		IntakeRemote: func(remote *git.Repositories) service.Remote {
			return failingCut{Repositories: remote, failed: &failed}
		},
	})
	splitProject(t, application, api.RecipePart{Name: "go", Inputs: []string{"main.go"}}, api.RecipePart{Name: "all"})
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", "package main\n")
	_, _ = caller.Push(application.Server.URL+"/git/builder.git", requested.ID.String(), *requested.PushToken, caller.Snapshot()+":"+requested.RefName)
	require.True(t, failed.Load(), "the cut failed")
	waiting, err := application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateWaiting, waiting.State)

	_, err = application.Execution.Intake.Reconcile(t.Context(), *waiting)
	require.NoError(t, err)

	run := awaitEnd(t, application, requested.ID)
	require.Equal(t, model.VerdictGreen, run.Verdict, logOf(t, application, run.ID))
	require.Len(t, partsOfRun(t, application, run.ID), 2)
}

// failingCut is a remote whose first cut fails, after during ran.
type failingCut struct {
	*git.Repositories
	failed *atomic.Bool
}

func (f failingCut) Cut(ctx context.Context, project uuid.UUID, tree string, keeps []func(string) bool) ([]model.CutTree, error) {
	if !f.failed.Swap(true) {
		return nil, errors.New("the disk is full")
	}
	return f.Repositories.Cut(ctx, project, tree, keeps)
}

// A part whose inputs match nothing is ended as it is queued, so no finish of it follows: the
// split run is settled all the same, and its closing part (B140) never starts, also when no part
// is left that runs.
func TestAPartThatMatchedNothingKeepsTheClosingPartFromRunning(t *testing.T) {
	t.Parallel()
	missing := []string{"missing/..."}
	for name, test := range map[string]struct {
		parts   []api.RecipePart
		summary string
	}{
		"beside a part that runs": {
			[]api.RecipePart{{Name: "unit"}, {Name: "gone", Inputs: missing}},
			"closing not run: gone is red; 1 of 2 parts red: gone",
		},
		"every part": {
			[]api.RecipePart{{Name: "gone", Inputs: missing}, {Name: "lost", Inputs: missing}},
			"closing not run: gone is red; 2 of 2 parts red: gone, lost",
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			application := testapplication.New(t, postgres)
			commit := closingProject(t, application, test.parts...)

			id := requestRef(t, application, commit)
			run := awaitEnd(t, application, id)

			require.Equal(t, model.VerdictRed, run.Verdict, logOf(t, application, id))
			require.Equal(t, test.summary, run.Summary)
			require.Len(t, partsOfRun(t, application, id), 2, "no closing part is queued")
			require.Contains(t, logOf(t, application, id), "[builder] closing not run: gone is red\n")
		})
	}
}

// The closing part (B140) runs on the run's whole tree, at its commit, also when the first
// declared part judges a cut one.
func TestTheClosingPartRunsOnTheWholeTree(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	project, _ := seededClosingProject(t, application, api.RecipePart{Name: "ui", Inputs: []string{"notes.txt"}}, api.RecipePart{Name: "all"})
	// the closing command needs a file the first part's inputs leave out
	application.Execution.Sandboxes.SetScript(byPart(map[string]testapplication.Script{"cover": func(ctx context.Context, job model.Job, log io.Writer) model.Termination {
		if _, err := os.ReadFile(filepath.Join(job.Workspace, "main.go")); err != nil {
			return testapplication.Exits("", 17)(ctx, job, log)
		}
		return testapplication.Exits("", 0)(ctx, job, log)
	}}))
	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", "package main\n")
	caller.Write("notes.txt", "declared\n")
	commit := caller.Snapshot()
	caller.Git("push", "--quiet", application.Execution.Remote.Path(project), commit+":refs/bases/two-files")

	run := awaitEnd(t, application, requestRef(t, application, commit))

	require.Equal(t, model.VerdictGreen, run.Verdict, logOf(t, application, run.ID))
	parts := partsOfRun(t, application, run.ID)
	require.NotEqual(t, run.Tree, parts["ui"].Tree)
	closing := parts["closing"]
	require.Equal(t, run.Tree, closing.Tree)
	require.Equal(t, commit, closing.Commit)
}
