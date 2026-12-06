package service_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
)

// intake is a project with a waiting run whose push the tests land and take as the git remote
// would (Reconcile takes a push that landed, B66).
type intake struct {
	application *testapplication.Application
	project     uuid.UUID
	caller      *testapplication.Checkout
}

func newIntake(t *testing.T, bounds model.TreeBounds) *intake {
	t.Helper()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true, TreeBounds: bounds})
	projectID, _ := project(t, application)
	return &intake{application: application, project: projectID, caller: testapplication.NewCheckout(t)}
}

// take requests a run, pushes commit to its ref and takes the push under a wide event of its own,
// whose tree fields it answers with the run.
func (i *intake) take(t *testing.T, commit string) (*model.Run, map[string]any) {
	t.Helper()
	requested, err := i.application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	i.caller.Git("push", "--quiet", i.application.Execution.Remote.Path(i.project), commit+":"+requested.RefName)
	waiting, err := i.application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	we := wideevent.Begin(i.application.Events, "test.take")
	we.UUID("run.id", requested.ID)
	taken, err := i.application.Execution.Intake.Reconcile(wideevent.NewContext(t.Context(), we), *waiting)
	we.Emit()
	require.NoError(t, err)
	require.True(t, taken.Decided())
	run, err := i.application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	event := i.application.Events.AwaitFields(t, map[string]string{"name": "test.take", "run.id": requested.ID.String()})
	tree, _ := event["tree"].(map[string]any)
	return run, tree
}

// snapshot commits the working tree as the CLI does: on parent when it is given (a base the
// server advertises), else parentless.
func (i *intake) snapshot(t *testing.T, parent string) string {
	t.Helper()
	i.caller.Git("add", "-A")
	tree := i.caller.Git("write-tree")
	if parent == "" {
		return i.caller.Git("commit-tree", "-m", "builder snapshot", tree)
	}
	i.caller.Git("fetch", "--quiet", i.application.Execution.Remote.Path(i.project), parent)
	return i.caller.Git("commit-tree", "-p", parent, "-m", "builder snapshot", tree)
}

// base answers the commit of the run's base ref, or "" when it has none.
func (i *intake) base(t *testing.T, run uuid.UUID) string {
	t.Helper()
	var advertised strings.Builder
	require.NoError(t, i.application.Execution.Remote.Advertise(t.Context(), i.project, &advertised))
	name := " refs/bases/" + run.String()
	position := strings.Index(advertised.String(), name)
	if position < 40 {
		return ""
	}
	return advertised.String()[position-40 : position] // the object id before the ref's name
}

func (i *intake) walk(t *testing.T, tree string) model.TreeTotals {
	t.Helper()
	totals, err := i.application.Execution.Remote.Walk(t.Context(), i.project, tree, wideBounds)
	require.NoError(t, err)
	return totals
}

var wideBounds = model.TreeBounds{MaximumFiles: 100, MaximumBytes: 1 << 20}

func TestAPushIsCountedOnceAndBecomesABase(t *testing.T) {
	t.Parallel()
	intake := newIntake(t, wideBounds)
	intake.caller.Write("main.go", "package main\n")
	intake.caller.Write("a/b.txt", "b")

	run, event := intake.take(t, intake.snapshot(t, ""))

	require.Equal(t, model.RunStateQueued, run.State)
	require.Equal(t, &model.TreeTotals{Files: 2, Bytes: int64(len("package main\n") + 1)}, run.TreeTotals)
	require.Equal(t, "walk", event["count"], "a parentless snapshot is walked")
	require.NotEmpty(t, intake.base(t, run.ID), "a tree within the bounds becomes a base")
}

func TestAPushOnACountedBaseIsCountedByTheDifference(t *testing.T) {
	t.Parallel()
	intake := newIntake(t, wideBounds)
	intake.caller.Write("main.go", "package main\n")
	intake.caller.Write("old.txt", "goes")
	first, _ := intake.take(t, intake.snapshot(t, ""))
	parent := intake.base(t, first.ID)
	require.NotEmpty(t, parent)
	intake.caller.Git("rm", "--quiet", "-f", "old.txt")
	intake.caller.Write("main.go", "package main // changed\n")
	intake.caller.Write("new/file.txt", "new")

	second, event := intake.take(t, intake.snapshot(t, parent))

	require.Equal(t, "difference", event["count"])
	require.Equal(t, intake.walk(t, second.Tree), *second.TreeTotals, "the difference counts as the walk does")
	require.NotEmpty(t, intake.base(t, second.ID))
}

func TestAPushOnABaseNoRunCountedIsWalked(t *testing.T) {
	t.Parallel()
	intake := newIntake(t, wideBounds)
	intake.caller.Write("main.go", "package main\n")
	parentless := intake.snapshot(t, "")
	// A base from before W8c: the server's ref holds it, no run carries its tree's totals.
	intake.caller.Git("push", "--quiet", intake.application.Execution.Remote.Path(intake.project), parentless+":refs/bases/before")
	intake.caller.Write("more.txt", "more")

	run, event := intake.take(t, intake.snapshot(t, parentless))

	require.Equal(t, "walk", event["count"], "the fallback of B92")
	require.Equal(t, intake.walk(t, run.Tree), *run.TreeTotals)
}

func TestATreeOverABoundIsErroredBeforeItIsOfferedAndBecomesNoBase(t *testing.T) {
	t.Parallel()
	testCases := []struct {
		name    string
		prepare func(caller *testapplication.Checkout)
		summary string
	}{
		{
			name: "too many files",
			prepare: func(caller *testapplication.Checkout) {
				caller.Write("1", "1")
				caller.Write("2", "2")
				caller.Write("3", "3")
				caller.Git("add", "-A")
			},
			summary: model.ErrWorkspaceTooLarge.Error() + ": more than 2 files, at most 2 files of 1000 bytes",
		},
		{
			name: "too many bytes",
			prepare: func(caller *testapplication.Checkout) {
				caller.Write("large", strings.Repeat("l", 1001))
				caller.Git("add", "-A")
			},
			summary: model.ErrWorkspaceTooLarge.Error() + ": more than 1000 bytes, at most 2 files of 1000 bytes",
		},
		{
			name: "a submodule",
			prepare: func(caller *testapplication.Checkout) {
				caller.Write("main.go", "package main\n")
				caller.Git("add", "-A")
				caller.Git("update-index", "--add", "--cacheinfo", "160000,"+strings.Repeat("a", 40)+",vendor/sub")
			},
			summary: model.ErrSubmodules.Error(),
		},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			intake := newIntake(t, model.TreeBounds{MaximumFiles: 2, MaximumBytes: 1000})
			testCase.prepare(intake.caller)
			tree := intake.caller.Git("write-tree")
			commit := intake.caller.Git("commit-tree", "-m", "builder snapshot", tree)

			run, _ := intake.take(t, commit)

			require.Equal(t, model.RunStateFinished, run.State)
			require.Equal(t, model.VerdictErrored, run.Verdict)
			require.Equal(t, testCase.summary, run.Summary)
			require.NotNil(t, run.QueuedAt, "the run was queued, so its intake has its time")
			require.Nil(t, run.TreeTotals, "the walk stopped at the bound: the tree's totals are unknown, none stored")
			require.Empty(t, intake.base(t, run.ID), "a tree over the bounds never becomes a base")
			snapshot, err := intake.application.Execution.Remote.Snapshot(t.Context(), intake.project, run.ID)
			require.NoError(t, err)
			require.Equal(t, commit, snapshot.Commit, "its snapshot is kept, accepted")
			require.Empty(t, intake.application.Execution.Sandboxes.Jobs(), "never offered, never executed")
		})
	}
}

// takeRef requests a run with ref and takes its intake as the dispatcher would after the
// request's commit (B92).
func takeRef(t *testing.T, application *testapplication.Application, ref string) *model.Run {
	t.Helper()
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check", Ref: &ref}, nil)
	require.NoError(t, err)
	require.Equal(t, api.RunStateWaiting, requested.Run.State, "the request only inserts the run")
	waiting, err := application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	taken, err := application.Execution.Intake.Reconcile(t.Context(), *waiting)
	require.NoError(t, err)
	require.True(t, taken.Decided())
	run, err := application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	return run
}

func TestTheIntakeOfARunWithARefCountsItsCommitsTree(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true, TreeBounds: model.TreeBounds{MaximumFiles: 1, MaximumBytes: 1000}})
	projectID, within := project(t, application)
	caller := testapplication.NewCheckout(t)
	caller.Write("1", "1")
	caller.Write("2", "2")
	over := caller.Snapshot()
	caller.Git("push", "--quiet", application.Execution.Remote.Path(projectID), over+":refs/bases/over")

	queued := takeRef(t, application, within)
	require.Equal(t, model.RunStateQueued, queued.State)
	require.Equal(t, &model.TreeTotals{Files: 1, Bytes: int64(len("package main\n"))}, queued.TreeTotals)
	withinTree, err := application.Execution.Remote.TreeOf(t.Context(), projectID, within)
	require.NoError(t, err)
	require.Equal(t, withinTree, queued.Tree, "its tree is stored with its totals, for a child to reuse and the answer's key (B74)")
	require.False(t, queued.QueuedAt.Before(queued.CreatedAt))

	refused := takeRef(t, application, over)
	require.Equal(t, model.RunStateFinished, refused.State, "queued and finished in one transaction, never offered")
	require.Equal(t, model.VerdictErrored, refused.Verdict)
	require.Equal(t, model.ErrWorkspaceTooLarge.Error()+": more than 1 files, at most 1 files of 1000 bytes", refused.Summary)
	require.NotEmpty(t, refused.Tree)
	require.False(t, refused.FinishedAt.Before(*refused.QueuedAt), "queued, then finished")

	lacking := takeRef(t, application, strings.Repeat("c", 40))
	require.Equal(t, model.RunStateFinished, lacking.State, "errored at its intake (B69)")
	require.Equal(t, model.ErrCommitNotFound.Error(), lacking.Summary)
	require.Nil(t, lacking.TreeTotals)
	tree := takeRef(t, application, withinTree)
	require.Equal(t, model.ErrCommitNotFound.Error(), tree.Summary, "a tree is no commit")
	require.Empty(t, tree.Tree)
	repository := application.Execution.Remote.Path(projectID)
	caller.Git("-C", repository, "tag", "-a", "-m", "a tag", "v1", within)
	tag := takeRef(t, application, caller.Git("-C", repository, "rev-parse", "refs/tags/v1"))
	require.Equal(t, model.ErrCommitNotFound.Error(), tag.Summary, "a tag is no commit, though it names one")
}

// A pushed tree that repeats a subtree into 10^12 files is refused at the bound in well under a
// second, and its run ends errored, never waiting (Codex's review of W8c, B92).
func TestATreeThatExpandsWithoutBoundIsRefusedAtTheBound(t *testing.T) {
	t.Parallel()
	intake := newIntake(t, model.TreeBounds{MaximumFiles: 10000, MaximumBytes: 1 << 30})
	below := intake.caller.GitInput("x", "hash-object", "-w", "--stdin")
	mode, kind := "100644", "blob"
	for range 4 {
		var entries strings.Builder
		for index := range 1000 {
			fmt.Fprintf(&entries, "%s %s %s\t%04d\n", mode, kind, below, index)
		}
		below = intake.caller.GitInput(entries.String(), "mktree")
		mode, kind = "040000", "tree"
	}
	commit := intake.caller.Git("commit-tree", "-m", "builder snapshot", below)

	run, _ := intake.take(t, commit)

	// A walk of all 10^12 files would never end: only a count that stops at the bound answers
	// "more than 10000 files"; one that went on would end at the count timeout instead, with the
	// summary of a count out of time.
	require.Equal(t, model.RunStateFinished, run.State)
	require.Equal(t, model.ErrWorkspaceTooLarge.Error()+": more than 10000 files, at most 10000 files of 1073741824 bytes", run.Summary)
}

func TestTheIntakeTimesOfARefusedPushKeepTheirOrder(t *testing.T) {
	t.Parallel()
	intake := newIntake(t, model.TreeBounds{MaximumFiles: 1, MaximumBytes: 1000})
	intake.caller.Write("1", "1")
	intake.caller.Write("2", "2")

	run, _ := intake.take(t, intake.snapshot(t, ""))

	require.Equal(t, model.RunStateFinished, run.State)
	require.False(t, run.QueuedAt.Before(run.CreatedAt), "requested, then queued")
	require.False(t, run.FinishedAt.Before(*run.QueuedAt), "queued, then finished")
}

// A server that stopped after it moved a snapshot to refs/accepted with its base, before it
// decided the run, leaves a waiting run: the next reconciliation takes it from there (B66, B92).
func TestAWaitingRunWhoseSnapshotWasAcceptedIsTaken(t *testing.T) {
	t.Parallel()
	intake := newIntake(t, wideBounds)
	intake.caller.Write("main.go", "package main\n")
	commit := intake.snapshot(t, "")
	requested, err := intake.application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	intake.caller.Git("push", "--quiet", intake.application.Execution.Remote.Path(intake.project), commit+":"+requested.RefName)
	snapshot, err := intake.application.Execution.Remote.Snapshot(t.Context(), intake.project, requested.ID)
	require.NoError(t, err)
	require.NoError(t, intake.application.Execution.Remote.Accept(t.Context(), intake.project, requested.ID, snapshot, true))
	waiting, err := intake.application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateWaiting, waiting.State)

	taken, err := intake.application.Execution.Intake.Reconcile(t.Context(), *waiting)

	require.NoError(t, err)
	require.True(t, taken.Decided())
	queued, err := intake.application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateQueued, queued.State)
	require.Equal(t, commit, queued.Commit)
	require.NotEmpty(t, intake.base(t, requested.ID), "its tree became a base")
}

// A base counted under wider bounds is no reason to refuse a child within the bounds of the
// moment: the difference against it fails on the old side, and the child is walked instead
// (review of W8c, B92).
func TestAChildOfABaseOverTheBoundsOfTheMomentIsWalked(t *testing.T) {
	t.Parallel()
	bounds := model.TreeBounds{MaximumFiles: 10, MaximumBytes: 1 << 20}
	intake := newIntake(t, bounds)
	intake.caller.Write("keep", "k")
	for index := range 30 {
		intake.caller.Write(fmt.Sprintf("big/%02d", index), "b")
	}
	base := intake.snapshot(t, "")
	baseTree := intake.caller.Git("rev-parse", base+"^{tree}")
	intake.caller.Git("push", "--quiet", intake.application.Execution.Remote.Path(intake.project), base+":refs/bases/wide")
	// its totals, stored when the bound was wider
	wide, err := intake.application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	_, err = intake.application.Runs.Queue(t.Context(), wide.ID, model.Snapshot{Commit: base, Tree: baseTree}, model.TreeTotals{Files: 31, Bytes: 31}, model.Stages{})
	require.NoError(t, err)
	intake.caller.Git("rm", "--quiet", "-r", "-f", "big")
	child := intake.snapshot(t, base)

	run, event := intake.take(t, child)

	require.Equal(t, model.RunStateQueued, run.State, "within the bounds of the moment")
	require.Equal(t, &model.TreeTotals{Files: 1, Bytes: 1}, run.TreeTotals)
	require.Equal(t, "walk", event["count"])
	require.Contains(t, event["difference_error"], "the base tree is not within the bounds")
}

// A name over 255 bytes, which no workspace can hold, is refused at intake, before git would
// inflate listings of such names (B92); 255 bytes are taken.
func TestANameOverAFileSystemsBoundIsRefusedAtIntake(t *testing.T) {
	t.Parallel()
	intake := newIntake(t, wideBounds)
	blob := intake.caller.GitInput("x", "hash-object", "-w", "--stdin")
	for name, length := range map[string]int{"taken": model.MaximumNameBytes, "refused": model.MaximumNameBytes + 1} {
		intake.caller.Git("read-tree", "--empty")
		intake.caller.Git("update-index", "--add", "--cacheinfo", "100644,"+blob+","+strings.Repeat("n", length))
		commit := intake.caller.Git("commit-tree", "-m", "builder snapshot", intake.caller.Git("write-tree"))

		run, _ := intake.take(t, commit)

		if name == "taken" {
			require.Equal(t, model.RunStateQueued, run.State, name)
			continue
		}
		require.Equal(t, model.RunStateFinished, run.State, name)
		require.Equal(t, model.VerdictErrored, run.Verdict)
		require.Equal(t, model.CutName().Error(), run.Summary)
	}
}
