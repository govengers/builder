package service_test

import (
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
	require.True(t, taken)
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
	totals, err := i.application.Execution.Remote.Walk(t.Context(), i.project, tree)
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
			summary: model.ErrWorkspaceTooLarge.Error() + ": 3 files of 3 bytes, at most 2 files of 1000 bytes",
		},
		{
			name: "too many bytes",
			prepare: func(caller *testapplication.Checkout) {
				caller.Write("large", strings.Repeat("l", 1001))
				caller.Git("add", "-A")
			},
			summary: model.ErrWorkspaceTooLarge.Error() + ": 1 files of 1001 bytes, at most 2 files of 1000 bytes",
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
			require.NotNil(t, run.TreeTotals)
			require.Empty(t, intake.base(t, run.ID), "a tree over the bounds never becomes a base")
			snapshot, err := intake.application.Execution.Remote.Snapshot(t.Context(), intake.project, run.ID)
			require.NoError(t, err)
			require.Equal(t, commit, snapshot.Commit, "its snapshot is kept, accepted")
			require.Empty(t, intake.application.Execution.Sandboxes.Jobs(), "never offered, never executed")
		})
	}
}

func TestARunWithARefIsCountedAtItsRequest(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true, TreeBounds: model.TreeBounds{MaximumFiles: 1, MaximumBytes: 1000}})
	projectID, within := project(t, application)
	caller := testapplication.NewCheckout(t)
	caller.Write("1", "1")
	caller.Write("2", "2")
	over := caller.Snapshot()
	caller.Git("push", "--quiet", application.Execution.Remote.Path(projectID), over+":refs/bases/over")

	queued, err := application.Runs.ByID(t.Context(), requestRef(t, application, within))
	require.NoError(t, err)
	require.Equal(t, model.RunStateQueued, queued.State)
	require.Equal(t, &model.TreeTotals{Files: 1, Bytes: int64(len("package main\n"))}, queued.TreeTotals)
	withinTree, err := application.Execution.Remote.TreeOf(t.Context(), projectID, within)
	require.NoError(t, err)
	require.Equal(t, withinTree, queued.Tree, "its tree is stored with its totals, for a child to reuse")
	require.False(t, queued.QueuedAt.Before(queued.CreatedAt))

	refused, err := application.Runs.ByID(t.Context(), requestRef(t, application, over))
	require.NoError(t, err)
	require.Equal(t, model.RunStateFinished, refused.State, "refused in the request's transaction, never offered")
	require.Equal(t, model.VerdictErrored, refused.Verdict)
	require.Contains(t, refused.Summary, model.ErrWorkspaceTooLarge.Error())
	require.NotEmpty(t, refused.Tree)
	require.False(t, refused.QueuedAt.Before(refused.CreatedAt), "requested, then queued")
	require.False(t, refused.FinishedAt.Before(*refused.QueuedAt), "queued, then finished")

	lacking, err := application.Runs.ByID(t.Context(), requestRef(t, application, strings.Repeat("c", 40)))
	require.NoError(t, err)
	require.Equal(t, model.RunStateQueued, lacking.State, "a commit the repository lacks is the execution's errored (B69)")
	require.Nil(t, lacking.TreeTotals)

	// A tree's id is no commit (B69): uncounted, as a commit the repository lacks.
	tree, err := application.Runs.ByID(t.Context(), requestRef(t, application, withinTree))
	require.NoError(t, err)
	require.Equal(t, model.RunStateQueued, tree.State)
	require.Nil(t, tree.TreeTotals)
	require.Empty(t, tree.Tree)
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
	require.True(t, taken)
	queued, err := intake.application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateQueued, queued.State)
	require.Equal(t, commit, queued.Commit)
	require.NotEmpty(t, intake.base(t, requested.ID), "its tree became a base")
}
