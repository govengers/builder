package service_test

import (
	"context"
	"io"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// partID tells the parts of the split runs apart, which run the same commands.
type partID struct {
	parent uuid.UUID
	name   string
	shard  model.Shard
}

// startedPart is a part that executes: which one, and its end as the test says.
type startedPart struct {
	run    uuid.UUID
	finish func(green bool)
}

// which reads of the record which part the run is.
func (q splitQueue) which(t *testing.T, part startedPart) partID {
	t.Helper()
	run, err := q.application.Runs.ByID(t.Context(), part.run)
	require.NoError(t, err)
	require.NotNil(t, run.ParentRun)
	return partID{parent: *run.ParentRun, name: run.Part, shard: run.Shard}
}

// splitQueue is an application with a project limited to one run at once, whose split runs have
// the parts lint and unit, the latter in two shards, on one of the executors.
type splitQueue struct {
	application *testapplication.Application
	project     uuid.UUID
	commit      string
	next        func() startedPart
	// walk has the dispatch look at what waits once more, nil where it gives out as it takes up.
	walk func()
}

func limitedSplit(t *testing.T, application *testapplication.Application) (uuid.UUID, string) {
	t.Helper()
	projectID, commit := splitProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "unit", Shards: new(2)})
	limitToOne(t, application, "builder")
	require.Eventually(t, func() bool { return application.Execution.Dispatcher.LimitOf(projectID) == 1 }, 10*time.Second, 5*time.Millisecond)
	return projectID, commit
}

// anotherTree is a commit of the project with a tree of its own, so nothing answers it.
func (q splitQueue) anotherTree(t *testing.T) string {
	t.Helper()
	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", "package other\n")
	commit := caller.Snapshot()
	caller.Git("push", "--quiet", q.application.Execution.Remote.Path(q.project), commit+":refs/bases/other")
	return commit
}

func splitOnServer(t *testing.T) splitQueue {
	t.Helper()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Slots: 3})
	type job struct {
		run   uuid.UUID
		green chan bool
	}
	jobs := make(chan job, 16)
	application.Execution.Sandboxes.SetScript(func(ctx context.Context, started model.Job, _ io.Writer) model.Termination {
		running := job{run: started.Run, green: make(chan bool, 1)}
		jobs <- running
		select {
		case green := <-running.green:
			if !green {
				return model.Termination{Kind: model.TerminationExited, ExitCode: 1}
			}
			return model.Termination{Kind: model.TerminationExited}
		case <-ctx.Done():
			return model.Termination{Kind: model.TerminationCancelled}
		}
	})
	project, commit := limitedSplit(t, application)
	return splitQueue{application: application, project: project, commit: commit, next: func() startedPart {
		running := testapplication.Receive(t, jobs, testapplication.AwaitDeadline, "jobs")
		return startedPart{run: running.run, finish: func(green bool) { running.green <- green }}
	}}
}

func splitOnAgent(t *testing.T) splitQueue {
	t.Helper()
	application := onAgents(t)
	agent := connectAnswerAgent(t, application, "agent-1")
	agent.Capacity(3, 3, 0)
	project, commit := limitedSplit(t, application)
	agent.report(t, application, project, digestOfTests) // what a part on record needs to answer the next
	free := func(slots int, seen int64) {
		agent.Capacity(3, slots, seen)
		agent.AwaitTaken()
	}
	var seen int64
	walk := func() { free(2, seen) }
	return splitQueue{application: application, project: project, commit: commit, walk: walk, next: func() startedPart {
		var assign protocol.Assign
		agent.Read(protocol.TypeAssign, &assign)
		seen = assign.Seq
		agent.Capacity(3, 2, seen)
		return startedPart{run: assign.Assignment, finish: func(green bool) {
			exit, verdict := 0, "green"
			if !green {
				exit, verdict = 1, "red"
			}
			agent.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: assign.Assignment, Fence: assign.Fence})
			agent.Send(protocol.Finished{
				Type: protocol.TypeFinished, Assignment: assign.Assignment, Fence: assign.Fence, Digest: digestOfTests,
				Outcome: protocol.Outcome{Verdict: verdict, ExitCode: &exit},
			})
			agent.Capacity(3, 3, assign.Seq)
		}}
	}}
}

var splitExecutors = map[string]func(t *testing.T) splitQueue{"server": splitOnServer, "agent": splitOnAgent}

// one is the next part that starts; nothing else of the project runs beside it.
func (q splitQueue) one(t *testing.T) startedPart {
	t.Helper()
	part := q.next()
	record := func(state model.RunState) (parts int) {
		require.NoError(t, q.application.Pool.QueryRow(t.Context(),
			"SELECT count(*) FROM runs WHERE parent_run IS NOT NULL AND state = $1", state).Scan(&parts))
		return parts
	}
	// Once every part the record shows queued waits in the dispatcher, each walk from here on has
	// them to choose from: a part given out beside this one is recorded running by then.
	allWaiting := func() {
		require.Eventually(t, func() bool {
			_, waiting := q.application.Execution.Dispatcher.Counts()
			return waiting == record(model.RunStateQueued)
		}, testapplication.AwaitDeadline, 5*time.Millisecond)
	}
	allWaiting()
	if q.walk != nil {
		q.walk() // the last part may have been queued here ahead of its own walk
		allWaiting()
	}
	require.Equal(t, 1, record(model.RunStateRunning), "never two parts at once")
	return part
}

func TestASplitRunOfAProjectLimitedToOneRunsItsPartsOneByOne(t *testing.T) {
	t.Parallel()
	for name, executor := range splitExecutors {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			queue := executor(t)
			id := requestRef(t, queue.application, queue.commit)
			for range 3 {
				queue.one(t).finish(true)
			}
			require.Equal(t, model.VerdictGreen, awaitEnd(t, queue.application, id).Verdict)
		})
	}
}

// With one part answered from the record a split run still takes its turns one by one, and so
// does a second split run that waits behind it.
func TestSplitRunsWithAnsweredPartsTakeTheirTurnsOneByOne(t *testing.T) {
	t.Parallel()
	for name, executor := range splitExecutors {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			queue := executor(t)
			// lint ends green and is on record; the run is cancelled before a shard ends.
			cancelled := requestRef(t, queue.application, queue.commit)
			queue.one(t).finish(true)
			queue.one(t)
			_, err := queue.application.Client(t, testapplication.AdminKey).CancelRun(t.Context(), apiclient.CancelRunParameters{ID: cancelled}, nil)
			require.NoError(t, err)
			awaitEnd(t, queue.application, cancelled)
			queue.awaitNothingLeft(t, cancelled)

			answered := requestRef(t, queue.application, queue.commit)
			running := queue.one(t)
			// An assign of a shard of the cancelled run may still be on its way to the test.
			for queue.which(t, running).parent == cancelled {
				running = queue.one(t)
			}
			behind := requestRef(t, queue.application, queue.anotherTree(t))
			first, second := model.Shard{Index: 1, Total: 2}, model.Shard{Index: 2, Total: 2}
			// lint is answered from the record; the run behind has another tree and follows.
			for index, expected := range []partID{
				{answered, "unit", first},
				{answered, "unit", second},
				{behind, "lint", model.Shard{}},
				{behind, "unit", first},
				{behind, "unit", second},
			} {
				if index > 0 {
					running = queue.one(t)
				}
				require.Equal(t, expected, queue.which(t, running), "part %d", index)
				running.finish(true)
			}
			require.Equal(t, model.VerdictGreen, awaitEnd(t, queue.application, answered).Verdict)
			require.Equal(t, model.VerdictGreen, awaitEnd(t, queue.application, behind).Verdict)
		})
	}
}

// awaitNothingLeft waits until the parts of a cancelled split run ended and nothing executes or
// waits.
func (q splitQueue) awaitNothingLeft(t *testing.T, cancelled uuid.UUID) {
	t.Helper()
	require.Eventually(t, func() bool {
		client := q.application.Client(t, testapplication.AdminKey)
		parts, err := client.GetRunParts(context.WithoutCancel(t.Context()), apiclient.RunPartsParameters{ID: cancelled})
		if err != nil || slices.ContainsFunc(parts.Items, func(part api.RunItem) bool {
			return part.State != api.RunStateFinished && part.State != api.RunStateCancelled
		}) {
			return false
		}
		executing, waiting := q.application.Execution.Dispatcher.Counts()
		return executing == 0 && waiting == 0
	}, testapplication.AwaitDeadline, 20*time.Millisecond)
}

// A cancelled split run leaves none of its parts in the queue or in its project's count.
func TestACancelledSplitRunLeavesNothingInTheQueueOrTheCount(t *testing.T) {
	t.Parallel()
	for name, executor := range splitExecutors {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			queue := executor(t)
			id := requestRef(t, queue.application, queue.commit)
			queue.one(t)
			_, err := queue.application.Client(t, testapplication.AdminKey).CancelRun(t.Context(), apiclient.CancelRunParameters{ID: id}, nil)
			require.NoError(t, err)

			require.Eventually(t, func() bool {
				executing, waiting := queue.application.Execution.Dispatcher.Counts()
				return executing == 0 && waiting == 0
			}, testapplication.AwaitDeadline, 20*time.Millisecond)
		})
	}
}
