package service_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
)

// catchUp is a new leader's catch-up over the record and the repositories of kept's application.
func (k *keeping) catchUp(t *testing.T, record service.CatchUpRecord) *service.CatchUp {
	t.Helper()
	if record == nil {
		record = k.record
	}
	created, err := service.NewCatchUp(allBounded(t, &service.CatchUpOptions{Record: record, Remote: k.application.Execution.Remote, RunService: k.application.Runs}))
	require.NoError(t, err)
	return created
}

// loseRepository is a server that never received what the former leader did.
func (k *keeping) loseRepository(t *testing.T) {
	t.Helper()
	require.NoError(t, os.RemoveAll(k.application.Execution.Remote.Path(k.project)))
}

// holds requires the run's commit in the project's repository under its id.
func (k *keeping) holds(t *testing.T, run *model.Run) {
	t.Helper()
	snapshot, err := k.application.Execution.Remote.Snapshot(t.Context(), k.project, run.ID)
	require.NoError(t, err)
	require.Equal(t, run.Commit, snapshot.Commit)
}

func TestANewLeaderReplaysThePushesItHasNotAndOnlyThenGivesTheirRunsOut(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, testapplication.ExecutionOptions{}, 0)
	kept.caller.Write("main.go", "package main\n")
	first := kept.push(t, kept.snapshot(t, ""))
	kept.caller.Write("more", "on the base of the first")
	second := kept.push(t, kept.snapshot(t, kept.base(t, first.ID)))
	kept.loseRepository(t)
	caughtUp := kept.catchUp(t, nil)
	require.ErrorIs(t, caughtUp.Ready(kept.project), model.ErrCatchingUp, "closed until the record is read")
	require.False(t, caughtUp.Assignable(first.ID, uuid.Nil))

	require.NoError(t, caughtUp.Lead(t.Context()))

	require.NoError(t, caughtUp.Ready(kept.project))
	for _, run := range []*model.Run{first, second} {
		require.True(t, caughtUp.Assignable(run.ID, uuid.Nil))
		require.Equal(t, model.RunStateQueued, kept.run(t, run.ID).State)
		kept.holds(t, run)
	}
	caughtUp.Forget()
	require.ErrorIs(t, caughtUp.Ready(kept.project), model.ErrCatchingUp)
}

func TestARunWhoseFilesNoServerHasEndsErrored(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, testapplication.ExecutionOptions{}, 0)
	kept.caller.Write("main.go", "package main\n")
	run := kept.push(t, kept.snapshot(t, ""))
	kept.loseRepository(t)
	_, err := kept.record.SweepPushedPacks(t.Context(), time.Now().Add(time.Hour)) // queued: its row stays
	require.NoError(t, err)
	caughtUp := kept.catchUp(t, withoutPushes{kept.record})

	require.NoError(t, caughtUp.Lead(t.Context()))

	ended := kept.run(t, run.ID)
	require.Equal(t, model.VerdictErrored, ended.Verdict)
	require.Equal(t, model.SummaryFilesLost, ended.Summary)
	require.NoError(t, caughtUp.Ready(kept.project))
}

// withoutPushes is a record that kept no push.
type withoutPushes struct{ *repository.RunRepository }

func (withoutPushes) KeptPushes(context.Context, repository.PageBound) ([]repository.KeptPush, error) {
	return nil, nil
}

// otherBody is a record whose kept push of a run brings another commit than the run's.
type otherBody struct {
	*repository.RunRepository
	body []byte
}

func (o otherBody) PushedPack(ctx context.Context, run uuid.UUID) (model.PushedPack, error) {
	pack, err := o.RunRepository.PushedPack(ctx, run)
	pack.Chunks, pack.SHA256 = 1, sha256.Sum256(o.body)
	return pack, err
}

func (o otherBody) PushedPackChunk(context.Context, uuid.UUID, int) ([]byte, error) {
	return o.body, nil
}

func TestAKeptPushWithAnotherCommitThanTheRecordsIsNeverRun(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, testapplication.ExecutionOptions{}, 0)
	kept.caller.Write("main.go", "package main\n")
	run := kept.push(t, kept.snapshot(t, ""))
	kept.caller.Write("main.go", "package main // another\n")
	kept.caller.Git("add", "-A")
	other := kept.caller.Git("commit-tree", "-m", "snapshot", kept.caller.Git("write-tree"))
	kept.caller.Git("push", "--quiet", kept.application.Execution.Remote.Path(kept.project), other+":refs/heads/other")
	var body bytes.Buffer
	_, err := kept.application.Execution.Remote.PackOf(t.Context(), kept.project, run.ID, other, &body)
	require.NoError(t, err)
	kept.loseRepository(t)

	kept.leadUntilLost(t, run.ID, otherBody{RunRepository: kept.record, body: body.Bytes()})

	ended := kept.run(t, run.ID)
	require.Equal(t, model.VerdictErrored, ended.Verdict)
	require.Equal(t, model.SummaryFilesLost, ended.Summary)
}

func TestARefRunsPinIsWrittenAgainWhenItsCommitIsThere(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, testapplication.ExecutionOptions{}, 0)
	kept.caller.Write("main.go", "package main\n")
	commit := kept.snapshot(t, "")
	kept.caller.Git("push", "--quiet", kept.application.Execution.Remote.Path(kept.project), commit+":refs/heads/seed")
	run := takeRef(t, kept.application, commit)
	require.NoError(t, kept.application.Execution.Remote.Unpin(t.Context(), kept.project, run.ID))
	caughtUp := kept.catchUp(t, nil)

	require.NoError(t, caughtUp.Lead(t.Context()))

	require.True(t, caughtUp.Assignable(run.ID, uuid.Nil))
	require.Equal(t, model.RunStateQueued, kept.run(t, run.ID).State)
	refs, err := kept.application.Execution.Remote.RunRefs(t.Context(), kept.project)
	require.NoError(t, err)
	require.Contains(t, refs, run.ID)
}

func TestAPushToAProjectNotCaughtUpWithIsToldToComeAgain(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, testapplication.ExecutionOptions{Gate: closedGate{}}, 0)
	kept.caller.Write("main.go", "package main\n")
	requested, err := kept.application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)

	output, err := kept.caller.Push(kept.application.Server.URL+"/git/builder.git", requested.ID.String(), *requested.PushToken, kept.snapshot(t, "")+":"+requested.RefName)

	require.Error(t, err)
	require.Contains(t, output, "503")
}

type closedGate struct{}

func (closedGate) Ready(uuid.UUID) error { return model.ErrCatchingUp }

func (closedGate) Assignable(uuid.UUID, uuid.UUID) bool { return false }

func TestAPartsCutTreeIsMadeAgainBeforeItIsGivenOut(t *testing.T) {
	t.Parallel()
	var record *repository.RunRepository
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true, PushedPacks: func(runs *repository.RunRepository) service.PushedPacks {
		record = runs
		return runs
	}})
	projectID, _ := splitProject(t, application, api.RecipePart{Name: "go", Inputs: []string{"main.go"}}, api.RecipePart{Name: "all"})
	kept := &keeping{intake: &intake{application: application, project: projectID, caller: testapplication.NewCheckout(t)}, record: record}
	kept.caller.Write("main.go", "package main\n")
	kept.caller.Write("other", "not an input of go")
	parent := kept.push(t, kept.snapshot(t, ""))
	parts := partsOfRun(t, application, parent.ID)
	kept.loseRepository(t)
	caughtUp := kept.catchUp(t, nil)

	require.NoError(t, caughtUp.Lead(t.Context()))

	refs, err := application.Execution.Remote.RunRefs(t.Context(), projectID)
	require.NoError(t, err)
	cut := parts["go"]
	require.NotEqual(t, parent.Tree, cut.Tree)
	require.Contains(t, refs, cut.ID)
	require.True(t, caughtUp.Assignable(cut.ID, uuid.Nil))
	require.True(t, caughtUp.Assignable(parts["all"].ID, uuid.Nil))
	require.Equal(t, model.RunStateQueued, kept.run(t, cut.ID).State)
}

func TestARunHeldBackIsGivenToAnAgentOnceItsFilesAreProven(t *testing.T) {
	t.Parallel()
	var proven atomic.Bool
	var dispatch *service.AgentDispatch
	refused := make(chan struct{}, 1)
	assignable := func(uuid.UUID, uuid.UUID) bool {
		if proven.Load() {
			return true
		}
		select {
		case refused <- struct{}{}:
		default:
		}
		return false
	}
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		OnAgents: true, Assignable: assignable, Dispatched: func(created *service.AgentDispatch) { dispatch = created },
	})
	projectID, commit := project(t, application)
	agent := connectAnswerAgent(t, application, "agent-1")
	agent.holds(t, application, projectID, firstImage)
	agent.Capacity(1, 1, 0)
	agent.AwaitTaken()
	run := requestRef(t, application, commit)
	testapplication.Receive(t, refused, testapplication.AwaitDeadline, "the walk's question")
	// Counts waits for the walk that asked: a run it gave out all the same no longer waits.
	_, waiting := dispatch.Counts()
	require.Equal(t, 1, waiting)
	require.Equal(t, model.RunStateQueued, mustRun(t, application, run).State)

	proven.Store(true)
	dispatch.Reconsider()

	agent.assigned(t, run)
}
