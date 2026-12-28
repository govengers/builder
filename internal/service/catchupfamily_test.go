package service_test

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// splitKept is a kept push of a split run in an idle application, with its parts' runs by name.
func splitKept(t *testing.T, seed func(*testing.T, *testapplication.Application, ...api.RecipePart) (uuid.UUID, string), declared ...api.RecipePart) (*keeping, *model.Run, map[string]model.Run) {
	t.Helper()
	var record *repository.RunRepository
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true, PushedPacks: func(runs *repository.RunRepository) service.PushedPacks {
		record = runs
		return runs
	}})
	project, _ := seed(t, application, declared...)
	kept := &keeping{intake: &intake{application: application, project: project, caller: testapplication.NewCheckout(t)}, record: record}
	kept.caller.Write("main.go", "package main\n")
	kept.caller.Write("other", "not an input of go")
	parent := kept.push(t, kept.snapshot(t, ""))
	return kept, parent, partsOfRun(t, application, parent.ID)
}

// A part inserted after the period began is one of its family all the same: the split run's end
// ends it in the same write.
func TestAPartMadeAfterTheStartEndsWithItsSplitRun(t *testing.T) {
	t.Parallel()
	kept, parent, parts := splitKept(t, seededClosingProject, api.RecipePart{Name: "lint"})
	application := kept.application
	finishPart(t, application, parts["lint"], model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0)})
	_, err := kept.record.SweepPushedPacks(t.Context(), time.Now().Add(time.Hour))
	require.NoError(t, err)
	kept.loseRepository(t)
	settling, err := service.NewPartsService(&service.PartsServiceOptions{RunService: application.Runs, Remote: application.Execution.Remote, Logs: application.Execution.Logs, Emitter: application.Events})
	require.NoError(t, err)
	caughtUp := kept.catchUpWith(t, kept.record, func(ctx context.Context, _ uuid.UUID) error {
		return settling.Settle(ctx, parent.ID)
	})

	require.NoError(t, caughtUp.Lead(t.Context()))

	closing := partsOfRun(t, application, parent.ID)["closing"]
	require.NotEqual(t, uuid.Nil, closing.ID, "made while the catch-up asked its source")
	require.Equal(t, model.SummaryFilesLost, kept.run(t, parent.ID).Summary)
	assert.True(t, closing.State.Ended())
	assert.False(t, caughtUp.Assignable(closing.ID, parent.ID))
}

// An insert that comes while a split run is ended waits for that write and then finds a split run
// that runs no more.
func TestNoPartIsInsertedWhileASplitRunEnds(t *testing.T) {
	t.Parallel()
	kept, parent, _ := splitKept(t, seededClosingProject, api.RecipePart{Name: "lint"})
	application := kept.application
	closing, declared := kept.run(t, parent.ID).ClosingRun(parent.Commit)
	require.True(t, declared)
	inserted := make(chan error, 1)

	require.NoError(t, kept.record.UnderSplitLock(t.Context(), parent.ID, func(ctx context.Context, parts []model.Run) error {
		require.Len(t, parts, 1)
		go func() { inserted <- kept.record.InsertClosing(t.Context(), closing) }()
		require.Eventually(t, func() bool {
			var waiting int
			err := application.Pool.QueryRow(t.Context(), "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'").Scan(&waiting)
			return err == nil && waiting >= 1
		}, testapplication.AwaitDeadline, 10*time.Millisecond)
		for _, part := range parts {
			if err := application.Runs.LoseFiles(ctx, part.ID); err != nil {
				return err
			}
		}
		return application.Runs.LoseFiles(ctx, parent.ID)
	}))

	require.NoError(t, <-inserted)
	after := partsOfRun(t, application, parent.ID)
	require.NotContains(t, after, "closing")
	require.True(t, after["lint"].State.Ended())
}

// A split run is kept by its own ref while the base of its tree cannot be written: the part that
// runs on that base has its files in the same ref, and is kept and held with it.
func TestAPartOnTheBaseOfAKeptSplitRunIsKept(t *testing.T) {
	t.Parallel()
	kept, parent, parts := splitKept(t, splitProject, api.RecipePart{Name: "go", Inputs: []string{"main.go"}}, api.RecipePart{Name: "all"})
	remote := kept.application.Execution.Remote
	_, err := kept.record.SweepPushedPacks(t.Context(), time.Now().Add(time.Hour))
	require.NoError(t, err)
	accepted, path := "refs/accepted/"+parent.ID.String(), remote.Path(kept.project)
	kept.caller.Git("fetch", "--quiet", path, accepted+":"+accepted)
	kept.loseRepository(t)
	require.NoError(t, remote.Ensure(t.Context(), kept.project))
	kept.caller.Git("push", "--quiet", path, accepted+":"+accepted)
	require.ErrorIs(t, remote.Whole(t.Context(), kept.project, parts["all"].Commit), model.ErrNotFound)
	caughtUp, later := steppedCatchUp(t, kept, &service.CatchUpOptions{Remote: failingBases{remote}})
	require.ErrorIs(t, caughtUp.Lead(t.Context()), model.ErrCatchingUp)
	later()

	require.ErrorIs(t, caughtUp.Lead(t.Context()), model.ErrCatchingUp)

	require.False(t, kept.run(t, parts["all"].ID).State.Ended())
	require.False(t, caughtUp.Assignable(parts["all"].ID, parent.ID))
}

// A run that was cancelled between two tries is never released, though its files are back.
func TestARunCancelledBetweenTwoTriesIsNeverReleased(t *testing.T) {
	t.Parallel()
	kept, running := runningKept(t)
	kept.loseRepository(t)
	record := &tableRecord{RunRepository: kept.record, away: kept.pack(t, running.ID).ReceiveID}
	caughtUp := kept.catchUp(t, record)
	sent := service.WithheldAssignment(t, *running, caughtUp)
	require.ErrorIs(t, caughtUp.Lead(t.Context()), model.ErrCatchingUp)
	_, err := kept.application.Client(t, testapplication.AdminKey).CancelRun(t.Context(), apiclient.CancelRunParameters{ID: running.ID}, nil)
	require.NoError(t, err)
	record.healed.Store(true)

	require.NoError(t, caughtUp.Lead(t.Context()))

	require.False(t, caughtUp.Assignable(running.ID, uuid.Nil))
	require.Empty(t, sent())
}

// lateHeader is a record whose header does not come the first time and, after that, names another
// tree than the run's record.
type lateHeader struct {
	*repository.RunRepository
	clock *stepClock
	reads atomic.Int32
}

func (r *lateHeader) PushedPack(ctx context.Context, run uuid.UUID) (model.PushedPack, error) {
	if r.reads.Add(1) == 1 {
		return model.PushedPack{}, r.clock.hang(ctx)
	}
	pack, err := r.RunRepository.PushedPack(ctx, run)
	pack.Tree = strings.Repeat("a", len(pack.Tree))
	return pack, err
}

// A run with a kept push is proven only once its header was read and agrees: its own ref is not
// enough before.
func TestARunIsHeldUntilTheHeaderOfItsPushIsRead(t *testing.T) {
	t.Parallel()
	kept, running := runningKept(t)
	record := &lateHeader{RunRepository: kept.record}
	options := &service.CatchUpOptions{Record: record, RunService: kept.application.Runs}
	record.clock = catchUpClock(t, options)
	options.Remote = kept.application.Execution.Remote
	caughtUp, err := service.NewCatchUp(options)
	require.NoError(t, err)
	sent := service.WithheldAssignment(t, *running, caughtUp)

	// The first pass has the run's ref and no header: held. The next reads one of another tree.
	require.NoError(t, caughtUp.Lead(t.Context()))

	require.Equal(t, model.SummaryFilesLost, kept.run(t, running.ID).Summary)
	require.False(t, caughtUp.Assignable(running.ID, uuid.Nil))
	require.Empty(t, sent())
}

// hangingWhole is a repository whose look for another run's commit never ends, while no ref of
// the run it names can be read.
type hangingWhole struct {
	*git.Repositories
	clock         *stepClock
	healthy       uuid.UUID
	healthyCommit string
}

func (r hangingWhole) PushedRefs(ctx context.Context, project, run uuid.UUID) (model.PushedRefs, error) {
	if run != r.healthy {
		return model.PushedRefs{}, errors.New("not readable now")
	}
	return r.Repositories.PushedRefs(ctx, project, run)
}

func (r hangingWhole) Whole(ctx context.Context, project uuid.UUID, object string) error {
	if object == r.healthyCommit {
		return r.Repositories.Whole(ctx, project, object)
	}
	return r.clock.hang(ctx)
}

// A replay goes last whichever of its bounds ran out: older pushes whose look for another run's
// commit hangs take no newer push's replay.
func TestAHangingLookForAnotherRunsCommitStarvesNoReplay(t *testing.T) {
	t.Parallel()
	trees := &cutWhenArmed{}
	kept := newKeeping(t, testapplication.ExecutionOptions{Trees: func(remote *git.Repositories) service.Trees {
		trees.Repositories = remote
		return trees
	}}, 0)
	trees.armed.Store(true)
	for _, content := range []string{"one", "two", "three", "four"} {
		kept.caller.Write("main.go", "package main // "+content+"\n")
		require.Equal(t, model.RunStateWaiting, kept.push(t, kept.snapshot(t, "")).State)
	}
	trees.armed.Store(false)
	kept.caller.Write("main.go", "package main // independent\n")
	healthy := kept.push(t, kept.snapshot(t, ""))
	kept.loseRepository(t)
	options := &service.CatchUpOptions{}
	options.Remote = hangingWhole{Repositories: kept.application.Execution.Remote, clock: catchUpClock(t, options), healthy: healthy.ID, healthyCommit: healthy.Commit}
	caughtUp, _ := steppedCatchUp(t, kept, options)

	require.Eventually(t, func() bool {
		_ = caughtUp.Lead(t.Context())
		return caughtUp.Assignable(healthy.ID, uuid.Nil)
	}, testapplication.AwaitDeadline, 10*time.Millisecond)
}

// countedListings holds every listing until released, and counts those it holds.
type countedListings struct {
	*git.Repositories
	live, peak atomic.Int32
	released   chan struct{}
}

func (r *countedListings) RunCommits(ctx context.Context, project uuid.UUID) (map[uuid.UUID]git.RunCommit, error) {
	live := r.live.Add(1)
	defer r.live.Add(-1)
	for seen := r.peak.Load(); live > seen && !r.peak.CompareAndSwap(seen, live); seen = r.peak.Load() {
	}
	select {
	case <-r.released:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	time.Sleep(100 * time.Millisecond) //nolint:forbidigo // room for the later listings to meet: they are not held
	return r.Repositories.RunCommits(ctx, project)
}

// The last looks of many projects hold this server's disk as their passes do: four at once.
func TestTheLastLooksShareTheDisksPlaces(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, testapplication.ExecutionOptions{}, 0)
	kept.caller.Write("main.go", "package main\n")
	commit := kept.snapshot(t, "")
	client := kept.application.Client(t, testapplication.AdminKey)
	remote := kept.application.Execution.Remote
	for _, name := range []string{"one", "two", "three", "four", "five", "six"} {
		other, err := client.CreateProject(t.Context(), api.CreateProjectRequest{Name: name, Image: "example.com/sandbox:1", Recipes: []api.Recipe{
			{Name: "check", Command: []string{"just", "check"}, TimeoutSeconds: 600, Kind: api.RecipeKindCheck},
		}}, nil)
		require.NoError(t, err)
		require.NoError(t, remote.Ensure(t.Context(), other.ID))
		kept.caller.Git("push", "--quiet", remote.Path(other.ID), commit+":refs/heads/seed")
		requested, err := client.RequestRun(t.Context(), api.RequestRunRequest{Project: name, Recipe: "check", Ref: &commit}, nil)
		require.NoError(t, err)
		_, err = kept.application.Execution.Intake.Reconcile(t.Context(), *kept.run(t, requested.ID))
		require.NoError(t, err)
		require.NoError(t, os.RemoveAll(remote.Path(other.ID)))
	}
	listings := &countedListings{Repositories: remote, released: make(chan struct{})}
	caughtUp, _ := steppedCatchUp(t, kept, &service.CatchUpOptions{Remote: listings})
	led := make(chan error, 1)
	go func() { led <- caughtUp.Lead(t.Context()) }()

	// Four list at once while another project waits for a place, or a fifth lists beside them.
	require.Eventually(t, func() bool {
		return listings.live.Load() > 4 || listings.live.Load() == 4 && parked("(*projectCatchUp).passes(", "chan send") > 0
	}, testapplication.AwaitDeadline, 5*time.Millisecond)
	close(listings.released)

	require.NoError(t, testapplication.Receive(t, led, testapplication.AwaitDeadline, "the catch-up"))
	require.Equal(t, int32(4), listings.peak.Load())
}

// listingFailsAdmitted is a repository whose listing fails while the admission of a run is held,
// which of all the listings only the last look's first one meets.
type listingFailsAdmitted struct {
	*git.Repositories
	admitted atomic.Bool
}

func (r *listingFailsAdmitted) RunCommits(ctx context.Context, project uuid.UUID) (map[uuid.UUID]git.RunCommit, error) {
	if r.admitted.Load() {
		return nil, errors.New("not listed now")
	}
	return r.Repositories.RunCommits(ctx, project)
}

// The listing the last look begins with is a hint: without it the look still finds the commit
// another run brought.
func TestTheLastLookDoesNotHangOnItsListing(t *testing.T) {
	t.Parallel()
	kept, run := waitingKept(t)
	pack := kept.pack(t, run.ID)
	kept.loseRepository(t)
	remote := &listingFailsAdmitted{Repositories: kept.application.Execution.Remote}
	intake := kept.application.Execution.Intake
	var passed atomic.Int64
	caughtUp, err := service.NewCatchUp(&service.CatchUpOptions{
		Record: &tableRecord{RunRepository: kept.record, away: pack.ReceiveID}, Remote: remote, RunService: kept.application.Runs,
		Now: func() time.Time { return time.Now().Add(time.Duration(passed.Load())) },
		Admit: func(id uuid.UUID) (func(), bool) {
			release, admitted := intake.TryAdmit(id)
			if !admitted {
				return nil, false
			}
			remote.admitted.Store(true)
			return func() { remote.admitted.Store(false); release() }, true
		},
	})
	require.NoError(t, err)
	require.ErrorIs(t, caughtUp.Lead(t.Context()), model.ErrCatchingUp)
	kept.caller.Git("push", "--quiet", remote.Path(kept.project), pack.Tip+":refs/accepted/"+uuid.NewString())
	passed.Store(int64(11 * time.Minute))

	require.NoError(t, caughtUp.Lead(t.Context()))

	require.NotEqual(t, model.SummaryFilesLost, kept.run(t, run.ID).Summary)
}
