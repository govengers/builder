package service_test

import (
	"bytes"
	"context"
	"errors"
	"os"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// faultyRecord is a record that fails or hides what the test says.
type faultyRecord struct {
	*repository.RunRepository
	// chunk fails the first reads of a chunk.
	chunk atomic.Int32
	// hidden says whether the run's push is not in the record (yet).
	hidden func(run uuid.UUID) bool
	// reversed lists the kept pushes newest first.
	reversed bool
}

func (f *faultyRecord) PushedPackChunk(ctx context.Context, receive uuid.UUID, number int) ([]byte, error) {
	if f.chunk.Add(-1) >= 0 {
		return nil, errors.New("the database is away")
	}
	return f.RunRepository.PushedPackChunk(ctx, receive, number)
}

func (f *faultyRecord) PushedPack(ctx context.Context, run uuid.UUID) (model.PushedPack, error) {
	if f.hidden != nil && f.hidden(run) {
		return model.PushedPack{}, model.ErrNotFound
	}
	return f.RunRepository.PushedPack(ctx, run)
}

func (f *faultyRecord) KeptPushes(ctx context.Context, page repository.PageBound) ([]repository.KeptPush, error) {
	kept, err := f.RunRepository.KeptPushes(ctx, page)
	if f.reversed {
		slices.Reverse(kept)
	}
	return kept, err
}

func (k *keeping) catchUpWith(t *testing.T, record service.CatchUpRecord, sources ...func(context.Context, uuid.UUID) error) *service.CatchUp {
	t.Helper()
	created, err := service.NewCatchUp(allBounded(t, &service.CatchUpOptions{Record: record, Remote: k.application.Execution.Remote, RunService: k.application.Runs, Sources: sources}))
	require.NoError(t, err)
	return created
}

// twoDependent are two queued pushes, the second on the base of the first.
func twoDependent(t *testing.T) (*keeping, *model.Run, *model.Run) {
	t.Helper()
	kept := newKeeping(t, testapplication.ExecutionOptions{}, 0)
	kept.caller.Write("main.go", "package main\n")
	first := kept.push(t, kept.snapshot(t, ""))
	kept.caller.Write("more", "on the base of the first")
	second := kept.push(t, kept.snapshot(t, kept.base(t, first.ID)))
	return kept, first, second
}

func requireCaughtUp(t *testing.T, kept *keeping, caughtUp *service.CatchUp, runs ...*model.Run) {
	t.Helper()
	require.NoError(t, caughtUp.Ready(kept.project))
	for _, run := range runs {
		require.True(t, caughtUp.Assignable(run.ID, uuid.Nil))
		require.Equal(t, model.RunStateQueued, kept.run(t, run.ID).State)
		kept.holds(t, run)
	}
}

func TestAPassingFailureLosesNoRun(t *testing.T) {
	t.Parallel()
	kept, first, second := twoDependent(t)
	kept.loseRepository(t)
	record := &faultyRecord{RunRepository: kept.record}
	record.chunk.Store(100)
	caughtUp := kept.catchUpWith(t, record)

	require.ErrorContains(t, caughtUp.Lead(t.Context()), "the database is away")

	require.NoError(t, caughtUp.Ready(kept.project), "open after the first pass, the runs held one by one")
	require.False(t, caughtUp.CaughtUp())
	require.False(t, caughtUp.Assignable(first.ID, uuid.Nil))
	require.False(t, caughtUp.Assignable(uuid.New(), first.ID), "a closing part made meanwhile waits for its run's files")
	require.Equal(t, model.RunStateQueued, kept.run(t, first.ID).State)
	record.chunk.Store(0)

	require.NoError(t, caughtUp.Lead(t.Context()))

	requireCaughtUp(t, kept, caughtUp, first, second)
	require.True(t, caughtUp.CaughtUp())
	caughtUp.Forget()
	require.False(t, caughtUp.CaughtUp())
}

// A push kept for a count has a run without a commit yet: it is replayed with the header's.
func TestAPushKeptForACountIsReplayedByTheNewLeader(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, testapplication.ExecutionOptions{Trees: func(remote *git.Repositories) service.Trees { return &cutOnce{Repositories: remote} }}, 0)
	kept.caller.Write("main.go", "package main\n")
	commit := kept.snapshot(t, "")
	run := kept.push(t, commit)
	require.Equal(t, model.RunStateWaiting, run.State)
	kept.loseRepository(t)

	require.NoError(t, kept.catchUp(t, nil).Lead(t.Context()))

	snapshot, err := kept.application.Execution.Remote.Snapshot(t.Context(), kept.project, run.ID)
	require.NoError(t, err)
	require.Equal(t, commit, snapshot.Commit)
}

func TestNoRunIsLostBeforeEverySourceHasAnswered(t *testing.T) {
	t.Parallel()
	kept, first, _ := twoDependent(t)
	kept.loseRepository(t)
	var away atomic.Bool
	away.Store(true)
	caughtUp := kept.catchUpWith(t, withoutPushes{kept.record}, func(context.Context, uuid.UUID) error {
		if away.Load() {
			return errors.New("the origin is away")
		}
		return nil
	})

	require.ErrorContains(t, caughtUp.Lead(t.Context()), "the origin is away")
	require.Equal(t, model.RunStateQueued, kept.run(t, first.ID).State)
	require.NoError(t, caughtUp.Ready(kept.project))
	require.False(t, caughtUp.Assignable(first.ID, uuid.Nil))

	away.Store(false)
	require.NoError(t, caughtUp.Lead(t.Context()))

	require.Equal(t, model.SummaryFilesLost, kept.run(t, first.ID).Summary)
}

// A push whose base only a source brings is replayed after it, and one the record lists before
// the push it leans on after that one.
func TestAPushIsReplayedOnceWhatItLeansOnIsThere(t *testing.T) {
	t.Parallel()
	t.Run("from a source", func(t *testing.T) {
		t.Parallel()
		kept, first, second := twoDependent(t)
		kept.loseRepository(t)
		var brought atomic.Bool
		record := &faultyRecord{RunRepository: kept.record, hidden: func(run uuid.UUID) bool { return run == first.ID && !brought.Load() }}
		caughtUp := kept.catchUpWith(t, record, func(context.Context, uuid.UUID) error { brought.Store(true); return nil })

		require.NoError(t, caughtUp.Lead(t.Context()))

		requireCaughtUp(t, kept, caughtUp, first, second)
	})
	t.Run("listed out of order", func(t *testing.T) {
		t.Parallel()
		kept, first, second := twoDependent(t)
		kept.loseRepository(t)
		caughtUp := kept.catchUpWith(t, &faultyRecord{RunRepository: kept.record, reversed: true})

		require.NoError(t, caughtUp.Lead(t.Context()))

		requireCaughtUp(t, kept, caughtUp, first, second)
	})
}

// A server that stopped between receive-pack and the accept left the push's own ref: it is
// finished with the record's commit, base and all.
func TestAPushLandedAndNotAcceptedIsFinished(t *testing.T) {
	t.Parallel()
	kept, first, second := twoDependent(t)
	body := kept.body(t, first.ID)
	kept.loseRepository(t)
	require.NoError(t, kept.application.Execution.Remote.Replay(t.Context(), kept.project, first.ID, first.Commit, bytes.NewReader(body)))
	caughtUp := kept.catchUpWith(t, kept.record)

	require.NoError(t, caughtUp.Lead(t.Context()))

	require.NotEmpty(t, kept.base(t, first.ID))
	requireCaughtUp(t, kept, caughtUp, first, second)
}

func TestALaterLeadTriesTheClosedProjectsAndHoldsNoNewRunBack(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, testapplication.ExecutionOptions{}, 0)
	kept.caller.Write("main.go", "package main\n")
	kept.push(t, kept.snapshot(t, ""))
	caughtUp := kept.catchUpWith(t, kept.record)
	require.NoError(t, caughtUp.Lead(t.Context()))
	kept.caller.Write("more", "this leader's own")
	own := kept.push(t, kept.snapshot(t, ""))

	require.NoError(t, caughtUp.Lead(t.Context()))

	require.NoError(t, caughtUp.Ready(kept.project))
	require.True(t, caughtUp.Assignable(own.ID, uuid.Nil))
}

// A part with inputs runs on a commit of its own, even where its tree is its run's: it is proven
// for that commit, and ends with a run that is lost.
func TestAPartIsProvenWithItsOwnCommitAndEndsWithItsRun(t *testing.T) {
	t.Parallel()
	for name, lost := range map[string]bool{"held": false, "lost": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var record *repository.RunRepository
			application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true, PushedPacks: func(runs *repository.RunRepository) service.PushedPacks {
				record = runs
				return runs
			}})
			projectID, _ := splitProject(t, application, api.RecipePart{Name: "go", Inputs: []string{"main.go"}}, api.RecipePart{Name: "all"})
			kept := &keeping{intake: &intake{application: application, project: projectID, caller: testapplication.NewCheckout(t)}, record: record}
			kept.caller.Write("main.go", "package main\n")
			parent := kept.push(t, kept.snapshot(t, ""))
			parts := partsOfRun(t, application, parent.ID)
			require.Equal(t, parent.Tree, parts["go"].Tree, "every file is an input")
			require.NotEqual(t, parent.Commit, parts["go"].Commit)
			kept.loseRepository(t)
			var kind service.CatchUpRecord = kept.record
			if lost {
				kind = withoutPushes{kept.record}
			}
			caughtUp := kept.catchUpWith(t, kind)

			require.NoError(t, caughtUp.Lead(t.Context()))

			for _, run := range []model.Run{*parent, parts["go"], parts["all"]} {
				after := kept.run(t, run.ID)
				if lost {
					require.Equal(t, model.RunStateFinished, after.State, run.PartLabel())
					require.Equal(t, model.SummaryFilesLost, after.Summary)
					continue
				}
				require.True(t, caughtUp.Assignable(run.ID, uuid.Nil))
			}
			if !lost {
				refs, err := application.Execution.Remote.RunCommits(t.Context(), kept.project)
				require.NoError(t, err)
				require.Equal(t, parts["go"].Commit, refs[parts["go"].ID].Pinned.Commit, "its own commit")
			}
		})
	}
}

// leadUntilLost leads twice over a push that cannot be taken: the run is held, and lost only once
// the catch-up is 10 minutes old.
func (k *keeping) leadUntilLost(t *testing.T, run uuid.UUID, record service.CatchUpRecord) {
	t.Helper()
	var passed atomic.Int64
	caughtUp, err := service.NewCatchUp(allBounded(t, &service.CatchUpOptions{
		Record: record, Remote: k.application.Execution.Remote, RunService: k.application.Runs,
		Now: func() time.Time { return time.Now().Add(time.Duration(passed.Load())) },
	}))
	require.NoError(t, err)
	require.ErrorIs(t, caughtUp.Lead(t.Context()), model.ErrCatchingUp)
	require.NotEqual(t, model.RunStateFinished, k.run(t, run).State)
	passed.Store(int64(11 * time.Minute))
	require.NoError(t, caughtUp.Lead(t.Context()))
}

// The body of the kept push holds another commit than its header, and the header's commit is here
// whole under another ref: the run gets its own ref at it and runs.
func TestAPushThatCannotBeTakenIsProvenByTheCommitLyingElsewhere(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, testapplication.ExecutionOptions{}, 0)
	kept.caller.Write("main.go", "package main\n")
	commit := kept.snapshot(t, "")
	run := kept.push(t, commit)
	kept.caller.Write("main.go", "package main // another\n")
	other := kept.snapshot(t, "")
	repositories := kept.application.Execution.Remote
	kept.caller.Git("push", "--quiet", repositories.Path(kept.project), other+":refs/heads/other")
	var body bytes.Buffer
	_, err := repositories.PackOf(t.Context(), kept.project, run.ID, other, &body)
	require.NoError(t, err)
	kept.loseRepository(t)
	require.NoError(t, repositories.Ensure(t.Context(), kept.project))
	kept.caller.Git("push", "--quiet", repositories.Path(kept.project), commit+":refs/heads/seed")

	caughtUp := kept.catchUpWith(t, otherBody{RunRepository: kept.record, body: body.Bytes()})
	require.NoError(t, caughtUp.Lead(t.Context()))

	requireCaughtUp(t, kept, caughtUp, run)
}

// unreadTwice is a record whose kept pushes cannot be read the first two times.
type unreadTwice struct {
	*repository.RunRepository
	failed int
}

func (u *unreadTwice) KeptPushes(ctx context.Context, page repository.PageBound) ([]repository.KeptPush, error) {
	if u.failed < 2 {
		u.failed++
		return nil, errInterrupted
	}
	return u.RunRepository.KeptPushes(ctx, page)
}

// While the record is not read every project is closed, and the metric says since when.
func TestAnUnreadRecordShowsSinceWhenEveryProjectIsClosed(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, testapplication.ExecutionOptions{}, 0)
	registry := prometheus.NewRegistry()
	now := time.Unix(1_000_000, 0)
	caughtUp, err := service.NewCatchUp(&service.CatchUpOptions{
		Record: &unreadTwice{RunRepository: kept.record}, Remote: kept.application.Execution.Remote, RunService: kept.application.Runs,
		Registerer: registry, Now: func() time.Time { return now },
	})
	require.NoError(t, err)
	since := func() float64 { return gauge(t, registry, "catch_up_closed_since_timestamp_seconds") }
	require.Zero(t, since(), "nobody leads")

	require.ErrorIs(t, caughtUp.Lead(t.Context()), errInterrupted)
	require.Equal(t, 1_000_000.0, since())
	now = now.Add(time.Minute)
	require.ErrorIs(t, caughtUp.Lead(t.Context()), errInterrupted)
	require.Equal(t, 1_000_000.0, since(), "the first try's time")
	caughtUp.Forget()
	require.Zero(t, since(), "the leadership ended")
	require.NoError(t, caughtUp.Lead(t.Context()))
	require.Zero(t, since(), "nothing is left")
}

// A source that hangs holds back the runs without proof and nothing else: every project is open
// after its first pass, all of them before the first is asked.
func TestAHangingSourceHoldsNoProjectClosed(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, testapplication.ExecutionOptions{}, 0)
	kept.caller.Write("main.go", "package main\n")
	commit := kept.snapshot(t, "")
	client := kept.application.Client(t, testapplication.AdminKey)
	projects, runs := []uuid.UUID{}, []uuid.UUID{}
	for _, name := range []string{"one", "two", "three", "four", "five"} {
		created, err := client.CreateProject(t.Context(), api.CreateProjectRequest{Name: name, Image: "example.com/sandbox:1", Recipes: []api.Recipe{
			{Name: "check", Command: []string{"just", "check"}, TimeoutSeconds: 600, Kind: api.RecipeKindCheck},
		}}, nil)
		require.NoError(t, err)
		require.NoError(t, kept.application.Execution.Remote.Ensure(t.Context(), created.ID))
		kept.caller.Git("push", "--quiet", kept.application.Execution.Remote.Path(created.ID), commit+":refs/heads/seed")
		requested, err := client.RequestRun(t.Context(), api.RequestRunRequest{Project: name, Recipe: "check", Ref: &commit}, nil)
		require.NoError(t, err)
		kept.application.AwaitIntake(t, requested.ID)
		require.NoError(t, os.RemoveAll(kept.application.Execution.Remote.Path(created.ID)))
		projects, runs = append(projects, created.ID), append(runs, requested.ID)
	}
	registry := prometheus.NewRegistry()
	release := make(chan struct{})
	caughtUp, err := service.NewCatchUp(&service.CatchUpOptions{
		Record: kept.record, Remote: kept.application.Execution.Remote, RunService: kept.application.Runs, Registerer: registry,
		Sources: []func(context.Context, uuid.UUID) error{func(context.Context, uuid.UUID) error { <-release; return nil }},
	})
	require.NoError(t, err)
	led := make(chan error, 1)

	go func() { led <- caughtUp.Lead(t.Context()) }()

	require.Eventually(t, func() bool {
		return !slices.ContainsFunc(projects, func(project uuid.UUID) bool { return caughtUp.Ready(project) != nil })
	}, testapplication.AwaitDeadline, 10*time.Millisecond)
	require.False(t, caughtUp.Assignable(runs[0], uuid.Nil))
	require.Zero(t, gauge(t, registry, "catch_up_closed_projects"))
	require.Zero(t, gauge(t, registry, "catch_up_closed_since_timestamp_seconds"))
	require.Equal(t, 5.0, gauge(t, registry, "catch_up_held_runs"))
	close(release)
	require.NoError(t, <-led)
	require.Zero(t, gauge(t, registry, "catch_up_held_runs"))
	for _, run := range runs {
		require.Equal(t, model.SummaryFilesLost, kept.run(t, run).Summary)
	}
}

// Run tries again until nothing is left.
func TestTheCatchUpTriesAgainUntilNothingIsLeft(t *testing.T) {
	t.Parallel()
	kept, first, second := twoDependent(t)
	kept.loseRepository(t)
	record := &faultyRecord{RunRepository: kept.record}
	record.chunk.Store(6)
	caughtUp := kept.catchUpWith(t, record)
	var left []error

	caughtUp.Run(t.Context(), func(err error) { left = append(left, err) })

	require.True(t, caughtUp.CaughtUp())
	require.NotEmpty(t, left)
	requireCaughtUp(t, kept, caughtUp, first, second)
}

func gauge(t *testing.T, registry *prometheus.Registry, name string) float64 {
	t.Helper()
	families, err := registry.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() == name {
			return family.GetMetric()[0].GetGauge().GetValue()
		}
	}
	require.Fail(t, "no gauge "+name)
	return 0
}

// A push kept for a count and cancelled was never counted: its tree becomes no base.
func TestACancelledPushBecomesNoBase(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, testapplication.ExecutionOptions{Trees: func(remote *git.Repositories) service.Trees { return &cutOnce{Repositories: remote} }}, 0)
	kept.caller.Write("main.go", "package main\n")
	run := kept.push(t, kept.snapshot(t, ""))
	require.Equal(t, model.RunStateWaiting, run.State)
	_, err := kept.application.Client(t, testapplication.AdminKey).CancelRun(t.Context(), apiclient.CancelRunParameters{ID: run.ID}, nil)
	require.NoError(t, err)
	kept.loseRepository(t)

	require.NoError(t, kept.catchUpWith(t, kept.record).Lead(t.Context()))

	require.Empty(t, kept.base(t, run.ID))
}

// A Lead of a leadership that ended while a source was asked ends no run.
func TestALeadOfAnEndedLeadershipEndsNothing(t *testing.T) {
	t.Parallel()
	kept, first, _ := twoDependent(t)
	kept.loseRepository(t)
	var caughtUp *service.CatchUp
	caughtUp = kept.catchUpWith(t, withoutPushes{kept.record}, func(context.Context, uuid.UUID) error {
		caughtUp.Forget()
		return nil
	})

	require.ErrorIs(t, caughtUp.Lead(t.Context()), context.Canceled)

	require.Equal(t, model.RunStateQueued, kept.run(t, first.ID).State)
}

// A project whose first pass failed is tried again while another project's source hangs.
func TestAClosedProjectDoesNotWaitForAnothersSources(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, testapplication.ExecutionOptions{}, 0)
	kept.caller.Write("main.go", "package main\n")
	commit := kept.snapshot(t, "")
	pushed := kept.push(t, commit)
	client := kept.application.Client(t, testapplication.AdminKey)
	other, err := client.CreateProject(t.Context(), api.CreateProjectRequest{Name: "other", Image: "example.com/sandbox:1", Recipes: []api.Recipe{
		{Name: "check", Command: []string{"just", "check"}, TimeoutSeconds: 600, Kind: api.RecipeKindCheck},
	}}, nil)
	require.NoError(t, err)
	require.NoError(t, kept.application.Execution.Remote.Ensure(t.Context(), other.ID))
	kept.caller.Git("push", "--quiet", kept.application.Execution.Remote.Path(other.ID), commit+":refs/heads/seed")
	requested, err := client.RequestRun(t.Context(), api.RequestRunRequest{Project: "other", Recipe: "check", Ref: &commit}, nil)
	require.NoError(t, err)
	kept.application.AwaitIntake(t, requested.ID)
	kept.loseRepository(t)
	require.NoError(t, os.RemoveAll(kept.application.Execution.Remote.Path(other.ID)))
	var unread atomic.Int32
	unread.Store(1)
	record := &faultyRecord{RunRepository: kept.record, hidden: func(run uuid.UUID) bool { return false }}
	release := make(chan struct{})
	caughtUp := kept.catchUpWith(t, &unreadableOnce{faultyRecord: record, left: &unread}, func(context.Context, uuid.UUID) error { <-release; return nil })
	led := make(chan struct{})

	go func() {
		defer close(led)
		caughtUp.Run(t.Context(), func(error) {})
	}()

	require.Eventually(t, func() bool { return caughtUp.Assignable(pushed.ID, uuid.Nil) }, testapplication.AwaitDeadline, 10*time.Millisecond)
	require.False(t, caughtUp.Assignable(requested.ID, uuid.Nil), "its source still hangs")
	close(release)
	<-led
	// The source brought nothing: the run is lost, and an ended run stays held.
	require.Equal(t, model.SummaryFilesLost, kept.run(t, requested.ID).Summary)
}

// unreadableOnce is a record whose header cannot be read the first times.
type unreadableOnce struct {
	*faultyRecord
	left *atomic.Int32
}

func (u *unreadableOnce) PushedPack(ctx context.Context, run uuid.UUID) (model.PushedPack, error) {
	if u.left.Add(-1) >= 0 {
		return model.PushedPack{}, errors.New("the database is away")
	}
	return u.faultyRecord.PushedPack(ctx, run)
}
