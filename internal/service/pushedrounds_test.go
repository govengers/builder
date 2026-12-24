package service_test

import (
	"bytes"
	"context"
	"io"
	"os"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/auth"
	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/apiclient"
)

// oneFile keeps a push for a count and refuses a tree of more than one file.
func oneFile() testapplication.ExecutionOptions {
	return testapplication.ExecutionOptions{
		TreeBounds: model.TreeBounds{MaximumFiles: 1, MaximumBytes: 1 << 20},
		Trees:      func(remote *git.Repositories) service.Trees { return &cutOnce{Repositories: remote} },
	}
}

// A push kept for a count whose tree is then refused leaves no header, so no start makes a base
// of it.
func TestATreeRefusedAfterItsPushWasKeptBecomesNoBase(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, oneFile(), 0)
	kept.caller.Write("1", "1")
	kept.caller.Write("2", "2")
	run := kept.push(t, kept.snapshot(t, ""))
	require.Equal(t, model.RunStateWaiting, run.State)
	require.NotEmpty(t, kept.pack(t, run.ID).Tip)

	_, err := kept.application.Execution.Intake.Reconcile(t.Context(), *run)
	require.NoError(t, err)
	require.Equal(t, model.VerdictErrored, kept.run(t, run.ID).Verdict)
	require.Empty(t, kept.application.Execution.Intake.ReacceptKept(t.Context(), nil))

	kept.requireNoPack(t, run.ID)
	require.Empty(t, kept.base(t, run.ID))
}

// A retry that brings another tree than the kept one, over the bounds too, is refused before it is
// counted: it does not end the run whose push the record holds.
func TestARetryOfAnotherCommitIsRefusedBeforeItIsCounted(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, oneFile(), 0)
	kept.caller.Write("1", "1")
	requested, first := kept.request(t), kept.snapshot(t, "")
	output, err := kept.try(t, requested, first)
	require.NoError(t, err, output)
	require.NoError(t, kept.application.Execution.Remote.Discard(t.Context(), kept.project, requested.ID))
	kept.caller.Write("2", "2")

	output, err = kept.try(t, requested, kept.snapshot(t, ""))

	require.Error(t, err, output)
	require.Equal(t, model.RunStateWaiting, kept.run(t, requested.ID).State)
	require.Equal(t, first, kept.pack(t, requested.ID).Tip)
}

// A push the record holds nothing of is nothing: the same push again is taken, and exit 0 means
// stored and queued.
func TestAPushTheRecordHoldsNothingOfIsPushedAgain(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, failingFirstCount(), 0)
	kept.caller.Write("main.go", "package main\n")
	requested, commit := kept.request(t), kept.snapshot(t, "")
	output, err := kept.try(t, requested, commit)
	require.Error(t, err, output)
	kept.requireNoPack(t, requested.ID)

	output, err = kept.try(t, requested, commit)

	require.NoError(t, err, output)
	require.NotContains(t, output, "Everything up-to-date")
	require.Equal(t, model.RunStateQueued, kept.run(t, requested.ID).State)
	require.Equal(t, commit, kept.pack(t, requested.ID).Tip)
}

// A reconcile takes no push without a header, however it was left, and drops its refs, packed or
// not.
func TestAReconcileDropsAPushWithoutAHeader(t *testing.T) {
	t.Parallel()
	for name, packed := range map[string]bool{"loose": false, "packed": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			kept := newKeeping(t, failingFirstCount(), 0)
			kept.caller.Write("main.go", "package main\n")
			requested := kept.request(t)
			_, err := kept.try(t, requested, kept.snapshot(t, ""))
			require.Error(t, err)
			path := kept.application.Execution.Remote.Path(kept.project)
			if packed {
				kept.caller.Git("-C", path, "pack-refs", "--all")
			}

			_, err = kept.application.Execution.Intake.Reconcile(t.Context(), *kept.run(t, requested.ID))

			require.NoError(t, err)
			require.Equal(t, model.RunStateWaiting, kept.run(t, requested.ID).State)
			require.Empty(t, kept.caller.Git("-C", path, "for-each-ref", "refs/runs/", "refs/accepted/"))
		})
	}
}

// acceptCounter counts the accepts and the listings.
type acceptCounter struct {
	*git.Repositories
	accepts, listings *int
}

func (c acceptCounter) Accept(ctx context.Context, project, run uuid.UUID, snapshot model.Snapshot, base bool) error {
	*c.accepts++
	return c.Repositories.Accept(ctx, project, run, snapshot, base)
}

func (c acceptCounter) Unbased(ctx context.Context, project uuid.UUID) (map[uuid.UUID]bool, error) {
	*c.listings++
	return c.Repositories.Unbased(ctx, project)
}

// A start lists a project's refs once and accepts only what lacks its base: with every base there,
// nothing, however many finished runs the record holds pushes of.
func TestAStartAcceptsNothingWhereEveryBaseIsThere(t *testing.T) {
	t.Parallel()
	accepts, listings := 0, 0
	kept := newKeeping(t, testapplication.ExecutionOptions{MaximumBaseRefs: 100, IntakeRemote: func(remote *git.Repositories) service.Remote {
		return acceptCounter{Repositories: remote, accepts: &accepts, listings: &listings}
	}}, 0)
	for number := range 60 {
		kept.caller.Write("main.go", "package main // "+strconv.Itoa(number)+"\n")
		run := kept.push(t, kept.snapshot(t, ""))
		_, err := kept.application.Client(t, testapplication.AdminKey).CancelRun(t.Context(), apiclient.CancelRunParameters{ID: run.ID}, nil)
		require.NoError(t, err)
	}
	accepts, listings = 0, 0

	require.Empty(t, kept.application.Execution.Intake.ReacceptKept(t.Context(), nil))

	require.Zero(t, accepts)
	require.Equal(t, 1, listings)
}

// With standbys the body's time is kept free of the count's wait.
func TestTheBodysTimeIsKeptFreeOfTheCount(t *testing.T) {
	t.Parallel()
	reserve := map[bool]time.Duration{}
	for _, keeps := range []bool{false, true} {
		options := testapplication.ExecutionOptions{Idle: true}
		if keeps {
			options.PushedPacks = func(record *repository.RunRepository) service.PushedPacks { return record }
		}
		reserve[keeps] = testapplication.NewWithExecution(t, postgres, options).Execution.Intake.ReserveOfTheRecoveryWindow()
	}

	require.Equal(t, 15*time.Second, reserve[true]-reserve[false])
}

// A push whose request or server ends is not held up by the commit of its chunks.
func TestAChunkCommitThatHangsEndsWithTheServer(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, testapplication.ExecutionOptions{}, 0)
	_, err := kept.application.Pool.Exec(t.Context(), `
		CREATE FUNCTION slow_commit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep(60); RETURN NULL; END $$;
		CREATE CONSTRAINT TRIGGER slow_commit AFTER INSERT ON pushed_pack_chunks DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION slow_commit()`)
	require.NoError(t, err)
	kept.caller.Write("main.go", "package main\n")
	requested, commit := kept.request(t), kept.snapshot(t, "")
	ended := make(chan error, 1)
	go func() {
		_, err := kept.try(t, requested, commit)
		ended <- err
	}()
	require.Eventually(t, func() bool {
		var sleeping bool // no require in a polled condition
		err := kept.application.Pool.QueryRow(context.Background(), `SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE wait_event = 'PgSleep')`).Scan(&sleeping)
		return err == nil && sleeping
	}, 30*time.Second, 50*time.Millisecond)
	stopped := time.Now()

	kept.application.Execution.Intake.Stop()

	require.Error(t, <-ended)
	require.Less(t, time.Since(stopped), 10*time.Second)
	require.Equal(t, model.RunStateWaiting, kept.run(t, requested.ID).State)
}

// TestMeasurePush measures a push on a base with and without the bodies kept (B167), in pairs,
// alternating, and logs the median and the spread of each; only where it is asked for:
// BUILDER_MEASURE_PUSH=20 go test -run TestMeasurePush -v ./internal/service.
func TestMeasurePush(t *testing.T) {
	pairs, err := strconv.Atoi(os.Getenv("BUILDER_MEASURE_PUSH"))
	if err != nil || pairs < 1 {
		t.Skip("set BUILDER_MEASURE_PUSH to the number of pairs")
	}
	const largest = 128 << 20
	for _, size := range []int{10 << 10, 5 << 20, 100 << 20} {
		var servers [2]*keeping
		var bases [2]string
		var took [2][]time.Duration
		for mode := range servers {
			options := testapplication.ExecutionOptions{Idle: true, MaximumPackBytes: largest, TreeBounds: model.TreeBounds{MaximumFiles: 100, MaximumBytes: 2 * largest}}
			if mode == 1 {
				options.PushedPacks = func(record *repository.RunRepository) service.PushedPacks { return record }
			}
			application := testapplication.NewWithExecution(t, postgres, options)
			projectID, _ := project(t, application)
			servers[mode] = &keeping{intake: &intake{application: application, project: projectID, caller: testapplication.NewCheckout(t)}}
			servers[mode].caller.Write("seed", "seed")
			first := servers[mode].push(t, servers[mode].snapshot(t, ""))
			bases[mode] = servers[mode].base(t, first.ID)
		}
		for pair := range pairs {
			content := randomContent(t, size)
			for turn := range servers {
				mode := (pair + turn) % len(servers) // neither goes first every time
				server := servers[mode]
				server.caller.Write("file", content)
				commit, requested := server.snapshot(t, bases[mode]), server.request(t)
				began := time.Now()
				output, err := server.try(t, requested, commit)
				took[mode] = append(took[mode], time.Since(began))
				require.NoError(t, err, output)
			}
		}
		more := make([]time.Duration, pairs)
		for pair := range more {
			more[pair] = took[1][pair] - took[0][pair]
		}
		for name, times := range map[string][]time.Duration{"without": took[0], "with": took[1], "more, by pair": more} {
			slices.Sort(times)
			t.Logf("%9d bytes, %-13s median %v, quartiles %v to %v, range %v to %v", size, name,
				times[len(times)/2], times[len(times)/4], times[3*len(times)/4], times[0], times[len(times)-1])
		}
	}
}

// A run that ended without its base gets it at the next start too, its refs packed by then: others
// may push on its tree.
func TestAnEndedRunsMissingBaseIsWrittenAtTheNextStart(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, testapplication.ExecutionOptions{}, 0)
	kept.caller.Write("main.go", "package main\n")
	run := kept.push(t, kept.snapshot(t, ""))
	base := kept.base(t, run.ID)
	require.NoError(t, kept.application.Execution.Remote.Discard(t.Context(), kept.project, run.ID))
	require.NoError(t, kept.application.Execution.Remote.Replay(t.Context(), kept.project, run.ID, run.Commit, bytes.NewReader(kept.body(t, run.ID))))
	require.Empty(t, kept.base(t, run.ID))
	_, err := kept.application.Client(t, testapplication.AdminKey).CancelRun(t.Context(), apiclient.CancelRunParameters{ID: run.ID}, nil)
	require.NoError(t, err)
	require.Equal(t, model.RunStateCancelled, kept.run(t, run.ID).State)
	kept.caller.Git("-C", kept.application.Execution.Remote.Path(kept.project), "pack-refs", "--all")

	require.Empty(t, kept.application.Execution.Intake.ReacceptKept(t.Context(), nil))

	require.Equal(t, base, kept.base(t, run.ID))
}

// cutThenNeverCounted cuts the first count, which keeps the push, and lets every later one run
// into its timeout.
type cutThenNeverCounted struct {
	*git.Repositories
	counts atomic.Int32
}

func (c *cutThenNeverCounted) Walk(context.Context, uuid.UUID, string, model.TreeBounds) (model.TreeTotals, error) {
	if c.counts.Add(1) == 1 {
		return model.TreeTotals{}, service.ErrCountCut
	}
	return model.TreeTotals{}, model.ErrNotCounted
}

// A run that ends without a base after its push was kept, abandoned at its count or cancelled,
// gets none at the next start either.
func TestAKeptPushOfARunThatEndsBeforeItsQueueBecomesNoBase(t *testing.T) {
	t.Parallel()
	for name, cancelled := range map[string]bool{"abandoned": false, "cancelled": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			kept := newKeeping(t, testapplication.ExecutionOptions{Trees: func(remote *git.Repositories) service.Trees {
				return &cutThenNeverCounted{Repositories: remote}
			}}, 0)
			kept.caller.Write("main.go", "package main\n")
			run := kept.push(t, kept.snapshot(t, ""))
			require.NotEmpty(t, kept.pack(t, run.ID).Tip)
			if cancelled {
				_, err := kept.application.Client(t, testapplication.AdminKey).CancelRun(t.Context(), apiclient.CancelRunParameters{ID: run.ID}, nil)
				require.NoError(t, err)
			}

			_, err := kept.application.Execution.Intake.Reconcile(t.Context(), *kept.run(t, run.ID))
			require.NoError(t, err)
			require.Empty(t, kept.application.Execution.Intake.ReacceptKept(t.Context(), nil))

			require.NotEqual(t, model.RunStateWaiting, kept.run(t, run.ID).State)
			require.Empty(t, kept.base(t, run.ID))
		})
	}
}

// hooked is the intake's git with what a test does at two of its steps.
type hooked struct {
	*git.Repositories
	advertising func()
	droppedRef  func()
}

func (h *hooked) AdvertiseOwn(ctx context.Context, project, run uuid.UUID, output io.Writer) error {
	err := h.Repositories.AdvertiseOwn(ctx, project, run, output)
	if h.advertising != nil {
		h.advertising()
	}
	return err
}

func (h *hooked) DropPushed(ctx context.Context, project, run uuid.UUID, stray model.PushedRefs) error {
	err := h.Repositories.DropPushed(ctx, project, run, stray)
	if h.droppedRef != nil {
		h.droppedRef()
	}
	return err
}

// written calls then before its first write.
type written struct {
	bytes.Buffer
	then func()
}

func (w *written) Write(data []byte) (int, error) {
	if w.then != nil {
		w.then()
		w.then = nil
	}
	return w.Buffer.Write(data)
}

func newHooked(t *testing.T, hooks *hooked, failures int32) *keeping {
	t.Helper()
	options := testapplication.ExecutionOptions{IntakeRemote: func(remote *git.Repositories) service.Remote {
		hooks.Repositories = remote
		return hooks
	}}
	return newKeeping(t, options, failures)
}

// The refs are read under the run's admission, which no other intake gets meanwhile, and written
// once it is let go: a slow client holds nothing.
func TestTheRefsOfAnAdvertisementAreReadUnderTheRunsAdmission(t *testing.T) {
	t.Parallel()
	hooks := &hooked{}
	kept := newHooked(t, hooks, 0)
	requested := kept.request(t)
	waiting := *kept.run(t, requested.ID)
	var during, after error
	hooks.advertising = func() { _, during = kept.application.Execution.Intake.Reconcile(context.Background(), waiting) }
	output := &written{then: func() { _, after = kept.application.Execution.Intake.Reconcile(context.Background(), waiting) }}

	err := kept.application.Execution.Intake.Advertise(t.Context(), service.Push{Project: kept.project, Run: requested.ID}, output)

	require.NoError(t, err)
	require.ErrorIs(t, during, service.ErrPushInFlight)
	require.NoError(t, after)
	require.NotZero(t, output.Len())
}

// A ref that names another commit than the stored push is never advertised: the retry that left
// it does not hear "up to date" while the record holds the first one.
func TestARefOfAnotherCommitThanTheStoredPushIsNeverAdvertised(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, oneFile(), 0)
	kept.caller.Write("1", "1")
	requested, first := kept.request(t), kept.snapshot(t, "")
	output, err := kept.try(t, requested, first)
	require.NoError(t, err, output)
	remote := kept.application.Execution.Remote
	require.NoError(t, remote.Discard(t.Context(), kept.project, requested.ID))
	kept.caller.Write("1", "another")
	other := kept.snapshot(t, "")
	kept.caller.Git("push", "--quiet", remote.Path(kept.project), other+":"+requested.RefName) // what a cut retry left

	output, err = kept.try(t, requested, other)

	require.Error(t, err, output)
	require.NotContains(t, output, "up-to-date")
	require.Equal(t, first, kept.pack(t, requested.ID).Tip)
}

// A push without a header is dropped and that is all: a ref a late hook writes after it is neither
// queued nor made into a header.
func TestAReconcileNeverMakesAHeader(t *testing.T) {
	t.Parallel()
	hooks := &hooked{}
	kept := newHooked(t, hooks, 0)
	kept.caller.Write("main.go", "package main\n")
	requested, commit := kept.request(t), kept.snapshot(t, "")
	path := kept.application.Execution.Remote.Path(kept.project)
	ref := func() { kept.caller.Git("push", "--quiet", path, commit+":"+requested.RefName) }
	ref()
	hooks.droppedRef = ref

	outcome, err := kept.application.Execution.Intake.Reconcile(t.Context(), *kept.run(t, requested.ID))

	require.NoError(t, err)
	require.False(t, outcome.Decided())
	require.Equal(t, model.RunStateWaiting, kept.run(t, requested.ID).State)
	kept.requireNoPack(t, requested.ID)
}

// Where the run's ref is all a repository advertises, it is its first line, the one with the
// capabilities: a ref that stands for the stored push is left alone there too.
func TestTheOnlyAdvertisedRefOfTheStoredPushIsLeftAlone(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, oneFile(), 0)
	kept.caller.Write("1", "1")
	requested, commit := kept.request(t), kept.snapshot(t, "")
	output, err := kept.try(t, requested, commit)
	require.NoError(t, err, output)
	remote := kept.application.Execution.Remote
	require.NoError(t, remote.Discard(t.Context(), kept.project, requested.ID))
	kept.caller.Git("push", "--quiet", remote.Path(kept.project), commit+":"+requested.RefName)

	output, err = kept.try(t, requested, commit)

	require.NoError(t, err, output)
	refs, err := remote.PushedRefs(t.Context(), kept.project, requested.ID)
	require.NoError(t, err)
	require.Equal(t, commit, refs.Pushed)
}

// Of a run's two refs only the stray one is dropped.
func TestARefOfTheStoredPushOutlivesAStrayOne(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, oneFile(), 0)
	kept.caller.Write("1", "1")
	requested, commit := kept.request(t), kept.snapshot(t, "")
	output, err := kept.try(t, requested, commit)
	require.NoError(t, err, output)
	remote := kept.application.Execution.Remote
	kept.caller.Write("1", "another")
	other := kept.snapshot(t, "")
	kept.caller.Git("push", "--quiet", remote.Path(kept.project), other+":"+requested.RefName)

	_, err = kept.application.Execution.Intake.Reconcile(t.Context(), *kept.run(t, requested.ID))

	require.NoError(t, err)
	refs, err := remote.PushedRefs(t.Context(), kept.project, requested.ID)
	require.NoError(t, err)
	require.NotEqual(t, other, refs.Pushed)
	require.NotEqual(t, other, refs.Accepted)
	require.NotEmpty(t, refs.Pushed+refs.Accepted)
}

// A run cancelled during the discovery is shown nothing: its retry cannot hear "up to date" for a
// push nothing was made of.
func TestADiscoveryOfARunCancelledMeanwhileIsRefused(t *testing.T) {
	t.Parallel()
	hooks := &hooked{}
	kept := newHooked(t, hooks, 0)
	requested, principal := kept.request(t), asAdmin(t, kept.application)
	hooks.advertising = func() {
		_, err := kept.application.Runs.Cancel(principal, requested.ID)
		assert.NoError(t, err)
	}
	var output bytes.Buffer

	err := kept.application.Execution.Intake.Advertise(t.Context(), service.Push{Project: kept.project, Run: requested.ID}, &output)

	require.ErrorIs(t, err, auth.ErrUnauthenticated)
	require.Zero(t, output.Len())
}

// Another run's ref is not shown: a push to it with this run's token would hear "up to date".
func TestADiscoveryShowsNoOtherRunsRef(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, oneFile(), 0)
	kept.caller.Write("1", "1")
	other, commit := kept.request(t), kept.snapshot(t, "")
	remote := kept.application.Execution.Remote
	require.NoError(t, remote.Ensure(t.Context(), kept.project))
	kept.caller.Git("push", "--quiet", remote.Path(kept.project), commit+":"+other.RefName) // left without a header
	requested := kept.request(t)

	output, err := kept.try(t, requested, commit)
	require.NoError(t, err, output)
	var advertised bytes.Buffer
	require.NoError(t, kept.application.Execution.Intake.Advertise(t.Context(), service.Push{Project: kept.project, Run: kept.request(t).ID}, &advertised))

	require.NotContains(t, advertised.String(), "refs/runs/")
}

// A ref written again after it was dropped, by a late hook, is not advertised either: the
// discovery fails and the next one drops it.
func TestARefBackAfterItsDropIsNotAdvertised(t *testing.T) {
	t.Parallel()
	hooks := &hooked{}
	kept := newHooked(t, hooks, 0)
	kept.caller.Write("main.go", "package main\n")
	requested, commit := kept.request(t), kept.snapshot(t, "")
	remote := kept.application.Execution.Remote
	require.NoError(t, remote.Ensure(t.Context(), kept.project))
	ref := func() { kept.caller.Git("push", "--quiet", remote.Path(kept.project), commit+":"+requested.RefName) }
	ref()
	hooks.droppedRef = ref
	var output bytes.Buffer

	err := kept.application.Execution.Intake.Advertise(t.Context(), service.Push{Project: kept.project, Run: requested.ID}, &output)

	require.ErrorContains(t, err, "is back")
	require.Zero(t, output.Len())
}
