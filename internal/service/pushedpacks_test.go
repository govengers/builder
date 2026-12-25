package service_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/process"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// keeping is a project whose server keeps the bodies of pushes, as one with standbys does (B167).
type keeping struct {
	*intake
	record *repository.RunRepository
	faulty *failingChunks
}

// failingChunks is a record whose chunks cannot be written the first times.
type failingChunks struct {
	*repository.RunRepository
	failures atomic.Int32
}

func (f *failingChunks) WritePushedPack(ctx context.Context, receive uuid.UUID, body func(func([]byte) error) error) error {
	if f.failures.Add(-1) >= 0 {
		return errors.New("the database is away")
	}
	return f.RunRepository.WritePushedPack(ctx, receive, body)
}

func newKeeping(t *testing.T, options testapplication.ExecutionOptions, failures int32) *keeping {
	t.Helper()
	options.Idle = true
	return newDispatchingKeeping(t, options, failures)
}

// newDispatchingKeeping is newKeeping with a dispatcher that runs, which arms the deadlines.
func newDispatchingKeeping(t *testing.T, options testapplication.ExecutionOptions, failures int32) *keeping {
	t.Helper()
	created := &keeping{}
	options.PushedPacks = func(record *repository.RunRepository) service.PushedPacks {
		created.record = record
		faulty := &failingChunks{RunRepository: record}
		faulty.failures.Store(failures)
		created.faulty = faulty
		return faulty
	}
	application := testapplication.NewWithExecution(t, postgres, options)
	projectID, _ := project(t, application)
	created.intake = &intake{application: application, project: projectID, caller: testapplication.NewCheckout(t)}
	return created
}

// push requests a run and pushes commit to it over HTTP, as the CLI does.
func (k *keeping) push(t *testing.T, commit string) *model.Run {
	t.Helper()
	requested, err := k.application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	output, err := k.caller.Push(k.application.Server.URL+"/git/builder.git", requested.ID.String(), *requested.PushToken, commit+":"+requested.RefName)
	require.NoError(t, err, output)
	run, err := k.application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	return run
}

// body is the run's push as the record has it, its header's count and digest proven.
func (k *keeping) body(t *testing.T, run uuid.UUID) []byte {
	t.Helper()
	pack, err := k.record.PushedPack(t.Context(), run)
	require.NoError(t, err)
	var body []byte
	for number := range pack.Chunks {
		chunk, err := k.record.PushedPackChunk(t.Context(), pack.ReceiveID, number)
		require.NoError(t, err)
		body = append(body, chunk...)
	}
	require.Equal(t, pack.Bytes, int64(len(body)))
	require.Equal(t, pack.SHA256, sha256.Sum256(body))
	return body
}

// largestPush bounds the pushes of the largest replay.
const largestPush = 64 << 20

// standbyRepositories is an empty repository of its own, as a standby's.
func standbyRepositories(t *testing.T) *git.Repositories {
	t.Helper()
	repositories, err := git.New(&git.Options{Runner: process.Exec{}, Program: "git", DataDirectory: t.TempDir(), MaximumPackBytes: largestPush})
	require.NoError(t, err)
	require.NoError(t, repositories.Prepare())
	return repositories
}

// pack is the header of the run's push.
func (k *keeping) pack(t *testing.T, run uuid.UUID) model.PushedPack {
	t.Helper()
	pack, err := k.record.PushedPack(t.Context(), run)
	require.NoError(t, err)
	return pack
}

// replay takes the run's kept push into into, as a standby that leads would, with the commit and
// tree the header names, and requires the run's there.
func (k *keeping) replay(t *testing.T, into *git.Repositories, run *model.Run) {
	t.Helper()
	pack := k.pack(t, run.ID)
	require.Equal(t, model.Snapshot{Commit: run.Commit, Tree: run.Tree}, model.Snapshot{Commit: pack.Tip, Tree: pack.Tree})
	require.NoError(t, into.Replay(t.Context(), k.project, run.ID, pack.Tip, bytes.NewReader(k.body(t, run.ID))))
	require.NoError(t, into.Accept(t.Context(), k.project, run.ID, model.Snapshot{Commit: pack.Tip, Tree: pack.Tree}, true))
	snapshot, err := into.Snapshot(t.Context(), k.project, run.ID)
	require.NoError(t, err)
	require.Equal(t, model.Snapshot{Commit: run.Commit, Tree: run.Tree}, snapshot)
}

func randomContent(t *testing.T, size int) string {
	t.Helper()
	content := make([]byte, size)
	_, err := rand.Read(content)
	require.NoError(t, err)
	return string(content)
}

func TestAKeptPushIsReplayedIntoAnEmptyRepository(t *testing.T) {
	t.Parallel()
	for name, size := range map[string]int{"10 KB": 10 << 10, "5 MB": 5 << 20, "60 MB": 60 << 20} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			kept := newKeeping(t, testapplication.ExecutionOptions{
				MaximumPackBytes: largestPush, TreeBounds: model.TreeBounds{MaximumFiles: 10, MaximumBytes: largestPush},
			}, 0)
			kept.caller.Write("first", randomContent(t, size))

			first := kept.push(t, kept.snapshot(t, ""))

			require.Equal(t, model.RunStateQueued, first.State)
			base := kept.base(t, first.ID)
			require.NotEmpty(t, base, "the base is written after the queue's commit")
			kept.caller.Write("second", "on the base of the first")
			second := kept.push(t, kept.snapshot(t, base))
			require.Equal(t, model.RunStateQueued, second.State)

			into := standbyRepositories(t)
			kept.replay(t, into, first)
			kept.replay(t, into, second)
		})
	}
}

// A database that stays away for the whole budget fails the push with its reason, nothing is left
// that could queue the run later, and the same push is taken once the database is back.
func TestAPushWhoseBodyCannotBeStoredIsToldSoAndNeverQueued(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, testapplication.ExecutionOptions{}, 1<<30)
	kept.caller.Write("large", randomContent(t, 3<<20))
	requested, commit := kept.request(t), kept.snapshot(t, "")
	began := time.Now()

	output, err := kept.try(t, requested, commit)

	require.Error(t, err, output)
	require.Contains(t, output, "could not store this push for its standbys")
	require.Less(t, time.Since(began), 40*time.Second)
	require.Equal(t, model.RunStateWaiting, kept.run(t, requested.ID).State)
	kept.requireNoPack(t, requested.ID)

	kept.faulty.failures.Store(0)
	output, err = kept.try(t, requested, commit)

	require.NoError(t, err, output)
	require.NotContains(t, output, "Everything up-to-date")
	require.Equal(t, model.RunStateQueued, kept.run(t, requested.ID).State)
}

func TestAChunkWriteThatFailsOnceIsTriedAgain(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, testapplication.ExecutionOptions{}, 1)
	kept.caller.Write("large", randomContent(t, 3<<20))

	run := kept.push(t, kept.snapshot(t, ""))

	require.Equal(t, model.RunStateQueued, run.State)
	kept.replay(t, standbyRepositories(t), run)
}

// All chunks of a body are one commit: a slow commit is paid once.
func TestTheChunksOfAPushAreWrittenInOneTransaction(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, testapplication.ExecutionOptions{}, 0)
	kept.caller.Write("large", randomContent(t, 3<<20))

	run := kept.push(t, kept.snapshot(t, ""))

	var chunks, transactions int
	require.NoError(t, kept.application.Pool.QueryRow(t.Context(),
		`SELECT count(*), count(DISTINCT xmin::text) FROM pushed_pack_chunks WHERE receive_id = $1`, kept.pack(t, run.ID).ReceiveID).
		Scan(&chunks, &transactions))
	require.Greater(t, chunks, 3)
	require.Equal(t, 1, transactions)
}

// hangingChunks is a record whose chunk writes end only with their context.
type hangingChunks struct {
	*repository.RunRepository
	writing, ended chan struct{}
}

func (h hangingChunks) WritePushedPack(ctx context.Context, _ uuid.UUID, _ func(func([]byte) error) error) error {
	select {
	case h.writing <- struct{}{}:
	default:
	}
	<-ctx.Done()
	select {
	case h.ended <- struct{}{}:
	default:
	}
	return ctx.Err()
}

func hanging(t *testing.T) (*keeping, hangingChunks) {
	t.Helper()
	record := hangingChunks{writing: make(chan struct{}, 1), ended: make(chan struct{}, 1)}
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true, PushedPacks: func(runs *repository.RunRepository) service.PushedPacks {
		record.RunRepository = runs
		return record
	}})
	projectID, _ := project(t, application)
	return &keeping{intake: &intake{application: application, project: projectID, caller: testapplication.NewCheckout(t)}}, record
}

func TestTheServersStopEndsAChunkWriteThatHangs(t *testing.T) {
	t.Parallel()
	kept, record := hanging(t)
	kept.caller.Write("main.go", "package main\n")
	requested, commit := kept.request(t), kept.snapshot(t, "")
	began := time.Now()
	ended := make(chan error, 1)
	go func() {
		_, err := kept.try(t, requested, commit)
		ended <- err
	}()
	<-record.writing

	kept.application.Execution.Intake.Stop()

	require.Error(t, <-ended)
	require.Less(t, time.Since(began), 14*time.Second, "not the budget of the body but the stop")
}

// A client that gives up takes the write with it: its run is not queued behind its back.
func TestAClientThatLeavesEndsTheChunkWrite(t *testing.T) {
	t.Parallel()
	kept, record := hanging(t)
	kept.caller.Write("main.go", "package main\n")
	requested, commit := kept.request(t), kept.snapshot(t, "")
	kept.caller.Git("config", "http.lowSpeedLimit", "1000")
	kept.caller.Git("config", "http.lowSpeedTime", "2")

	output, err := kept.try(t, requested, commit)

	require.Error(t, err, output)
	select {
	case <-record.ended:
	case <-time.After(10 * time.Second):
		t.Fatal("the write outlived its request")
	}
	require.Equal(t, model.RunStateWaiting, kept.run(t, requested.ID).State)
}

func TestAPushOnABaseIsReplayedAfterTheOneItStandsOn(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, testapplication.ExecutionOptions{}, 0)
	kept.caller.Write("main.go", "package main\n")
	first := kept.push(t, kept.snapshot(t, ""))
	kept.caller.Write("more", "more")
	second := kept.push(t, kept.snapshot(t, kept.base(t, first.ID)))

	require.Empty(t, kept.pack(t, first.ID).Parent, "brought whole")
	require.Equal(t, kept.base(t, first.ID), kept.pack(t, second.ID).Parent, "what a replay must have first")
	into := standbyRepositories(t)
	kept.replay(t, into, first)
	kept.replay(t, into, second)
}

func TestARefusedTreesPushIsNotKept(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, testapplication.ExecutionOptions{TreeBounds: model.TreeBounds{MaximumFiles: 1, MaximumBytes: 1 << 20}}, 0)
	kept.caller.Write("1", "1")
	kept.caller.Write("2", "2")

	run := kept.push(t, kept.snapshot(t, ""))

	require.Equal(t, model.VerdictErrored, run.Verdict)
	_, err := kept.record.PushedPack(t.Context(), run.ID)
	require.ErrorIs(t, err, model.ErrNotFound)
}

func TestAServerWithoutStandbysKeepsNoPush(t *testing.T) {
	t.Parallel()
	var record *repository.RunRepository
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true, PushedPacks: func(runs *repository.RunRepository) service.PushedPacks {
		record = runs
		return nil
	}})
	projectID, _ := project(t, application)
	kept := &keeping{intake: &intake{application: application, project: projectID, caller: testapplication.NewCheckout(t)}, record: record}
	kept.caller.Write("main.go", "package main\n")

	run := kept.push(t, kept.snapshot(t, ""))

	require.NotEmpty(t, kept.base(t, run.ID))
	_, err := record.PushedPack(t.Context(), run.ID)
	require.ErrorIs(t, err, model.ErrNotFound)
}

// baseOrder is a remote that notes the state of the run when its base ref is written.
type baseOrder struct {
	*git.Repositories
	state func(run uuid.UUID) model.RunState
	seen  chan model.RunState
}

func (b *baseOrder) Accept(ctx context.Context, project, run uuid.UUID, snapshot model.Snapshot, base bool) error {
	if base {
		b.seen <- b.state(run)
	}
	return b.Repositories.Accept(ctx, project, run, snapshot, base)
}

func (b *baseOrder) PublishBase(ctx context.Context, project, run uuid.UUID, tree string) error {
	b.seen <- b.state(run)
	return b.Repositories.PublishBase(ctx, project, run, tree)
}

// beforeBase is a remote that notes, when a run's base ref is to be published, whether its commit is
// in the repository already. One that is not is written then: a base that cannot be published is
// tried again until the push gives up, long after the test has its answer.
type beforeBase struct {
	*git.Repositories
	there chan error
}

func (b beforeBase) PublishBase(ctx context.Context, project, run uuid.UUID, tree string) error {
	commit, err := git.BaseCommitID(tree)
	if err == nil {
		_, err = b.TreeOf(ctx, project, commit)
	}
	select {
	case b.there <- err:
	default: // the first time decides
	}
	if err != nil {
		if err := b.EnsureBaseCommits(ctx, project, []string{tree}); err != nil {
			return err
		}
	}
	return b.Repositories.PublishBase(ctx, project, run, tree)
}

// A queued run can be given out before its base is published: the commit it is checked out at is
// written before the queue.
func TestTheSnapshotCommitIsThereBeforeItsBaseIsPublished(t *testing.T) {
	t.Parallel()
	there := make(chan error, 1)
	options := testapplication.ExecutionOptions{Idle: true, IntakeRemote: func(remote *git.Repositories) service.Remote {
		return beforeBase{Repositories: remote, there: there}
	}}
	options.PushedPacks = func(record *repository.RunRepository) service.PushedPacks { return record }
	application := testapplication.NewWithExecution(t, postgres, options)
	projectID, _ := project(t, application)
	kept := &keeping{intake: &intake{application: application, project: projectID, caller: testapplication.NewCheckout(t)}}
	kept.caller.Write("main.go", "package main\n")

	run := kept.push(t, kept.snapshot(t, ""))

	require.Equal(t, model.RunStateQueued, run.State)
	require.NoError(t, <-there, "the commit is written before the queue")
}

// intakeClock is the clock of an intake that keeps its pushes; it holds each step to the server's bound.
func intakeClock(t *testing.T) *stepClock {
	t.Helper()
	return &stepClock{t: t, bounds: map[string]time.Duration{"recovery": 45 * time.Second, "packing": 15 * time.Second}}
}

// noBase is a remote whose base refs are never written: the second try takes all the time its push
// has.
type noBase struct {
	*git.Repositories
	clock *stepClock
	tries *atomic.Int32
}

func (b noBase) PublishBase(ctx context.Context, _, _ uuid.UUID, _ string) error {
	if b.tries.Add(1) == 2 {
		_ = b.clock.hang(ctx)
	}
	return errors.New("the ref cannot be written")
}

// A base that cannot be published costs its run nothing but the base: the push says so in its event
// once its time is over, and the run stays queued with the commit it is checked out at.
func TestAPushWhoseBaseCannotBePublishedStaysQueued(t *testing.T) {
	t.Parallel()
	clock, tries := intakeClock(t), &atomic.Int32{}
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		Idle: true, IntakeWithTimeout: clock.withTimeout,
		IntakeRemote: func(remote *git.Repositories) service.Remote {
			return noBase{Repositories: remote, clock: clock, tries: tries}
		},
		PushedPacks: func(record *repository.RunRepository) service.PushedPacks { return record },
	})
	projectID, _ := project(t, application)
	kept := &keeping{intake: &intake{application: application, project: projectID, caller: testapplication.NewCheckout(t)}}
	kept.caller.Write("main.go", "package main\n")

	run := kept.push(t, kept.snapshot(t, ""))

	require.Equal(t, model.RunStateQueued, run.State)
	require.Equal(t, int32(2), tries.Load(), "tried again until the push's time was over")
	application.Events.AwaitFields(t, map[string]string{
		"git.push": "accepted", "git.base_error": "the ref cannot be written", "degraded": "true",
	})
	commit, err := git.BaseCommitID(run.Tree)
	require.NoError(t, err)
	kept.caller.Git("-C", application.Execution.Remote.Path(projectID), "cat-file", "-e", commit)
}

// noBody is a remote that never gives a push's body while stuck.
type noBody struct {
	*git.Repositories
	clock *stepClock
	stuck *atomic.Bool
}

func (b noBody) PackOf(ctx context.Context, project, run uuid.UUID, commit string, output io.Writer) (string, error) {
	if b.stuck.Load() {
		return "", b.clock.hang(ctx)
	}
	return b.Repositories.PackOf(ctx, project, run, commit, output)
}

// The making of a body that never ends takes its own 15 s and not the push's whole time: the push
// is told so, its run waits on, and the same push is taken later.
func TestAPushWhoseBodyIsNeverMadeIsToldSoWithinItsBudget(t *testing.T) {
	t.Parallel()
	clock, stuck := intakeClock(t), &atomic.Bool{}
	stuck.Store(true)
	var record *repository.RunRepository
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		Idle: true, IntakeWithTimeout: clock.withTimeout,
		IntakeRemote: func(remote *git.Repositories) service.Remote {
			return noBody{Repositories: remote, clock: clock, stuck: stuck}
		},
		PushedPacks: func(runs *repository.RunRepository) service.PushedPacks {
			record = runs
			return runs
		},
	})
	projectID, _ := project(t, application)
	kept := &keeping{intake: &intake{application: application, project: projectID, caller: testapplication.NewCheckout(t)}, record: record}
	kept.caller.Write("main.go", "package main\n")
	requested, commit := kept.request(t), kept.snapshot(t, "")

	output, err := kept.try(t, requested, commit)

	require.Error(t, err, output)
	require.Contains(t, output, "could not store this push for its standbys")
	require.Equal(t, 15*time.Second, clock.at())
	require.Equal(t, model.RunStateWaiting, kept.run(t, requested.ID).State)
	kept.requireNoPack(t, requested.ID)
	stuck.Store(false)
	output, err = kept.try(t, requested, commit)
	require.NoError(t, err, output)
	require.Equal(t, model.RunStateQueued, kept.run(t, requested.ID).State)
}

// pushWindows is a remote that notes how long a push still has.
type pushWindows struct {
	*git.Repositories
	seen *boundsSeen
}

func (r pushWindows) PackOf(ctx context.Context, project, run uuid.UUID, commit string, output io.Writer) (string, error) {
	r.seen.note("the body's making", ctx)
	return r.Repositories.PackOf(ctx, project, run, commit, output)
}

func (r pushWindows) PublishBase(ctx context.Context, project, run uuid.UUID, tree string) error {
	r.seen.note("the taking", ctx)
	return r.Repositories.PublishBase(ctx, project, run, tree)
}

// Without options, as the server makes it, a push has its bounds of the real clock.
func TestAPushsBoundsByDefault(t *testing.T) {
	t.Parallel()
	seen := &boundsSeen{left: map[string][]time.Duration{}}
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		Idle:         true,
		IntakeRemote: func(remote *git.Repositories) service.Remote { return pushWindows{Repositories: remote, seen: seen} },
		PushedPacks:  func(record *repository.RunRepository) service.PushedPacks { return record },
	})
	projectID, _ := project(t, application)
	kept := &keeping{intake: &intake{application: application, project: projectID, caller: testapplication.NewCheckout(t)}}
	kept.caller.Write("main.go", "package main\n")

	kept.push(t, kept.snapshot(t, ""))

	seen.require(t, map[string]time.Duration{"the body's making": 15 * time.Second, "the taking": 45 * time.Second})
}

// With standbys the base ref follows the queue's commit; without them it is written with the
// accept, while the run still waits.
func TestTheBaseIsWrittenOnlyOnceTheRunIsQueued(t *testing.T) {
	t.Parallel()
	for name, test := range map[string]struct {
		keeps bool
		state model.RunState
	}{"with standbys": {true, model.RunStateQueued}, "without": {false, model.RunStateWaiting}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			seen := make(chan model.RunState, 1)
			var application *testapplication.Application
			options := testapplication.ExecutionOptions{Idle: true, IntakeRemote: func(remote *git.Repositories) service.Remote {
				return &baseOrder{Repositories: remote, seen: seen, state: func(run uuid.UUID) model.RunState {
					current, err := application.Runs.ByID(testapplication.Bounded(t), run)
					if err != nil {
						return model.RunState("")
					}
					return current.State
				}}
			}}
			if test.keeps {
				options.PushedPacks = func(record *repository.RunRepository) service.PushedPacks { return record }
			}
			application = testapplication.NewWithExecution(t, postgres, options)
			projectID, _ := project(t, application)
			kept := &keeping{intake: &intake{application: application, project: projectID, caller: testapplication.NewCheckout(t)}}
			kept.caller.Write("main.go", "package main\n")

			kept.push(t, kept.snapshot(t, ""))

			require.Equal(t, test.state, <-seen)
		})
	}
}

func TestTheSweepKeepsThePushOfAQueuedRunAndDropsTheRest(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, testapplication.ExecutionOptions{}, 0)
	kept.caller.Write("main.go", "package main\n")
	queued := kept.push(t, kept.snapshot(t, ""))
	orphan := uuid.Must(uuid.NewV7())
	writeChunk(t, kept.record, orphan, "a chunk no header names")

	removed, err := kept.record.SweepPushedPacks(t.Context(), time.Now().Add(time.Hour))

	require.NoError(t, err)
	require.Zero(t, removed)
	require.NotEmpty(t, kept.body(t, queued.ID))
	_, err = kept.record.PushedPackChunk(t.Context(), orphan, 0)
	require.ErrorIs(t, err, model.ErrNotFound)

	_, err = kept.application.Client(t, testapplication.AdminKey).CancelRun(t.Context(), apiclient.CancelRunParameters{ID: queued.ID}, nil)
	require.NoError(t, err)
	removed, err = kept.record.SweepPushedPacks(t.Context(), time.Now().Add(time.Hour))
	require.NoError(t, err)
	require.Equal(t, int64(1), removed)
}

// losingChunks says it wrote every chunk and writes none.
type losingChunks struct{ *repository.RunRepository }

func (losingChunks) WritePushedPack(_ context.Context, _ uuid.UUID, body func(func([]byte) error) error) error {
	return body(func([]byte) error { return nil })
}

func TestARunIsNeverQueuedWithoutThePackItsHeaderNames(t *testing.T) {
	t.Parallel()
	var record *repository.RunRepository
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true, PushedPacks: func(runs *repository.RunRepository) service.PushedPacks {
		record = runs
		return losingChunks{runs}
	}})
	project(t, application)
	caller := testapplication.NewCheckout(t)
	caller.Write("large", randomContent(t, 3<<20))
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)

	output, err := caller.Push(application.Server.URL+"/git/builder.git", requested.ID.String(), *requested.PushToken, caller.Snapshot()+":"+requested.RefName)

	require.Error(t, err, output) // a push that is not queued ends cut off, not ok (B167)
	run, err := application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateWaiting, run.State, "the header and the queue are one transaction")
	_, err = record.PushedPack(t.Context(), run.ID)
	require.ErrorIs(t, err, model.ErrNotFound)
}

// cutOnce cuts the first count, as a taking whose window ends does (B92).
type cutOnce struct {
	*git.Repositories
	cut atomic.Bool
}

func (c *cutOnce) Walk(ctx context.Context, project uuid.UUID, revision string, bounds model.TreeBounds) (model.TreeTotals, error) {
	if c.cut.CompareAndSwap(false, true) {
		return model.TreeTotals{}, service.ErrCountCut
	}
	return c.Repositories.Walk(ctx, project, revision, bounds)
}

func TestAPushKeptForACountCanBeReplayedBeforeItsRunIsQueued(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, testapplication.ExecutionOptions{Trees: func(remote *git.Repositories) service.Trees { return &cutOnce{Repositories: remote} }}, 0)
	kept.caller.Write("main.go", "package main\n")
	commit := kept.snapshot(t, "")

	run := kept.push(t, commit)

	require.Equal(t, model.RunStateWaiting, run.State)
	into := standbyRepositories(t)
	pack := kept.pack(t, run.ID)
	require.Equal(t, commit, pack.Tip)
	require.NoError(t, into.Replay(t.Context(), kept.project, run.ID, pack.Tip, bytes.NewReader(kept.body(t, run.ID))))
	snapshot, err := into.Snapshot(t.Context(), kept.project, run.ID)
	require.NoError(t, err)
	require.Equal(t, model.Snapshot{Commit: pack.Tip, Tree: pack.Tree}, snapshot)
}

// A kept push waiting for its count is the run's: after its ref was lost, a retry that brings
// another commit is refused.
func TestAnotherCommitThanTheKeptOneIsRefused(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, testapplication.ExecutionOptions{Trees: func(remote *git.Repositories) service.Trees { return &cutOnce{Repositories: remote} }}, 0)
	kept.caller.Write("main.go", "package main\n")
	requested, first := kept.request(t), kept.snapshot(t, "")
	output, err := kept.try(t, requested, first)
	require.NoError(t, err, output)
	require.Equal(t, model.RunStateWaiting, kept.run(t, requested.ID).State)
	require.NoError(t, kept.application.Execution.Remote.Discard(t.Context(), kept.project, requested.ID))
	kept.caller.Write("more", "more")

	output, err = kept.try(t, requested, kept.snapshot(t, ""))

	require.Error(t, err, output)
	require.Equal(t, model.RunStateWaiting, kept.run(t, requested.ID).State)
	require.Equal(t, first, kept.pack(t, requested.ID).Tip)
	_, err = kept.application.Execution.Remote.Snapshot(t.Context(), kept.project, requested.ID)
	require.Error(t, err, "the other commit is not the run's")

	other := uuid.Must(uuid.NewV7())
	writeChunk(t, kept.record, other, "body")
	err = kept.record.KeepPushedPack(t.Context(), kept.project, requested.ID,
		model.PushedPack{ReceiveID: other, Tip: strings.Repeat("1", 40), Chunks: 1, Bytes: 4})
	require.ErrorIs(t, err, model.ErrConflict)
}

// writeChunk writes a receive of one chunk.
func writeChunk(t *testing.T, record *repository.RunRepository, receive uuid.UUID, body string) {
	t.Helper()
	require.NoError(t, record.WritePushedPack(t.Context(), receive, func(chunk func([]byte) error) error { return chunk([]byte(body)) }))
}
