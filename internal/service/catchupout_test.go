package service_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// faultyPool is a pool of the application's database that asks fault before every statement
// outside a transaction, and before every transaction.
func faultyPool(t *testing.T, application *testapplication.Application, fault func(ctx context.Context) error) *pgxpool.Pool {
	t.Helper()
	config := application.Pool.Config().Copy()
	config.PrepareConn = func(ctx context.Context, _ *pgx.Conn) (bool, error) {
		if err := fault(ctx); err != nil {
			return true, err
		}
		return true, nil
	}
	pool, err := pgxpool.NewWithConfig(t.Context(), config)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return pool
}

// faultyRuns is a run service of its own over the application's record: fault is asked before
// every one of its statements and may fail or hold it.
func faultyRuns(t *testing.T, application *testapplication.Application, remote *git.Repositories, fault func(ctx context.Context) error) *service.RunService {
	t.Helper()
	pool := faultyPool(t, application, fault)
	runs, err := repository.NewRunRepository(&repository.RunRepositoryOptions{Pool: pool, Auditor: application.Audit})
	require.NoError(t, err)
	created, err := service.NewRunService(&service.RunServiceOptions{
		RunRepository: runs, Pins: remote, Trees: remote, TreeBounds: model.TreeBounds{MaximumFiles: 10000, MaximumBytes: 1000000},
	})
	require.NoError(t, err)
	return created
}

var errInterrupted = errors.New("the read is interrupted")

// acceptThenFail is a repository after whose accepts the next statement of the record fails once:
// the state read at the letting out of the run it accepted.
type acceptThenFail struct {
	*git.Repositories
	next   atomic.Bool
	failed atomic.Int32
}

func (r *acceptThenFail) Accept(ctx context.Context, project, run uuid.UUID, snapshot model.Snapshot, base bool) error {
	err := r.Repositories.Accept(ctx, project, run, snapshot, base)
	if err == nil {
		r.next.Store(true)
	}
	return err
}

func (r *acceptThenFail) fault(context.Context) error {
	if r.next.Swap(false) {
		r.failed.Add(1)
		return errInterrupted
	}
	return nil
}

// A waiting run whose state cannot be read at its letting out is let out by a later step, and its
// intake is woken then: the wake belongs to the letting out. Its body is damaged, and another run
// brings the commit between two tries of the same Lead.
func TestAWaitingRunLetOutLaterIsStillWoken(t *testing.T) {
	t.Parallel()
	kept, run := waitingKept(t)
	pack := kept.pack(t, run.ID)
	kept.loseRepository(t)
	remote := &acceptThenFail{Repositories: kept.application.Execution.Remote}
	attempts := 0
	var woken []uuid.UUID
	caughtUp, err := service.NewCatchUp(&service.CatchUpOptions{
		Record: &tableRecord{RunRepository: kept.record, damaged: pack.ReceiveID}, Remote: remote,
		RunService: faultyRuns(t, kept.application, remote.Repositories, remote.fault),
		Admit: func(id uuid.UUID) (func(), bool) {
			if attempts++; attempts == 3 {
				kept.caller.Git("push", "--quiet", remote.Path(kept.project), pack.Tip+":refs/accepted/"+uuid.NewString())
			}
			return kept.application.Execution.Intake.TryAdmit(id)
		},
		Woken: func(ids []uuid.UUID) { woken = append(woken, ids...) },
	})
	require.NoError(t, err)

	_ = caughtUp.Lead(t.Context())
	require.NoError(t, caughtUp.Lead(t.Context()))

	require.Positive(t, remote.failed.Load())
	require.Contains(t, woken, run.ID)
}

// stuckState holds the state read after every proof but the healthy run's until its context ends.
type stuckState struct {
	*git.Repositories
	clock   *stepClock
	healthy string
	armed   atomic.Bool
	hung    atomic.Int32
}

func (r *stuckState) EnsureBaseCommits(ctx context.Context, project uuid.UUID, trees []string) error {
	if len(trees) == 1 && trees[0] != r.healthy {
		r.armed.Store(true)
	}
	return r.Repositories.EnsureBaseCommits(ctx, project, trees)
}

func (r *stuckState) fault(ctx context.Context) error {
	if r.armed.Swap(false) {
		err := r.clock.hang(ctx)
		r.hung.Add(1)
		return err
	}
	return nil
}

// State reads that hang at the letting out of older runs cost those steps their bound and no
// later run its turn: the healthy one goes out within three tries of a pass shorter than their
// sum.
func TestAHangingStateReadAtTheLettingOutCostsNoProof(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, testapplication.ExecutionOptions{}, 0)
	var healthy *model.Run
	for _, content := range []string{"one", "two", "three", "four", "five"} {
		kept.caller.Write("main.go", "package main // "+content+"\n")
		healthy = kept.push(t, kept.snapshot(t, ""))
	}
	remote := &stuckState{Repositories: kept.application.Execution.Remote, healthy: healthy.Tree}
	options := &service.CatchUpOptions{Record: withoutPushes{kept.record}, RunService: faultyRuns(t, kept.application, remote.Repositories, remote.fault)}
	remote.clock = catchUpClock(t, options)
	options.Remote = remote
	caughtUp, err := service.NewCatchUp(options)
	require.NoError(t, err)

	for range 3 {
		_ = caughtUp.Lead(t.Context())
	}

	require.Positive(t, remote.hung.Load())
	require.True(t, caughtUp.Assignable(healthy.ID, uuid.Nil))
}

// A part that is here long before its split run waits for it, and its state is read when it goes
// out: one cancelled meanwhile is never given out.
func TestAPartHereBeforeItsSplitRunGoesOutBehindIt(t *testing.T) {
	t.Parallel()
	for name, cancelled := range map[string]bool{"waiting for it": false, "cancelled meanwhile": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			kept, parent, parts := splitKept(t, splitProject, api.RecipePart{Name: "go", Inputs: []string{"main.go"}}, api.RecipePart{Name: "all"})
			application, part := kept.application, parts["go"]
			running, err := application.Runs.Start(t.Context(), part.ID, model.Start{
				ImageDigest: testapplication.DigestOf(part.Image), Tree: part.Tree, WorkspaceCommit: part.Commit, ExecutionPolicy: application.Execution.Policy,
			}, model.Stages{})
			require.NoError(t, err)
			record := &tableRecord{RunRepository: kept.record, away: kept.pack(t, parent.ID).ReceiveID}
			remote := application.Execution.Remote
			pin, path := "refs/pins/"+part.ID.String(), remote.Path(kept.project)
			kept.caller.Git("fetch", "--quiet", path, pin+":"+pin)
			kept.loseRepository(t)
			require.NoError(t, remote.Ensure(t.Context(), kept.project))
			kept.caller.Git("push", "--quiet", path, pin+":"+pin)
			caughtUp := kept.catchUp(t, record)
			sent := service.WithheldAssignment(t, *running, caughtUp)
			require.ErrorIs(t, caughtUp.Lead(t.Context()), model.ErrCatchingUp)
			require.False(t, caughtUp.Assignable(part.ID, uuid.Nil), "its split run is not out")
			require.Empty(t, sent())
			if cancelled {
				_, err = application.Client(t, testapplication.AdminKey).CancelRun(t.Context(), apiclient.CancelRunParameters{ID: part.ID}, nil)
				require.NoError(t, err)
			}
			record.healed.Store(true)

			require.NoError(t, caughtUp.Lead(t.Context()))

			require.Equal(t, !cancelled, caughtUp.Assignable(part.ID, parent.ID))
			if cancelled {
				require.Empty(t, sent())
			}
		})
	}
}

// A part on its split run's own commit is here with it: nothing ends it, whatever fails at the
// state reads while its split run goes out and at its own.
func TestAPartOnItsSplitRunsCommitIsHereWithIt(t *testing.T) {
	t.Parallel()
	var record *repository.RunRepository
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true, PushedPacks: func(runs *repository.RunRepository) service.PushedPacks {
		record = runs
		return runs
	}})
	_, commit := splitProject(t, application, api.RecipePart{Name: "all"})
	parent := takeRef(t, application, commit)
	part := partsOfRun(t, application, parent.ID)["all"]
	require.Equal(t, commit, part.Commit)
	remote := application.Execution.Remote
	var caughtUp *service.CatchUp
	var early, once, healed atomic.Bool
	var failed atomic.Int32
	early.Store(true)
	runs := faultyRuns(t, application, remote, func(context.Context) error {
		if early.Load() && caughtUp.Assignable(parent.ID, uuid.Nil) || once.Swap(false) {
			failed.Add(1)
			return errInterrupted
		}
		return nil
	})
	began := time.Now()
	clock := 0
	caughtUp, err := service.NewCatchUp(&service.CatchUpOptions{
		Record: record, Remote: remote, RunService: runs,
		Now: func() time.Time {
			if clock++; clock == 1 {
				return began
			}
			early.Store(false)
			return began.Add(11 * time.Minute)
		},
		Admit: func(id uuid.UUID) (func(), bool) {
			if id == part.ID && !healed.Load() {
				once.Store(true)
			}
			return application.Execution.Intake.TryAdmit(id)
		},
	})
	require.NoError(t, err)

	_ = caughtUp.Lead(t.Context())
	_ = caughtUp.Lead(t.Context())

	require.Positive(t, failed.Load())
	require.False(t, partsOfRun(t, application, parent.ID)["all"].State.Ended())
	healed.Store(true)
	require.NoError(t, caughtUp.Lead(t.Context()))
	require.True(t, caughtUp.Assignable(part.ID, parent.ID))
}

// headerFailsOnce is a record whose next header read fails once armed.
type headerFailsOnce struct {
	*tableRecord
	armed atomic.Bool
}

func (r *headerFailsOnce) PushedPack(ctx context.Context, run uuid.UUID) (model.PushedPack, error) {
	if r.armed.Swap(false) {
		return model.PushedPack{}, errInterrupted
	}
	return r.tableRecord.PushedPack(ctx, run)
}

// slowListing is a repository whose pass spends more than half its bound before the replays.
type slowListing struct {
	*git.Repositories
	clock *stepClock
}

func (r slowListing) RunCommits(ctx context.Context, project uuid.UUID) (map[uuid.UUID]git.RunCommit, error) {
	refs, err := r.Repositories.RunCommits(ctx, project)
	if len(refs) == 0 {
		r.clock.spend(2500 * time.Millisecond)
	}
	return refs, err
}

// A replay that the pass's bound cut goes last too: a header that never comes starves no other
// push where the pass's end comes first.
func TestAReplayCutByThePassGoesLast(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, testapplication.ExecutionOptions{}, 0)
	var runs []*model.Run
	for _, content := range []string{"stuck", "healthy"} {
		kept.caller.Write("main.go", "package main // "+content+"\n")
		runs = append(runs, kept.push(t, kept.snapshot(t, "")))
	}
	kept.loseRepository(t)
	options := &service.CatchUpOptions{RunService: kept.application.Runs, PassBound: 4 * time.Second, ReplayBound: 2 * time.Second}
	clock := catchUpClock(t, options)
	options.Remote = slowListing{Repositories: kept.application.Execution.Remote, clock: clock}
	options.Record = &stuckHeaders{RunRepository: kept.record, stalled: []uuid.UUID{runs[0].ID}, clock: clock}
	caughtUp, err := service.NewCatchUp(options)
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		_ = caughtUp.Lead(t.Context())
		return caughtUp.Assignable(runs[1].ID, uuid.Nil)
	}, testapplication.AwaitDeadline, 10*time.Millisecond)
}

// otherTip is a record whose header names another commit than the run's once armed.
type otherTip struct {
	*repository.RunRepository
	commit string
	armed  atomic.Bool
}

func (r *otherTip) PushedPack(ctx context.Context, run uuid.UUID) (model.PushedPack, error) {
	pack, err := r.RunRepository.PushedPack(ctx, run)
	if r.armed.Load() {
		pack.Tip = r.commit
	}
	return pack, err
}

// A run this leader's own intake queued whose kept push names another commit ends, as one whose
// record and push disagree does: it is not left pending.
func TestARunTakenOnWithAnotherCommitsPushEnds(t *testing.T) {
	t.Parallel()
	kept, run := waitingKept(t)
	intake := kept.application.Execution.Intake
	record := &otherTip{RunRepository: kept.record}
	release, admitted := intake.TryAdmit(run.ID)
	require.True(t, admitted)
	caughtUp, err := service.NewCatchUp(allBounded(t, &service.CatchUpOptions{
		Record: record, Remote: kept.application.Execution.Remote, RunService: kept.application.Runs, Admit: intake.TryAdmit,
	}))
	require.NoError(t, err)
	require.ErrorIs(t, caughtUp.Lead(t.Context()), model.ErrCatchingUp)
	release()
	taken, err := intake.Reconcile(t.Context(), *run)
	require.NoError(t, err)
	require.True(t, taken.Queued())
	record.commit = kept.base(t, run.ID)
	record.armed.Store(true)

	require.NoError(t, caughtUp.Lead(t.Context()))

	require.Equal(t, model.SummaryFilesLost, kept.run(t, run.ID).Summary)
}

// unreadableHeader is a record whose header of one run's push cannot be read, not for lack of
// time.
type unreadableHeader struct {
	*repository.RunRepository
	run uuid.UUID
}

func (r unreadableHeader) PushedPack(ctx context.Context, run uuid.UUID) (model.PushedPack, error) {
	if run == r.run {
		return model.PushedPack{}, errInterrupted
	}
	return r.RunRepository.PushedPack(ctx, run)
}

// A pass that returns with an error still lets out what is here: a waiting run is handed to its
// intake while a newer push's header cannot be read.
func TestAPassThatFailsStillLetsOutWhatIsHere(t *testing.T) {
	t.Parallel()
	trees := &cutWhenArmed{}
	kept := newKeeping(t, testapplication.ExecutionOptions{Trees: func(remote *git.Repositories) service.Trees {
		trees.Repositories = remote
		return trees
	}}, 0)
	trees.armed.Store(true)
	kept.caller.Write("main.go", "package main // older\n")
	older := kept.push(t, kept.snapshot(t, ""))
	kept.caller.Write("main.go", "package main // newer\n")
	newer := kept.push(t, kept.snapshot(t, ""))
	require.Equal(t, model.RunStateWaiting, kept.run(t, older.ID).State)
	kept.loseRepository(t)
	var woken []uuid.UUID
	caughtUp, err := service.NewCatchUp(&service.CatchUpOptions{
		Record: unreadableHeader{RunRepository: kept.record, run: newer.ID}, Remote: kept.application.Execution.Remote,
		RunService: kept.application.Runs, Admit: kept.application.Execution.Intake.TryAdmit,
		Woken: func(ids []uuid.UUID) { woken = append(woken, ids...) },
	})
	require.NoError(t, err)

	require.Error(t, caughtUp.Lead(t.Context()))

	require.Equal(t, []uuid.UUID{older.ID}, woken)
}

// A header that cannot be read is its own push's failure: a newer run, taken in by this leader's
// own intake, goes out all the same.
func TestAnUnreadableHeaderStopsNoOtherPush(t *testing.T) {
	t.Parallel()
	trees := &cutWhenArmed{}
	kept := newKeeping(t, testapplication.ExecutionOptions{Trees: func(remote *git.Repositories) service.Trees {
		trees.Repositories = remote
		return trees
	}}, 0)
	trees.armed.Store(true)
	kept.caller.Write("main.go", "package main // older\n")
	older := kept.push(t, kept.snapshot(t, ""))
	kept.caller.Write("main.go", "package main // newer\n")
	newer := kept.push(t, kept.snapshot(t, ""))
	require.Equal(t, model.RunStateWaiting, kept.run(t, newer.ID).State)
	caughtUp, err := service.NewCatchUp(&service.CatchUpOptions{
		Record: unreadableHeader{RunRepository: kept.record, run: older.ID}, Remote: kept.application.Execution.Remote,
		RunService: kept.application.Runs, Admit: kept.application.Execution.Intake.TryAdmit,
	})
	require.NoError(t, err)
	trees.armed.Store(false)
	_, err = kept.application.Execution.Intake.Reconcile(t.Context(), *kept.run(t, newer.ID))
	require.NoError(t, err)

	require.ErrorIs(t, caughtUp.Lead(t.Context()), model.ErrCatchingUp)

	require.NoError(t, caughtUp.Ready(kept.project))
	require.True(t, caughtUp.Assignable(newer.ID, uuid.Nil))
	require.False(t, caughtUp.Assignable(older.ID, uuid.Nil))
}

// What a former leader left of a project is let out in one step (B174): a free slot takes the run
// whose turn it is among the ones that may be given, so while the runs of the project leave one by
// one, the oldest is given before a run that goes first.
func TestTheRunsOfAProjectAreLetOutInOneStep(t *testing.T) {
	t.Parallel()
	kept, first, second := twoDependent(t)
	kept.loseRepository(t)
	var caughtUp *service.CatchUp
	var seen [][2]bool
	caughtUp, err := service.NewCatchUp(&service.CatchUpOptions{
		Record: kept.record, Remote: kept.application.Execution.Remote, RunService: kept.application.Runs,
		Wake: func() {
			seen = append(seen, [2]bool{caughtUp.Assignable(first.ID, uuid.Nil), caughtUp.Assignable(second.ID, uuid.Nil)})
		},
	})
	require.NoError(t, err)

	require.NoError(t, caughtUp.Lead(t.Context()))

	requireCaughtUp(t, kept, caughtUp, first, second)
	require.Contains(t, seen, [2]bool{true, true})
	require.NotContains(t, seen, [2]bool{true, false}, "the older run alone")
	require.NotContains(t, seen, [2]bool{false, true}, "the younger run alone")
}

// runReads are the reads of single runs: hangs is asked as each begins, with how often the run has
// been read by then, and a read it hangs stands until its bound.
type runReads struct {
	clock *stepClock
	read  map[uuid.UUID]int
	hangs func(run uuid.UUID, read int) bool
}

func (r *runReads) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if strings.Contains(data.SQL, "-- name: GetRun :one") {
		if run, ok := data.Args[0].(uuid.UUID); ok {
			r.read[run]++
			if r.hangs(run, r.read[run]) {
				_ = r.clock.hang(ctx)
			}
		}
	}
	return ctx
}

func (r *runReads) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// tracedRuns is a run service of its own over the application's record, whose reads hangs sees.
func tracedRuns(t *testing.T, kept *keeping, clock *stepClock, hangs func(run uuid.UUID, read int) bool) *service.RunService {
	t.Helper()
	config := kept.application.Pool.Config().Copy()
	config.ConnConfig.Tracer = &runReads{clock: clock, read: map[uuid.UUID]int{}, hangs: hangs}
	pool, err := pgxpool.NewWithConfig(t.Context(), config)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	record, err := repository.NewRunRepository(&repository.RunRepositoryOptions{Pool: pool, Auditor: kept.application.Audit})
	require.NoError(t, err)
	remote := kept.application.Execution.Remote
	runs, err := service.NewRunService(&service.RunServiceOptions{
		RunRepository: record, Pins: remote, Trees: remote, TreeBounds: model.TreeBounds{MaximumFiles: 10000, MaximumBytes: 1000000},
	})
	require.NoError(t, err)
	return runs
}

// A read that hangs at a letting out holds what was ready before it for its bound, and no longer:
// the reads behind it find those runs let out.
func TestAHungReadHoldsTheReadyRunsForOneBound(t *testing.T) {
	t.Parallel()
	kept, ready, hanging := twoDependent(t)
	kept.caller.Write("third", "behind the one that hangs")
	behind := kept.push(t, kept.snapshot(t, ""))
	kept.loseRepository(t)
	var caughtUp *service.CatchUp
	var assignable []bool // the ready run, as the letting out of the last one read it
	// each run's first read is its replay's, its second the letting out's
	options := &service.CatchUpOptions{Record: kept.record}
	clock := catchUpClock(t, options)
	runs := tracedRuns(t, kept, clock, func(run uuid.UUID, read int) bool {
		if run == behind.ID && read == 2 {
			assignable = append(assignable, caughtUp.Assignable(ready.ID, uuid.Nil))
		}
		return run == hanging.ID && read == 2
	})
	options.Remote, options.RunService = kept.application.Execution.Remote, runs
	caughtUp, err := service.NewCatchUp(options)
	require.NoError(t, err)

	_ = caughtUp.Lead(t.Context()) // the hung read is its failure, the next pass lets that run out

	require.Equal(t, []bool{true}, assignable)
}

// A run whose read hung at its letting out is let out last, and what is ready by then does not
// wait for its read.
func TestARunWhoseReadHungHoldsNoOtherBackAgain(t *testing.T) {
	t.Parallel()
	kept, hanging, other := twoDependent(t)
	kept.loseRepository(t)
	brought := false
	record := &faultyRecord{RunRepository: kept.record, hidden: func(run uuid.UUID) bool { return run == other.ID && !brought }}
	var caughtUp *service.CatchUp
	var assignable []bool // the other run, as each hanging read began once the source had brought it
	// the first read of the hanging run is its replay's
	options := &service.CatchUpOptions{
		Record:  record,
		Sources: []func(context.Context, uuid.UUID) error{func(context.Context, uuid.UUID) error { brought = true; return nil }},
	}
	clock := catchUpClock(t, options)
	runs := tracedRuns(t, kept, clock, func(run uuid.UUID, read int) bool {
		if run != hanging.ID || read == 1 {
			return false
		}
		if brought {
			assignable = append(assignable, caughtUp.Assignable(other.ID, uuid.Nil))
		}
		return true
	})
	options.Remote, options.RunService = kept.application.Execution.Remote, runs
	caughtUp, err := service.NewCatchUp(options)
	require.NoError(t, err)

	require.ErrorIs(t, caughtUp.Lead(t.Context()), model.ErrCatchingUp)

	require.NotEmpty(t, assignable)
	require.NotContains(t, assignable, false, "a run that is here waits for no hanging read")
}

// A leadership that ends while runs are let out hands none of them to the intake.
func TestALeadershipThatEndedWhileLettingOutWakesNoIntake(t *testing.T) {
	t.Parallel()
	kept, run := waitingKept(t)
	kept.loseRepository(t)
	var caughtUp *service.CatchUp
	var woken []uuid.UUID
	ended := false
	caughtUp, err := service.NewCatchUp(&service.CatchUpOptions{
		Record: kept.record, Remote: kept.application.Execution.Remote, RunService: kept.application.Runs,
		Woken: func(runs []uuid.UUID) { woken = append(woken, runs...) },
		Wake: func() {
			if !ended && caughtUp.Assignable(run.ID, uuid.Nil) {
				ended = true
				caughtUp.Forget()
			}
		},
	})
	require.NoError(t, err)

	_ = caughtUp.Lead(t.Context()) // of the leadership that ends under it

	require.True(t, ended)
	require.Empty(t, woken)
}

// An admission refused at a letting out costs no time and does not end the step: the ready runs on
// both sides of it are let out together.
func TestARefusedAdmissionDoesNotSplitTheStep(t *testing.T) {
	t.Parallel()
	var trees *cutOnce
	kept := newKeeping(t, testapplication.ExecutionOptions{Trees: func(remote *git.Repositories) service.Trees {
		trees = &cutOnce{Repositories: remote}
		return trees
	}}, 0)
	kept.caller.Write("main.go", "package main\n")
	trees.cut.Store(true) // the first count goes through
	older := kept.push(t, kept.snapshot(t, ""))
	trees.cut.Store(false)
	kept.caller.Write("second", "waits for its count")
	waiting := kept.push(t, kept.snapshot(t, ""))
	kept.caller.Write("third", "behind the one that waits")
	younger := kept.push(t, kept.snapshot(t, ""))
	require.Equal(t, model.RunStateWaiting, waiting.State)
	kept.loseRepository(t)
	var caughtUp *service.CatchUp
	var seen [][2]bool
	admissions := 0
	caughtUp, err := service.NewCatchUp(&service.CatchUpOptions{
		Record: kept.record, Remote: kept.application.Execution.Remote, RunService: kept.application.Runs,
		Admit: func(id uuid.UUID) (func(), bool) {
			if id == waiting.ID {
				admissions++
			}
			return func() {}, id != waiting.ID || admissions != 2 // its replay's, then its letting out's
		},
		Wake: func() {
			seen = append(seen, [2]bool{caughtUp.Assignable(older.ID, uuid.Nil), caughtUp.Assignable(younger.ID, uuid.Nil)})
		},
	})
	require.NoError(t, err)

	_ = caughtUp.Lead(t.Context()) // the refusal is its failure

	require.GreaterOrEqual(t, admissions, 2)
	require.Contains(t, seen, [2]bool{true, true})
	require.NotContains(t, seen, [2]bool{true, false}, "the older run alone")
}
