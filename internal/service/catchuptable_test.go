package service_test

import (
	"cmp"
	"context"
	"errors"
	"slices"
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
	"github.com/govengers/builder/pkg/apiclient"
)

// cutWhenArmed cuts every count while armed: its pushes wait for theirs.
type cutWhenArmed struct {
	*git.Repositories
	armed atomic.Bool
}

// ParentTree hides the base while armed: a count from the base's totals would walk nothing.
func (c *cutWhenArmed) ParentTree(ctx context.Context, project uuid.UUID, commit string) (string, error) {
	if c.armed.Load() {
		return "", nil
	}
	return c.Repositories.ParentTree(ctx, project, commit)
}

func (c *cutWhenArmed) Walk(ctx context.Context, project uuid.UUID, revision string, bounds model.TreeBounds) (model.TreeTotals, error) {
	if c.armed.Load() {
		return model.TreeTotals{}, service.ErrCountCut
	}
	return c.Repositories.Walk(ctx, project, revision, bounds)
}

// tableRecord is a record with one push of each fault, until healed.
type tableRecord struct {
	*repository.RunRepository
	healed atomic.Bool
	// away is the receive whose chunks cannot be read, damaged the one whose chunks are not the
	// header's, hidden the run whose push the record lacks.
	away, damaged, hidden uuid.UUID
	// stuck is the receive of a push whose chunks never come.
	stuck uuid.UUID
	// clock is the time of the bounds, the real one when nil.
	clock *stepClock
}

// hang is a step that never answers.
func (r *tableRecord) hang(ctx context.Context) error {
	if r.clock != nil {
		return r.clock.hang(ctx)
	}
	<-ctx.Done()
	return ctx.Err()
}

func (r *tableRecord) PushedPack(ctx context.Context, run uuid.UUID) (model.PushedPack, error) {
	if run == r.hidden && !r.healed.Load() {
		return model.PushedPack{}, model.ErrNotFound
	}
	return r.RunRepository.PushedPack(ctx, run)
}

func (r *tableRecord) PushedPackChunk(ctx context.Context, receive uuid.UUID, number int) ([]byte, error) {
	if receive == r.stuck {
		return nil, r.hang(ctx)
	}
	body, err := r.RunRepository.PushedPackChunk(ctx, receive, number)
	switch {
	case r.healed.Load():
	case receive == r.away:
		return nil, errors.New("the database is away")
	case receive == r.damaged && len(body) > 0:
		body = slices.Clone(body)
		body[len(body)-1] ^= 1
	}
	return body, err
}

// fault makes the record fail as the named push of the table does.
func (r *tableRecord) fault(push string, receive, base uuid.UUID) {
	switch push {
	case "unreadable for now":
		r.away = receive
	case "base gone":
		r.hidden = base
	case "damaged":
		r.damaged = receive
	case "out of time":
		r.stuck = receive
	}
}

// source is the named source of the table; the one that has the push heals the record.
func (r *tableRecord) source(kind string) func(context.Context, uuid.UUID) error {
	return func(ctx context.Context, _ uuid.UUID) error {
		switch kind {
		case "has it":
			r.healed.Store(true)
		case "fails":
			return errors.New("the origin is away")
		case "hangs":
			return r.hang(ctx)
		}
		return nil
	}
}

// The catch-up's one procedure (B167), every push against every state of its run and every kind of
// source: kept, held back or lost, and the project open after the first pass in each. A push is a test of
// its own, since the shards of a check divide the tests and not their rows.
func TestTheCatchUpsProcedureBaseGone(t *testing.T) {
	t.Parallel()
	catchUpRows(t, "base gone")
}

func TestTheCatchUpsProcedureDamaged(t *testing.T) {
	t.Parallel()
	catchUpRows(t, "damaged")
}

func TestTheCatchUpsProcedureReplayable(t *testing.T) {
	t.Parallel()
	catchUpRows(t, "replayable")
}

func TestTheCatchUpsProcedureUnreadableForNow(t *testing.T) {
	t.Parallel()
	catchUpRows(t, "unreadable for now")
}

// catchUpRows are the table's rows of one push.
func catchUpRows(t *testing.T, push string) {
	t.Helper()
	for _, state := range []string{"waiting", "queued", "running", "ended"} {
		for _, source := range []string{"has it", "answers without it", "fails", "hangs"} {
			t.Run(push+", "+state+", a source that "+source+", another push's replay using up the pass", func(t *testing.T) {
				t.Parallel()
				catchUpOne(t, tableCase{push: push, state: state, source: source, busy: true})
			})
			for _, shared := range []bool{false, true} {
				name := push + ", " + state + ", a source that " + source
				if shared {
					name += ", the commit another run's too"
				}
				t.Run(name, func(t *testing.T) {
					t.Parallel()
					catchUpOne(t, tableCase{push: push, state: state, source: source, shared: shared})
				})
			}
		}
	}
}

// A replay that runs out of time ends no run by proof, and none at all whose commit another run
// brought.
func TestAPushWhoseReplayRunsOutOfTime(t *testing.T) {
	t.Parallel()
	for _, state := range []string{"waiting", "queued", "running"} {
		for _, shared := range []bool{false, true} {
			name := "out of time, " + state + ", a source that answers without it"
			if shared {
				name += ", the commit another run's too"
			}
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				catchUpOne(t, tableCase{push: "out of time", state: state, source: "answers without it", shared: shared})
			})
		}
	}
}

// The table's clock is a test's. Here each kind of bound cuts a step that hangs on the real one; a
// proof's does in TestAHangingLastLookEndsWithItsBound.
func TestTheCatchUpsBoundsOnTheRealClock(t *testing.T) {
	t.Parallel()
	for name, one := range map[string]tableCase{
		"pass":   {push: "replayable", state: "running", source: "answers without it", busy: true, realPass: realBound},
		"replay": {push: "out of time", state: "running", source: "answers without it", realReplay: realBound},
		"source": {push: "damaged", state: "running", source: "hangs", realSource: realBound},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			catchUpOne(t, one)
		})
	}
}

const realBound = 3 * time.Second

// leadUntil leads and answers the last try's error. Short bounds are there so that a stuck read
// ends, and a loaded host may miss them with the healthy work too: it asks again, as the server
// does, until there.
func leadUntil(t *testing.T, caughtUp *service.CatchUp, short bool, there func() bool) error {
	t.Helper()
	if !short {
		return caughtUp.Lead(t.Context())
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*testapplication.AwaitDeadline) // a try takes several bounds
	defer cancel()
	left := caughtUp.Lead(ctx)
	for !there() && ctx.Err() == nil {
		left = caughtUp.Lead(ctx)
	}
	require.NoError(t, ctx.Err(), "a step does not end with its bound, or the row never has what it waits for")
	return left
}

// tableCase is one of the table. shared is a commit a healthy run of the same tree and base
// brought before (B67), busy another, older push whose replay takes all of a pass.
type tableCase struct {
	push, state, source string
	shared, busy        bool
	// one of them set is that bound on the real clock, the others the server's; none is the test's clock.
	realPass, realReplay, realSource time.Duration
}

func catchUpOne(t *testing.T, one tableCase) {
	t.Helper()
	push, state, source, shared, busy := one.push, one.state, one.source, one.shared, one.busy
	trees := &cutWhenArmed{}
	kept := newKeeping(t, testapplication.ExecutionOptions{Trees: func(remote *git.Repositories) service.Trees {
		trees.Repositories = remote
		return trees
	}}, 0)
	var stuck *model.Run
	if busy {
		kept.caller.Write("main.go", "package main // another\n")
		stuck = kept.push(t, kept.snapshot(t, ""))
	}
	kept.caller.Write("main.go", "package main\n")
	base := kept.push(t, kept.snapshot(t, ""))
	kept.caller.Write("more", "on the base of the first")
	commit := kept.snapshot(t, kept.base(t, base.ID))
	trees.armed.Store(state == "waiting")
	run := kept.push(t, commit)
	if shared {
		kept.push(t, commit)
	}
	pack, err := kept.record.PushedPack(t.Context(), run.ID)
	require.NoError(t, err)
	switch state {
	case "running":
		_, err = kept.application.Runs.Start(t.Context(), run.ID, model.Start{
			ImageDigest: testapplication.DigestOf(sandboxImage), Tree: run.Tree, WorkspaceCommit: run.Commit, ExecutionPolicy: kept.application.Execution.Policy,
		}, model.Stages{})
		require.NoError(t, err)
	case "ended":
		_, err = kept.application.Client(t, testapplication.AdminKey).CancelRun(t.Context(), apiclient.CancelRunParameters{ID: run.ID}, nil)
		require.NoError(t, err)
	}
	was := *kept.run(t, run.ID)
	require.Equal(t, state == "waiting", was.State == model.RunStateWaiting, "a waiting run of the table waits")
	record := &tableRecord{RunRepository: kept.record}
	real := one.realPass+one.realReplay+one.realSource != 0
	replayBound := one.realReplay
	switch {
	case busy: // no shorter than a pass
		record.stuck, replayBound = kept.pack(t, stuck.ID).ReceiveID, 2*time.Minute+time.Second
	case push == "out of time": // so short that a pass is never over
		replayBound = 3 * time.Second
	}
	record.fault(push, pack.ReceiveID, base.ID)
	kept.loseRepository(t)
	trees.armed.Store(false) // the intake that takes a replayed push over counts it
	var passed atomic.Int64
	options := &service.CatchUpOptions{
		Record: record, Remote: kept.application.Execution.Remote, RunService: kept.application.Runs,
		PassBound: one.realPass, ReplayBound: replayBound, SourceBound: cmp.Or(one.realSource, 20*time.Second), // not a proof's
		Admit: kept.application.Execution.Intake.TryAdmit,
		Woken: func(runs []uuid.UUID) {
			for _, id := range runs {
				_, err := kept.application.Execution.Intake.Reconcile(testapplication.Bounded(t), *kept.run(t, id))
				assert.NoError(t, err)
			}
		},
		Now:     func() time.Time { return time.Now().Add(time.Duration(passed.Load())) },
		Sources: []func(context.Context, uuid.UUID) error{record.source(source)},
	}
	if !real {
		record.clock = catchUpClock(t, options)
	}
	caughtUp, err := service.NewCatchUp(options)
	require.NoError(t, err)

	// Where another run's push brings the commit, only a base that is gone keeps it away.
	fault := push != "replayable" && state != "ended" && (!shared || push == "base gone")
	// A replay that ran out of time is a passing failure: nothing of its project is lost by proof.
	lost := fault && source == "answers without it" && push != "unreadable for now" && push != "out of time" && !busy
	held := fault && source != "has it" && !lost
	// The row has what it waits for: its project open and, unless its run is kept back or lost, the
	// run proven and, a waiting one, taken on.
	left := leadUntil(t, caughtUp, real, func() bool {
		if caughtUp.Ready(kept.project) != nil {
			return false
		}
		return held || lost || caughtUp.Assignable(run.ID, uuid.Nil) && (state != "waiting" || kept.run(t, run.ID).State == model.RunStateQueued)
	})

	require.NoError(t, caughtUp.Ready(kept.project))
	after := kept.run(t, run.ID)
	switch {
	case lost:
		require.Equal(t, model.SummaryFilesLost, after.Summary)
		require.False(t, caughtUp.Assignable(run.ID, uuid.Nil), "an ended run is never released")
	case held:
		require.ErrorIs(t, left, model.ErrCatchingUp)
		require.Equal(t, was.State, after.State)
		require.False(t, caughtUp.Assignable(run.ID, uuid.Nil))
		passed.Store(int64(10 * time.Minute))
		require.NoError(t, caughtUp.Lead(t.Context()))
		require.Equal(t, model.SummaryFilesLost, kept.run(t, run.ID).Summary)
	default:
		requireKept(t, kept, caughtUp, was, pack.Tip)
	}
}

// requireKept is a row whose run keeps its files: proven, a waiting one handed to its intake.
func requireKept(t *testing.T, kept *keeping, caughtUp *service.CatchUp, was model.Run, tip string) {
	t.Helper()
	want := was.State
	if want == model.RunStateWaiting { // handed to its intake
		want = model.RunStateQueued
	}
	require.Equal(t, want, kept.run(t, was.ID).State)
	require.True(t, caughtUp.Assignable(was.ID, uuid.Nil))
	switch {
	case was.State.Ended():
	case was.State == model.RunStateWaiting:
		refs, err := kept.application.Execution.Remote.PushedRefs(t.Context(), kept.project, was.ID)
		require.NoError(t, err)
		require.Equal(t, tip, refs.Accepted)
	default:
		refs, err := kept.application.Execution.Remote.RunCommits(t.Context(), kept.project)
		require.NoError(t, err)
		require.Contains(t, []string{refs[was.ID].Accepted.Commit, refs[was.ID].Pinned.Commit}, tip)
	}
}
