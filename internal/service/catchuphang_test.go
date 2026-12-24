package service_test

import (
	"context"
	"io"
	"maps"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
)

// hungStep hangs the first call made within one bounded step of the server: within the turn-th
// bound its function asked for. A step without its bound, or whose call got another context, is
// never met.
type hungStep struct {
	clock *stepClock
	name  string
	turn  int
	met   atomic.Bool
}

func (h *hungStep) at(ctx context.Context) error {
	for bound := boundOf(ctx); bound != nil; bound = boundOf(bound.Context) {
		if bound.step == h.name && bound.turn == h.turn && !h.met.Swap(true) {
			return h.clock.hang(ctx)
		}
	}
	return nil
}

// hungRemote is a repository in which the step hangs.
type hungRemote struct {
	*git.Repositories
	step *hungStep
}

func (r hungRemote) Ensure(ctx context.Context, project uuid.UUID) error {
	if err := r.step.at(ctx); err != nil {
		return err
	}
	return r.Repositories.Ensure(ctx, project)
}

func (r hungRemote) RunCommits(ctx context.Context, project uuid.UUID) (map[uuid.UUID]git.RunCommit, error) {
	if err := r.step.at(ctx); err != nil {
		return nil, err
	}
	return r.Repositories.RunCommits(ctx, project)
}

func (r hungRemote) Replay(ctx context.Context, project, run uuid.UUID, commit string, body io.Reader) error {
	if err := r.step.at(ctx); err != nil {
		return err
	}
	return r.Repositories.Replay(ctx, project, run, commit, body)
}

func (r hungRemote) TreeOf(ctx context.Context, project uuid.UUID, commit string) (string, error) {
	if err := r.step.at(ctx); err != nil {
		return "", err
	}
	return r.Repositories.TreeOf(ctx, project, commit)
}

func (r hungRemote) Whole(ctx context.Context, project uuid.UUID, object string) error {
	if err := r.step.at(ctx); err != nil {
		return err
	}
	return r.Repositories.Whole(ctx, project, object)
}

// hungRecord is the table's record in which the step hangs.
type hungRecord struct {
	*tableRecord
	step *hungStep
}

func (r hungRecord) PushedPack(ctx context.Context, run uuid.UUID) (model.PushedPack, error) {
	if err := r.step.at(ctx); err != nil {
		return model.PushedPack{}, err
	}
	return r.tableRecord.PushedPack(ctx, run)
}

// keptOrLost are a kept push whose repository is gone, and one whose body is damaged too.
func keptOrLost(damaged bool) func(t *testing.T) (*keeping, *tableRecord, *model.Run) {
	return func(t *testing.T) (*keeping, *tableRecord, *model.Run) {
		t.Helper()
		kept := newKeeping(t, testapplication.ExecutionOptions{}, 0)
		kept.caller.Write("main.go", "package main\n")
		run := kept.push(t, kept.snapshot(t, ""))
		record := &tableRecord{RunRepository: kept.record}
		if damaged {
			record.damaged = kept.pack(t, run.ID).ReceiveID
		}
		kept.loseRepository(t)
		return kept, record, run
	}
}

// lostSplit is a split run whose files are gone and whose push is no longer kept.
func lostSplit(t *testing.T) (*keeping, *tableRecord, *model.Run) {
	t.Helper()
	var record *repository.RunRepository
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true, PushedPacks: func(runs *repository.RunRepository) service.PushedPacks {
		record = runs
		return runs
	}})
	project, _ := splitProject(t, application, api.RecipePart{Name: "go", Inputs: []string{"main.go"}}, api.RecipePart{Name: "all"})
	kept := &keeping{intake: &intake{application: application, project: project, caller: testapplication.NewCheckout(t)}, record: record}
	kept.caller.Write("main.go", "package main\n")
	run := kept.push(t, kept.snapshot(t, ""))
	_, err := record.SweepPushedPacks(t.Context(), time.Now().Add(time.Hour))
	require.NoError(t, err)
	kept.loseRepository(t)
	return kept, &tableRecord{RunRepository: record}, run
}

// Every bounded step of a catch-up may hang: its own bound ends it, no other's, and it costs its
// run nothing but that time. A kept push is taken all the same, and a run whose files are gone is
// lost only by a look that came to its end.
func TestAStepThatHangsEndsWithItsOwnBound(t *testing.T) {
	t.Parallel()
	const pass, replay, proof, source = 2 * time.Minute, time.Minute, 30 * time.Second, 20 * time.Second
	here, gone := keptOrLost(false), keptOrLost(true)
	type hang struct {
		of     func(t *testing.T) (*keeping, *tableRecord, *model.Run)
		step   string
		turn   int
		takes  time.Duration
		again  bool // only the next try makes up for it
		closed bool // and the project is closed until then
	}
	hangs := map[string]hang{
		"the pass":                           {of: here, step: "passes", takes: pass, again: true, closed: true},
		"the listing behind the replays":     {of: here, step: "pass", takes: pass, again: true, closed: true},
		"a replay":                           {of: here, step: "replay", takes: replay},
		"the look at what a replay brought":  {of: here, step: "bring", takes: proof},
		"the look at a run's files":          {of: here, step: "markHere", takes: proof},
		"the read of a run to be let out":    {of: here, step: "letOutOne", takes: proof},
		"a source":                           {of: gone, step: "ask", takes: source, again: true},
		"a proof":                            {of: gone, step: "proveRuns", takes: proof},
		"the look for another run's commit":  {of: gone, step: "brought", takes: proof},
		"the read of a run to be judged":     {of: gone, step: "current", takes: proof, again: true},
		"the last look's read of the run":    {of: gone, step: "current", turn: 2, takes: proof, again: true},
		"the last look's read of the header": {of: gone, step: "lastHeader", takes: proof, again: true},
		"the last look's listing":            {of: gone, step: "lastProof", takes: proof, again: true},
		"the last look's proof":              {of: lostSplit, step: "lastProof", turn: 2, takes: proof, again: true},
		"the last look's replay":             {of: gone, step: "lastReplay", takes: replay, again: true},
		"the last look's read of the refs":   {of: gone, step: "ownRef", takes: proof, again: true},
		"the end of a lost run":              {of: gone, step: "end", takes: proof, again: true},
		"the end of a lost split run":        {of: lostSplit, step: "lose", takes: proof, again: true},
	}
	steps := map[string]time.Duration{}
	for name, one := range hangs {
		steps[one.step] = one.takes
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			kept, record, run := one.of(t)
			step := &hungStep{name: one.step, turn: max(one.turn, 1)}
			remote := kept.application.Execution.Remote
			options := &service.CatchUpOptions{
				Record: hungRecord{tableRecord: record, step: step}, Remote: hungRemote{Repositories: remote, step: step},
				RunService:  faultyRuns(t, kept.application, remote, step.at),
				Sources:     []func(context.Context, uuid.UUID) error{func(ctx context.Context, _ uuid.UUID) error { return step.at(ctx) }},
				SourceBound: source,
			}
			step.clock = catchUpClock(t, options)
			caughtUp, err := service.NewCatchUp(options)
			require.NoError(t, err)

			err = caughtUp.Lead(t.Context())

			require.True(t, step.met.Load(), "the step has no bound of its own, or its call does not lie in it")
			require.Equal(t, one.takes, step.clock.at(), "what the step took")
			require.Equal(t, one.closed, caughtUp.Ready(kept.project) != nil, "a project is closed until its first pass is through")
			if one.again {
				why := model.ErrCatchingUp
				if one.closed {
					why = context.DeadlineExceeded
				}
				require.ErrorIs(t, err, why)
				require.False(t, kept.run(t, run.ID).State.Ended(), "not lost by a look that was cut")
				err = caughtUp.Lead(t.Context())
			}
			require.NoError(t, err)
			require.Equal(t, one.takes, step.clock.at(), "nothing else hangs")
			if record.damaged == uuid.Nil && !run.Split() {
				requireCaughtUp(t, kept, caughtUp, run)
				return
			}
			require.Equal(t, model.SummaryFilesLost, kept.run(t, run.ID).Summary)
		})
	}
	clock := catchUpClock(t, &service.CatchUpOptions{SourceBound: source})
	require.Equal(t, slices.Sorted(maps.Keys(clock.bounds)), slices.Sorted(maps.Keys(steps)), "every bounded step has its row")
}
