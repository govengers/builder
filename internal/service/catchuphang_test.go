package service_test

import (
	"context"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
)

// hungStep hangs one call made within one bounded step of the server: within the turn-th bound its
// function asked for, the first call or, where one is named, its nth. A step without its bound, or
// whose call got another context, is never met.
type hungStep struct {
	clock *stepClock
	name  string
	turn  int
	call  string
	nth   int32
	takes time.Duration // of the clock, each of the named calls before the nth

	asked atomic.Int32
	met   atomic.Bool
	place atomic.Value // where the server asked for the bound
}

func (h *hungStep) at(ctx context.Context, call string) error {
	for bound := boundOf(ctx); bound != nil; bound = boundOf(bound.Context) {
		if bound.step != h.name || bound.turn != h.turn || h.call != "" && call != h.call {
			continue
		}
		if h.asked.Add(1) < h.nth {
			h.clock.spend(h.takes)
			return nil
		}
		if !h.met.Swap(true) {
			h.place.Store(bound.place)
			return h.clock.hang(ctx)
		}
	}
	return nil
}

// boundCalls holds each call of a catch-up to lie in a bound, whatever step it belongs to: one
// without would hang for as long as the leadership lasts. The step, where there is one, hangs.
type boundCalls struct {
	t       *testing.T
	clocked bool // by a stepClock, whose bound it has to be
	step    *hungStep
}

func (c boundCalls) at(ctx context.Context, call string) error {
	// the catch-up's own bound, not a deadline, which its commits would take for theirs
	_, bounded := database.BoundOf(ctx)
	if c.clocked {
		bounded = boundOf(ctx) != nil
	}
	if !bounded {
		c.t.Errorf("%s is asked without a bound", call)
	}
	if c.step == nil {
		return nil
	}
	return c.step.at(ctx, call)
}

func asked[T any](ctx context.Context, calls boundCalls, call string, ask func() (T, error)) (T, error) {
	if err := calls.at(ctx, call); err != nil {
		var none T
		return none, err
	}
	return ask()
}

// boundRemote is a repository whose calls are held to a bound. It embeds nothing, so a new method
// of the catch-up's is one here too.
type boundRemote struct {
	remote service.CatchUpRemote
	calls  boundCalls
}

func (r boundRemote) Ensure(ctx context.Context, project uuid.UUID) error {
	if err := r.calls.at(ctx, "Ensure"); err != nil {
		return err
	}
	return r.remote.Ensure(ctx, project)
}

func (r boundRemote) RunCommits(ctx context.Context, project uuid.UUID) (map[uuid.UUID]git.RunCommit, error) {
	return asked(ctx, r.calls, "RunCommits", func() (map[uuid.UUID]git.RunCommit, error) { return r.remote.RunCommits(ctx, project) })
}

func (r boundRemote) Replay(ctx context.Context, project, run uuid.UUID, commit string, body io.Reader) error {
	if err := r.calls.at(ctx, "Replay"); err != nil {
		return err
	}
	return r.remote.Replay(ctx, project, run, commit, body)
}

func (r boundRemote) PushedRefs(ctx context.Context, project, run uuid.UUID) (model.PushedRefs, error) {
	return asked(ctx, r.calls, "PushedRefs", func() (model.PushedRefs, error) { return r.remote.PushedRefs(ctx, project, run) })
}

func (r boundRemote) Snapshot(ctx context.Context, project, run uuid.UUID) (model.Snapshot, error) {
	return asked(ctx, r.calls, "Snapshot", func() (model.Snapshot, error) { return r.remote.Snapshot(ctx, project, run) })
}

func (r boundRemote) TreeOf(ctx context.Context, project uuid.UUID, commit string) (string, error) {
	return asked(ctx, r.calls, "TreeOf", func() (string, error) { return r.remote.TreeOf(ctx, project, commit) })
}

func (r boundRemote) Accept(ctx context.Context, project, run uuid.UUID, snapshot model.Snapshot, base bool) error {
	if err := r.calls.at(ctx, "Accept"); err != nil {
		return err
	}
	return r.remote.Accept(ctx, project, run, snapshot, base)
}

func (r boundRemote) EnsureBaseCommits(ctx context.Context, project uuid.UUID, trees []string) error {
	if err := r.calls.at(ctx, "EnsureBaseCommits"); err != nil {
		return err
	}
	return r.remote.EnsureBaseCommits(ctx, project, trees)
}

func (r boundRemote) Discard(ctx context.Context, project, run uuid.UUID) error {
	if err := r.calls.at(ctx, "Discard"); err != nil {
		return err
	}
	return r.remote.Discard(ctx, project, run)
}

func (r boundRemote) DropPushed(ctx context.Context, project, run uuid.UUID, stray model.PushedRefs) error {
	if err := r.calls.at(ctx, "DropPushed"); err != nil {
		return err
	}
	return r.remote.DropPushed(ctx, project, run, stray)
}

func (r boundRemote) Land(ctx context.Context, project, run uuid.UUID, commit string) error {
	if err := r.calls.at(ctx, "Land"); err != nil {
		return err
	}
	return r.remote.Land(ctx, project, run, commit)
}

func (r boundRemote) Whole(ctx context.Context, project uuid.UUID, object string) error {
	if err := r.calls.at(ctx, "Whole"); err != nil {
		return err
	}
	return r.remote.Whole(ctx, project, object)
}

func (r boundRemote) Pin(ctx context.Context, project, run uuid.UUID, commit string) error {
	if err := r.calls.at(ctx, "Pin"); err != nil {
		return err
	}
	return r.remote.Pin(ctx, project, run, commit)
}

func (r boundRemote) Cut(ctx context.Context, project uuid.UUID, tree string, keeps []func(name string) bool) ([]model.CutTree, error) {
	return asked(ctx, r.calls, "Cut", func() ([]model.CutTree, error) { return r.remote.Cut(ctx, project, tree, keeps) })
}

// boundRecord is a record whose calls are held to a bound.
type boundRecord struct {
	record service.CatchUpRecord
	calls  boundCalls
}

// KeptPushes holds each page to its bound.
func (r boundRecord) KeptPushes(ctx context.Context, page repository.PageBound) ([]repository.KeptPush, error) {
	return r.record.KeptPushes(ctx, func(ctx context.Context) (context.Context, context.CancelFunc) {
		cancel := context.CancelFunc(func() {})
		if page != nil {
			ctx, cancel = page(ctx)
		}
		_ = r.calls.at(ctx, "KeptPushes") // one that hung answers with its context's end
		return ctx, cancel
	})
}

func (r boundRecord) PushedPack(ctx context.Context, run uuid.UUID) (model.PushedPack, error) {
	return asked(ctx, r.calls, "PushedPack", func() (model.PushedPack, error) { return r.record.PushedPack(ctx, run) })
}

func (r boundRecord) PushedPackChunk(ctx context.Context, receive uuid.UUID, number int) ([]byte, error) {
	return asked(ctx, r.calls, "PushedPackChunk", func() ([]byte, error) { return r.record.PushedPackChunk(ctx, receive, number) })
}

// allBounded are the options with each call of their repository and their record held to a bound.
func allBounded(t *testing.T, options *service.CatchUpOptions) *service.CatchUpOptions {
	t.Helper()
	calls := boundCalls{t: t, clocked: options.WithTimeout != nil}
	if options.Remote != nil {
		options.Remote = boundRemote{remote: options.Remote, calls: calls}
	}
	if options.Record != nil {
		options.Record = boundRecord{record: options.Record, calls: calls}
	}
	return options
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
	const load, pass, replay, proof, source = 30 * time.Second, 2 * time.Minute, time.Minute, 30 * time.Second, 20 * time.Second
	here, gone := keptOrLost(false), keptOrLost(true)
	type hang struct {
		of     func(t *testing.T) (*keeping, *tableRecord, *model.Run)
		step   string
		turn   int
		second string        // the call whose second one hangs, the first of any when empty
		before time.Duration // what its first one takes
		takes  time.Duration
		again  bool // only the next try makes up for it
		closed bool // and the project is closed until then
	}
	hangs := map[string]hang{
		"the read of the kept pushes":        {of: here, step: "loading", takes: load, again: true, closed: true},
		"the read of the open runs":          {of: here, step: "loading", turn: 2, takes: load, again: true, closed: true},
		"the pass":                           {of: here, step: "passes", takes: pass, again: true, closed: true},
		"the pass, in its second round":      {of: here, step: "passes", second: "Ensure", before: 90 * time.Second, takes: pass, again: true, closed: true},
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
	hung := &hungPlaces{}
	t.Cleanup(func() { hung.requireAll(t, len(hangs), "catchup.go", "catchupproject.go") })
	for name, one := range hangs {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			kept, record, run := one.of(t)
			step := &hungStep{name: one.step, turn: max(one.turn, 1), nth: 1}
			if one.second != "" {
				step.call, step.nth, step.takes = one.second, 2, one.before
			}
			calls := boundCalls{t: t, clocked: true, step: step}
			remote := kept.application.Execution.Remote
			options := &service.CatchUpOptions{
				Record: boundRecord{record: record, calls: calls}, Remote: boundRemote{remote: remote, calls: calls},
				RunService:  faultyRuns(t, kept.application, remote, func(ctx context.Context) error { return calls.at(ctx, "a statement of the record") }),
				Sources:     []func(context.Context, uuid.UUID) error{func(ctx context.Context, _ uuid.UUID) error { return calls.at(ctx, "a source") }},
				SourceBound: source,
			}
			step.clock = catchUpClock(t, options)
			caughtUp, err := service.NewCatchUp(options)
			require.NoError(t, err)

			err = caughtUp.Lead(t.Context())

			require.True(t, step.met.Load(), "the step has no bound of its own, or its call does not lie in it")
			hung.note(step.place.Load())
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
}

// hungPlaces are the places in the source whose bound ended a hang, and how many rows did so.
type hungPlaces struct {
	places sync.Map
	rows   atomic.Int32
}

func (h *hungPlaces) note(place any) {
	h.places.Store(place, true)
	h.rows.Add(1)
}

// requireAll requires every place that asks for a bound to have been hung by one of the rows. It
// says nothing where a row failed or -run left some out.
func (h *hungPlaces) requireAll(t *testing.T, rows int, files ...string) {
	t.Helper()
	if int(h.rows.Load()) < rows {
		return
	}
	var places []string
	h.places.Range(func(place, _ any) bool {
		places = append(places, place.(string))
		return true
	})
	require.ElementsMatch(t, boundedPlaces(t, files...), places, "every bound of the source has a row")
}

// boundedPlaces are the lines of the files that ask for a bound.
func boundedPlaces(t *testing.T, files ...string) []string {
	t.Helper()
	var places []string
	for _, file := range files {
		source, err := os.ReadFile(file) //nolint:gosec // G304: a source file of this package
		require.NoError(t, err)
		for number, line := range slices.Collect(strings.Lines(string(source))) {
			if strings.Contains(line, ".within(") {
				places = append(places, fmt.Sprintf("%s:%d", file, number+1))
			}
		}
	}
	return places
}
