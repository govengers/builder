package service

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/livewire"
	"github.com/govengers/livewire/query"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/actor"
	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/secret"
)

// RunService requests, reads and moves runs. A move is legal only as model.RunState.CanBecome
// says; the executor reports the moves of a run through Queue, Start and Finish. It counts a
// run's tree once at its intake and judges it by B71's bounds (B92).
type RunService struct {
	runs *repository.RunRepository
	// units takes a units run's cancel (RunServiceOptions.Units).
	units UnitsCanceller
	// unitsRefused says no new units run is taken.
	unitsRefused bool
	pins         Pins
	trees        Trees
	bounds       model.TreeBounds
	// version is what the runs this server executes or ends record as its version (B41).
	version string
	// counts bounds the counts of trees at once (B92), countTimeout each from its start.
	counts       chan struct{}
	countTimeout time.Duration
	// serverExecutes is EXECUTION=server, which moves no files between a split run's parts (B140).
	serverExecutes bool
	// flights are the counts under way by project and tree: a second count of a tree waits for
	// the first and takes its answer (B92).
	mutex   sync.Mutex
	flights map[flightKey]*flight
	// redPart is told of each part this server ends red (B139).
	redPart func(split uuid.UUID)
	// windowWaits counts the counts waiting, without a slot, for a collection's window to end
	// (B117).
	windowWaits atomic.Int32
}

// flightKey names the count of one tree of one project.
type flightKey struct {
	project uuid.UUID
	tree    string
}

// flight is one count under way; done closes once counted and err hold its answer. shared says the
// answer is the tree's own, so the waiting callers take it; else each counts again.
type flight struct {
	done    chan struct{}
	waiters int
	counted TreeCount
	err     error
	shared  bool
}

// Pins hold the commit of a run with ref in its project's repository until housekeeping
// releases it with the run's files (B69, B75): the git remote.
type Pins interface {
	// Pin answers model.ErrCommitNotFound when the repository lacks the commit.
	Pin(ctx context.Context, project, run uuid.UUID, commit string) error
}

// Trees counts the trees of the projects' repositories (internal/client/git, B92). Walk and
// Difference stop where the count passes the bounds and answer the refusal of bounds.Cut.
type Trees interface {
	// TreeOf answers the tree of a commit, model.ErrCommitNotFound when the repository lacks the
	// commit or the object is no commit.
	TreeOf(ctx context.Context, project uuid.UUID, commit string) (string, error)
	Walk(ctx context.Context, project uuid.UUID, revision string, bounds model.TreeBounds) (model.TreeTotals, error)
	ParentTree(ctx context.Context, project uuid.UUID, commit string) (string, error)
	Difference(ctx context.Context, project uuid.UUID, base, tree string, bounds model.TreeBounds) (model.TreeTotals, error)
	// Hold takes a shared hold of the project's objects for a count's git work (B117); TryHold
	// takes it only when no collection holds them, else answers model.ErrObjectsCollected.
	Hold(ctx context.Context, project uuid.UUID, kind model.HoldKind) (context.Context, func(), error)
	TryHold(ctx context.Context, project uuid.UUID, kind model.HoldKind) (context.Context, func(), error)
}

// The bounds of the counts at intake (B92): at most countsAtOnce of them, each within the count
// timeout (defaultCountTimeout unless the options name another).
const (
	countsAtOnce        = 4
	defaultCountTimeout = 20 * time.Second
)

// RunServiceOptions are the dependencies of a RunService: all are required but CountTimeout and
// ServerVersion. The bounds of a workspace are B71's (WORKSPACE_MAXIMUM_FILES,
// WORKSPACE_MAXIMUM_MEBIBYTES).
type RunServiceOptions struct {
	RunRepository *repository.RunRepository
	Pins          Pins
	Trees         Trees
	TreeBounds    model.TreeBounds
	// CountTimeout bounds one count at intake, 20 s when zero.
	CountTimeout time.Duration
	// ServerVersion is what the runs this server executes or ends record as its version (B41),
	// "dev" by default.
	ServerVersion string
	// Units takes a units run's cancel in its transaction, nil where no units run was ever
	// planned.
	Units UnitsCanceller
	// ServerExecutes is a server that executes the runs itself (EXECUTION=server): it refuses a
	// recipe whose parts have files between them (B140).
	ServerExecutes bool
}

// NewRunService fails without a dependency or with a bound below 1.
func NewRunService(options *RunServiceOptions) (*RunService, error) {
	if options == nil || options.RunRepository == nil || options.Pins == nil || options.Trees == nil ||
		options.TreeBounds.MaximumFiles < 1 || options.TreeBounds.MaximumBytes < 1 {
		return nil, errors.New("run service: RunRepository, Pins, Trees and positive TreeBounds are required")
	}
	return &RunService{
		runs: options.RunRepository, pins: options.Pins, trees: options.Trees, bounds: options.TreeBounds,
		version: cmp.Or(options.ServerVersion, "dev"),
		counts:  make(chan struct{}, countsAtOnce), countTimeout: cmp.Or(options.CountTimeout, defaultCountTimeout),
		flights: map[flightKey]*flight{}, units: options.Units, serverExecutes: options.ServerExecutes, unitsRefused: options.ServerExecutes || options.Units == nil,
	}, nil
}

// Fields are the fields a run read filters, sorts and searches by.
func (s *RunService) Fields() query.Fields { return repository.RunFields() }

// RunningOnAgents narrows a read of runs to the running runs that agents hold (the Fleet page).
func (s *RunService) RunningOnAgents(context.Context) (query.Predicate, error) {
	return repository.RunningOnAgents, nil
}

// List reads one page of runs; the parts of split runs are left out (B136), which Get and Parts
// answer.
func (s *RunService) List(ctx context.Context, listQuery *query.ListQuery) (*livewire.Page[model.Run], error) {
	return s.runs.ListTopLevel(ctx, listQuery)
}

// ListOnAgents reads one page of the runs that agents hold, parts included.
func (s *RunService) ListOnAgents(ctx context.Context, listQuery *query.ListQuery) (*livewire.Page[model.Run], error) {
	return s.runs.List(ctx, listQuery)
}

// InsertClosing queues a split run's closing part once (B140).
func (s *RunService) InsertClosing(ctx context.Context, closing model.Run) error {
	return s.runs.InsertClosing(ctx, closing)
}

// GivenWhole says why a follower's or the closing part's run of the split run lacks files
// (repository.RunRepository.GivenWhole).
func (s *RunService) GivenWhole(ctx context.Context, parent model.Run) error {
	return s.runs.GivenWhole(ctx, parent)
}

// InsertFollowers queues a split run's due followers once (B168) and answers the runs it queued.
func (s *RunService) InsertFollowers(ctx context.Context, parent uuid.UUID, followers []model.Insertion) ([]model.Run, error) {
	return s.runs.InsertFollowers(ctx, parent, followers)
}

// Parts answers a split run's parts in declared order, none for another run, and
// model.ErrNotFound for an unknown one.
func (s *RunService) Parts(ctx context.Context, parent uuid.UUID) ([]model.Run, error) {
	if _, err := s.runs.ByID(ctx, parent); err != nil {
		return nil, err
	}
	return s.runs.Parts(ctx, parent)
}

// partsOf is Parts for a run the caller has read already.
func (s *RunService) partsOf(ctx context.Context, parent uuid.UUID) ([]model.Run, error) {
	return s.runs.Parts(ctx, parent)
}

// MarkPartMerged records that an ended part is in its split run's log (B138).
func (s *RunService) MarkPartMerged(ctx context.Context, part uuid.UUID) error {
	return s.runs.MarkPartMerged(ctx, part)
}

// withParts reads a batch of split runs and their parts.
func (s *RunService) withParts(ctx context.Context, ids []uuid.UUID) ([]model.Run, map[uuid.UUID][]model.Run, error) {
	return s.runs.WithParts(ctx, ids)
}

// SplitRunsDue answers the split runs with work left (B138).
func (s *RunService) SplitRunsDue(ctx context.Context) ([]model.DueRun, error) {
	return s.runs.SplitRunsDue(ctx)
}

// splitRunsDueEachPageWithin is SplitRunsDue with each page within a bound of its own.
func (s *RunService) splitRunsDueEachPageWithin(ctx context.Context, page repository.PageBound) ([]model.DueRun, error) {
	return s.runs.SplitRunsDueEachPageWithin(ctx, page)
}

// Get answers the run the query names.
func (s *RunService) Get(ctx context.Context, listQuery *query.ListQuery) (*model.Run, error) {
	return s.runs.Get(ctx, listQuery)
}

// unrunnable is why this server runs no run of the stored recipe, empty when it does.
func (s *RunService) unrunnable(recipe model.Recipe) string {
	switch {
	case recipe.Units != nil && s.unitsRefused:
		// with M1's executor the build's job, the agent's own binary, is never mounted (B80)
		return "declares units, which run only on agents"
	case recipe.Parts != nil && len(recipe.Parts) == 0:
		return "declares parts this server cannot read"
	case s.serverExecutes && recipe.MovesFiles():
		return "moves files between its parts, which needs EXECUTION=agent"
	}
	return ""
}

// Request requests a run of a project's recipe for the caller. Every run starts waiting: for its
// push, with a push token shown this once, or, when the caller names a commit on the project's
// origin (B69), for its intake, which needs no push and gets no token. The request only inserts
// the run: the intake pins its commit and counts its tree after the commit, never inside the
// request, which writes no ref and never waits (B92, B117). The run copies the recipe and the image of one version of the project (B61).
func (s *RunService) Request(ctx context.Context, run model.NewRun) (*model.RequestedRun, error) {
	caller, err := actor.Caller(ctx)
	if err != nil {
		return nil, err
	}
	wideevent.FromContext(ctx).String("project.name", run.Project).String("run.recipe", run.Recipe)
	if err := run.Validate(); err != nil {
		return nil, err
	}
	var token secret.Secret
	if run.Ref == nil {
		if token, err = secret.Generate(secret.PrefixPushToken); err != nil {
			return nil, err
		}
	}
	id, err := uuid.NewV7()
	if err != nil {
		return nil, fmt.Errorf("make a run id: %w", err)
	}
	var repeat *repository.Repeat
	if run.RequestID != nil {
		repeat = &repository.Repeat{
			RequestedBy: caller.KeyID, RequestID: *run.RequestID, Recipe: run.Recipe, Fresh: run.Fresh, First: run.First, Last: run.Last, Commit: run.Ref, PushTokenHash: token.Hash,
		}
	}
	created, err := s.runs.Request(ctx, run.Project, repeat, func(project model.Project) (repository.NewRunParameters, error) {
		recipe, found := project.Recipe(run.Recipe)
		if !found {
			return repository.NewRunParameters{}, &model.ValidationError{Fields: map[string]string{"recipe": fmt.Sprintf("a recipe of project %s", project.Name)}}
		}
		if run.Last && recipe.Units != nil { // its units' offers and the runs that go last would starve each other (B174)
			return repository.NewRunParameters{}, &model.ValidationError{Fields: map[string]string{"last": fmt.Sprintf("cannot be used with recipe %s, which declares units", recipe.Name)}}
		}
		if reason := s.unrunnable(recipe); reason != "" {
			return repository.NewRunParameters{}, &model.ValidationError{Fields: map[string]string{"recipe": fmt.Sprintf("recipe %s %s", recipe.Name, reason)}}
		}
		return repository.NewRunParameters{
			ID: id, Recipe: recipe, Image: project.Image, Fresh: run.Fresh, First: run.First, Last: run.Last, State: model.RunStateWaiting, Commit: run.Ref, PushTokenHash: token.Hash,
			RequestedBy: caller.KeyID, RequestID: run.RequestID, Line: run.Line,
		}, nil
	})
	if errors.Is(err, model.ErrNotFound) {
		return nil, &model.ValidationError{Fields: map[string]string{"project": "an existing project"}}
	}
	if err != nil {
		return nil, err
	}
	wideevent.FromContext(ctx).UUID("run.id", created.Run.ID).String("run.state", string(created.Run.State)).Bool("run.repeated_request", created.Repeated)
	requested := &model.RequestedRun{Run: *created.Run}
	if created.TokenTaken {
		// A repeat of a run that left waiting kept its token; only a token the run holds is given.
		requested.PushToken = token.Text
	}
	return requested, nil
}

// OpenRunsAmong answers which of the project's runs ids are still open (B68, B117).
func (s *RunService) OpenRunsAmong(ctx context.Context, project uuid.UUID, ids []uuid.UUID) (map[uuid.UUID]bool, error) {
	return s.runs.OpenRunsAmong(ctx, project, ids)
}

// Pin holds the commit of a run with ref by its intake (B75, B117): model.ErrCommitNotFound when
// the repository has no such commit, which errors the run (B69).
func (s *RunService) Pin(ctx context.Context, project, run uuid.UUID, commit string) error {
	return s.pins.Pin(ctx, project, run, commit)
}

// Announce has the live reads of a waiting run read it again, its row unchanged (B113).
func (s *RunService) Announce(ctx context.Context, run uuid.UUID) error {
	return s.runs.Announce(ctx, run)
}

// AnnounceQueued has the record tell of a queued run again, so that it is offered anew.
func (s *RunService) AnnounceQueued(ctx context.Context, run uuid.UUID) error {
	return s.runs.AnnounceQueued(ctx, run)
}

// TreeCount is a tree counted at intake (B92): its totals, nil when the count stopped at a bound
// it passed (then they are unknown and nothing is stored); and Refusal, the reason a tree over the
// bounds or with a submodule is errored, nil for a tree within them.
type TreeCount struct {
	Totals  *model.TreeTotals
	Refusal error
}

// CountPushed counts a pushed snapshot's tree (B92): the totals a run stored for the very same tree
// (equal trees have equal totals), else from the totals of its parent base's tree and the
// difference of the two trees when a run counted that tree, else by one walk; a difference that
// fails for another reason than the bounds (a base not within them) gives way to the walk. A
// count that runs into its timeout answers model.ErrNotCounted.
func (s *RunService) CountPushed(ctx context.Context, project uuid.UUID, snapshot model.Snapshot) (TreeCount, error) {
	return s.counting(ctx, project, snapshot.Tree, func(ctx context.Context) (model.TreeTotals, error) {
		parent, err := s.trees.ParentTree(ctx, project, snapshot.Commit)
		if err != nil || parent == "" {
			return s.walk(ctx, project, snapshot.Tree, err)
		}
		parentTotals, found, err := s.runs.TreeTotals(ctx, project, parent)
		if err != nil || !found {
			return s.walk(ctx, project, snapshot.Tree, err)
		}
		difference, err := s.trees.Difference(ctx, project, parent, snapshot.Tree, s.bounds)
		if err != nil && !model.Refused(err) && ctx.Err() == nil {
			wideevent.FromContext(ctx).Err("tree.difference_error", err)
			return s.walk(ctx, project, snapshot.Tree, nil)
		}
		if err != nil {
			return model.TreeTotals{}, err
		}
		totals := parentTotals.Plus(difference)
		recordTotals(ctx, totals, "difference")
		return totals, nil
	})
}

// CountTree counts a tree (B92), the tree of a run with ref at its intake: the totals a run stored
// for it, else by one walk.
func (s *RunService) CountTree(ctx context.Context, project uuid.UUID, tree string) (TreeCount, error) {
	return s.counting(ctx, project, tree, func(ctx context.Context) (model.TreeTotals, error) {
		return s.walk(ctx, project, tree, nil)
	})
}

// walk walks tree, unless failed is an error of what came before it.
func (s *RunService) walk(ctx context.Context, project uuid.UUID, tree string, failed error) (model.TreeTotals, error) {
	if failed != nil {
		return model.TreeTotals{}, failed
	}
	totals, err := s.trees.Walk(ctx, project, tree, s.bounds)
	if err == nil {
		recordTotals(ctx, totals, "walk")
	}
	return totals, err
}

// ErrCountCut marks a count out of time that its caller's deadline ended before the count's own
// timeout: a count that got its slot late, which says nothing about the tree when the caller can
// count it again later (a push's taking that keeps the push, B92).
var ErrCountCut = errors.New("the count's caller ran out of time first")

// ErrNoCount is a count that found no free count before its caller's context ended (B92): nothing
// was counted, and the run's intake is to be taken again.
var ErrNoCount = errors.New("no count was free")

// counting counts tree: the totals a run stored for the same tree when there are any, which cost
// no count; the answer of a count of the same tree under way, which it waits for; else count
// within the bounds of counts at once, looking at the stored totals again once a count is free.
// The wait for a free count is bounded by ctx alone (the caller's), the count itself by the count
// timeout from its start, so others' slow counts never cut a small tree short. A count cut at a
// bound is a refusal without totals, a complete one is judged by the bounds, and one that ran into
// its timeout is model.ErrNotCounted; no free count is ErrNoCount.
func (s *RunService) counting(ctx context.Context, project uuid.UUID, tree string, count func(ctx context.Context) (model.TreeTotals, error)) (TreeCount, error) {
	for {
		if counted, found, err := s.stored(ctx, project, tree); err != nil || found {
			return counted, err
		}
		if tree == "" {
			return s.count(ctx, project, tree, count)
		}
		key := flightKey{project: project, tree: tree}
		current, leads := s.join(key)
		if leads {
			return s.lead(ctx, key, current, count)
		}
		select {
		case <-current.done:
		case <-ctx.Done():
			s.leave(current)
			return TreeCount{}, fmt.Errorf("wait for a count of %s: %w: %w", tree, ErrNoCount, ctx.Err())
		}
		s.leave(current)
		if current.shared {
			wideevent.FromContext(ctx).String("tree.count", "shared")
			return current.counted, current.err
		}
	}
}

// lead counts for every caller that waits for the count of key. Its answer is shared only when it
// is the tree's own (totals, a refusal, a count out of its own time); any other end (the caller's
// context or deadline, an error of its own commit, a panic) sends the waiters back to count
// themselves.
func (s *RunService) lead(ctx context.Context, key flightKey, current *flight, count func(ctx context.Context) (model.TreeTotals, error)) (counted TreeCount, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("count of tree %s: panic: %v", key.tree, recovered)
		}
		// A count its caller's deadline cut (ErrCountCut) is that caller's time, not the tree's
		// answer: the waiters count again.
		shared := ctx.Err() == nil && (err == nil || errors.Is(err, model.ErrNotCounted) && !errors.Is(err, ErrCountCut))
		s.land(key, current, counted, err, shared)
	}()
	return s.count(ctx, key.project, key.tree, count)
}

// join answers the count of key under way, or a new one the caller leads.
func (s *RunService) join(key flightKey) (*flight, bool) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if current, found := s.flights[key]; found {
		current.waiters++
		return current, false
	}
	current := &flight{done: make(chan struct{})}
	s.flights[key] = current
	return current, true
}

// leave ends a caller's wait for a count.
func (s *RunService) leave(current *flight) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	current.waiters--
}

// land answers the callers that wait for a count.
func (s *RunService) land(key flightKey, current *flight, counted TreeCount, err error, shared bool) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	delete(s.flights, key)
	current.counted, current.err, current.shared = counted, err, shared
	close(current.done)
}

// stored answers the totals a run stored for tree, judged by the bounds of the moment.
func (s *RunService) stored(ctx context.Context, project uuid.UUID, tree string) (TreeCount, bool, error) {
	if tree == "" {
		return TreeCount{}, false, nil
	}
	totals, found, err := s.runs.TreeTotals(ctx, project, tree)
	if err != nil || !found {
		return TreeCount{}, false, err
	}
	recordTotals(ctx, totals, "stored")
	return TreeCount{Totals: &totals, Refusal: s.bounds.Check(totals)}, true, nil
}

// countSlot is a count's slot with its hold: the hold's context and the release of both; or the
// stored totals, when a count that ended meanwhile stored them.
type countSlot struct {
	ctx     context.Context //nolint:containedctx // the hold's context, handed from slotAndHold to its caller
	release func()
	stored  *TreeCount
}

// valueOr is the count stored, or none.
func valueOr(stored *TreeCount) TreeCount {
	if stored == nil {
		return TreeCount{}
	}
	return *stored
}

// slotAndHold takes a count's slot and then a hold of the project's objects (B117). A collection's window never keeps a slot: on a closed gate the slot goes
// back, the hold is waited for alone, and both are taken again, so one project's window holds up
// no other project's counts. A wait that ctx ends is ErrNoCount, tried again; any other failure is
// the infrastructure's.
func (s *RunService) slotAndHold(ctx context.Context, project uuid.UUID, tree string) (countSlot, error) {
	for {
		select {
		case s.counts <- struct{}{}:
		case <-ctx.Done():
			return countSlot{}, fmt.Errorf("wait for a count of %s: %w: %w", tree, ErrNoCount, ctx.Err())
		}
		free := func() { <-s.counts }
		if counted, found, err := s.stored(ctx, project, tree); err != nil || found {
			free()
			return countSlot{stored: &counted}, err
		}
		held, release, err := s.trees.TryHold(ctx, project, model.HoldIntake)
		if err == nil {
			return countSlot{ctx: held, release: func() { release(); free() }}, nil
		}
		free()
		if !errors.Is(err, model.ErrObjectsCollected) {
			return countSlot{}, holdFailure(tree, err)
		}
		// The window's end, waited for without a slot; the hold is given back at once and taken
		// again with the slot. There is no fairness: a gate closed again before the slot is
		// retaken sends the count round once more, so windows back to back could keep it waiting
		// until its context ends; B117 gives a repository one window per pass, so they never are.
		s.windowWaits.Add(1)
		_, waited, err := s.trees.Hold(ctx, project, model.HoldIntake)
		s.windowWaits.Add(-1)
		if err != nil {
			return countSlot{}, holdFailure(tree, err)
		}
		waited()
	}
}

// holdFailure is a count's failed hold: ErrNoCount, tried again, for a wait that its context
// ended; any other failure (a lock file that cannot be opened) as it is.
func holdFailure(tree string, err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("hold the objects of %s: %w: %w", tree, ErrNoCount, err)
	}
	return fmt.Errorf("hold the objects of %s: %w", tree, err)
}

// count counts tree in a free count: the stored totals again once one is free (a count that ended
// meanwhile may have stored them), else count within the count timeout.
func (s *RunService) count(ctx context.Context, project uuid.UUID, tree string, count func(ctx context.Context) (model.TreeTotals, error)) (TreeCount, error) {
	slot, err := s.slotAndHold(ctx, project, tree)
	if err != nil || slot.stored != nil {
		return valueOr(slot.stored), err
	}
	defer slot.release()
	ctx = slot.ctx
	// The count's time is its timeout, or less when the caller's deadline comes first (a push's
	// taking keeps part of its window for keeping the push, B66): either one passing is a count
	// that ran out of time, B92's errored run, never a failed taking that leaves the run waiting.
	// Only a cancel of the caller (the server's stop) is no answer.
	// The caller's own deadline stays exact: the count's context ends with the caller's, never
	// before it, so a count the caller's deadline cut is always one whose caller ran out of time.
	started := time.Now()
	bounded, cancel := context.WithTimeout(ctx, s.countTimeout)
	defer cancel()
	// The count's context keeps the caller's deadline when that comes first: comparing the two
	// says which one bounds the count, with no clock read of its own between them. A caller
	// bounded without a deadline (database.BoundContext) is first when it ran out before the
	// count's timeout had passed.
	own, _ := bounded.Deadline()
	caller, hasCaller := ctx.Deadline()
	callerFirst := hasCaller && own.Equal(caller)
	totals, err := count(bounded)
	callerFirst = callerFirst || errors.Is(ctx.Err(), context.DeadlineExceeded) && time.Since(started) < s.countTimeout
	switch {
	case model.Refused(err):
		wideevent.FromContext(ctx).String("tree.count", "cut")
		return TreeCount{Refusal: err}, nil
	case err != nil && !errors.Is(ctx.Err(), context.Canceled) && errors.Is(bounded.Err(), context.DeadlineExceeded):
		wideevent.FromContext(ctx).String("tree.count", "timed out")
		if callerFirst {
			// The caller's deadline, not the count's own timeout, ended it: the caller says
			// whether that is the tree's (ErrCountCut, see IntakeService.take); it is never
			// another caller's answer (lead).
			return TreeCount{}, fmt.Errorf("%w: %w: not within %s", model.ErrNotCounted, ErrCountCut, time.Since(started).Round(time.Millisecond))
		}
		return TreeCount{}, fmt.Errorf("%w: not within %s", model.ErrNotCounted, s.countTimeout)
	case err != nil:
		return TreeCount{}, err
	}
	return TreeCount{Totals: &totals, Refusal: s.bounds.Check(totals)}, nil
}

// Bound answers the totals of a run's tree and nil for a tree within the bounds. A run counted at
// intake is judged by its totals; a run without them (from before W8c) is walked once, the
// fallback of B92. The totals are nil for a count cut at a bound.
func (s *RunService) Bound(ctx context.Context, run *model.Run) (*model.TreeTotals, error) {
	if run.TreeTotals != nil {
		return run.TreeTotals, s.bounds.Check(*run.TreeTotals)
	}
	counted, err := s.counting(ctx, run.ProjectID, run.Tree, func(ctx context.Context) (model.TreeTotals, error) {
		return s.walk(ctx, run.ProjectID, run.Commit, nil)
	})
	if err != nil {
		return nil, err
	}
	return counted.Totals, counted.Refusal
}

func recordTotals(ctx context.Context, totals model.TreeTotals, method string) {
	wideevent.FromContext(ctx).String("tree.count", method).Int64("tree.files", totals.Files).Int64("tree.bytes", totals.Bytes).Int64("tree.submodules", totals.Submodules)
}

// ByID answers one run, or model.ErrNotFound.
func (s *RunService) ByID(ctx context.Context, id uuid.UUID) (*model.Run, error) {
	return s.runs.ByID(ctx, id)
}

// ByIDAt answers one run, or model.ErrNotFound, and the database's clock at the read.
func (s *RunService) ByIDAt(ctx context.Context, id uuid.UUID) (*model.Run, time.Time, error) {
	return s.runs.ByIDAt(ctx, id)
}

// InStates answers the runs in the states, oldest first.
func (s *RunService) InStates(ctx context.Context, states ...model.RunState) ([]model.Run, error) {
	return s.runs.InStates(ctx, states...)
}

// AdoptRunningAssignments gives each running agent run without an assignment its one (B83): the
// runs a server of the release before 00041 took, after a rollback and its roll forward.
func (s *RunService) AdoptRunningAssignments(ctx context.Context) (int64, error) {
	return s.runs.AdoptRunningAssignments(ctx)
}

// InStatesEachPageWithin answers the runs in the states, oldest first, each page of the read
// within a bound of its own.
func (s *RunService) InStatesEachPageWithin(ctx context.Context, page repository.PageBound, states ...model.RunState) ([]model.Run, error) {
	return s.runs.InStatesEachPageWithin(ctx, page, states...)
}

// Cancel cancels a waiting, queued or running run; the caller must be its requester or an
// admin (model.CanCancel).
func (s *RunService) Cancel(ctx context.Context, id uuid.UUID) (*model.Run, error) {
	caller, err := actor.Caller(ctx)
	if err != nil {
		return nil, err
	}
	wideevent.FromContext(ctx).UUID("run.id", id)
	return s.runs.MoveEndingUnits(ctx, id, "cancelRun", func(current model.Run) (model.Run, error) {
		cancelled, err := current.Cancelled(caller)
		if err == nil && s.units != nil && current.IsUnits() {
			// its build is given up and decided with its units (unitsCancelled), not by the move
			cancelled.Assignment = current.Assignment
		}
		return cancelled, err
	}, s.unitsCancelled)
}

// unitsCancelled takes a units run's cancel in its transaction (B120, B123).
func (s *RunService) unitsCancelled(ctx context.Context, run model.Run) error {
	return s.endUnits(ctx, run, summaryRunCancelled)
}

// endUnits ends what is left of a units run with it: the planning cancels its queued units, and its
// build and each unit on an agent is given up with summary and decided as given up. Nothing for an
// M3 run.
func (s *RunService) endUnits(ctx context.Context, run model.Run, summary string) error {
	if s.units == nil || !run.IsUnits() {
		return nil
	}
	if err := s.units.RunCancelled(ctx, run); err != nil {
		return err
	}
	return s.runs.GiveUpUnits(ctx, run.ID, summary, func(ctx context.Context, ended model.Assignment) error {
		return s.units.Decided(ctx, ended, nil)
	})
}

// Queue queues a waiting run whose snapshot arrived (B10, B11), or a run with ref with its
// commit's tree, with the totals of its tree (B92) and the stages of its push (B8). A split run
// begins at once and its parts are queued with it (B136).
func (s *RunService) Queue(ctx context.Context, id uuid.UUID, snapshot model.Snapshot, totals model.TreeTotals, stages model.Stages) (*model.Run, error) {
	return s.QueueArrived(ctx, id, snapshot, Arrival{Totals: totals, Stages: stages})
}

// Arrival is what the intake learned about a run it queues.
type Arrival struct {
	Totals model.TreeTotals
	Stages model.Stages
	// Parts are the split run's part runs when the intake cut their trees (B141), nil for the
	// ones the declaration makes of the run's own tree.
	Parts []model.Run
	// Pack is the header of the push that brought the tree, written with the queue (B167); nil
	// for none.
	Pack *model.PushedPack
}

// ShardCounts are the shard counts of the split run's parts with a target (B135); trees names
// the tree of each part that runs on one of its own (B141).
func (s *RunService) ShardCounts(ctx context.Context, parent model.Run, trees map[string]string) (map[string]int, error) {
	return s.runs.ShardCounts(ctx, parent, trees)
}

// QueueArrived is Queue with everything the intake learned.
func (s *RunService) QueueArrived(ctx context.Context, id uuid.UUID, snapshot model.Snapshot, arrived Arrival) (*model.Run, error) {
	partsOfRun := func(run model.Run) ([]model.Run, error) {
		if arrived.Parts != nil {
			return arrived.Parts, nil
		}
		commit, err := workspaceCommit(run)
		if err != nil {
			return nil, err
		}
		return run.PartRuns(commit), nil
	}
	return s.runs.Queue(ctx, id, repository.QueueSteps{
		Move: queuedWith(snapshot, &arrived.Totals, arrived.Stages), PartsOf: partsOfRun, Then: s.unitsQueued, Pack: arrived.Pack,
		Unreadable: func(current model.Run) (model.Run, error) {
			return s.finishedBy(current, model.Errored(model.SummaryUnreadableParts))
		},
	})
}

// unitsQueued has the planning check a queued units run's plan in its queue's transaction (B120).
func (s *RunService) unitsQueued(ctx context.Context, run model.Run) error {
	if s.unitsRefused || !run.IsUnits() {
		return nil
	}
	err := s.units.RunQueued(ctx, run)
	if err != nil && !finalError(err) && ctx.Err() == nil {
		return &planningError{cause: err} // the intake tries it again, for so long (B143)
	}
	return err
}

// QueueRefused queues a waiting run with its snapshot, the totals of its tree (nil for a count
// cut at a bound) and the stages of its push and, in the same transaction, finishes it with the
// refusal's outcome: a tree over B71's bounds or with a submodule is errored before it is offered
// (B92). A run that no longer waits is model.ErrConflict.
func (s *RunService) QueueRefused(ctx context.Context, id uuid.UUID, snapshot model.Snapshot, counted TreeCount, stages model.Stages) (*model.Run, error) {
	return s.runs.MoveRefused(ctx, id, queuedWith(snapshot, counted.Totals, stages), func(current model.Run) (model.Run, error) {
		return s.finishedBy(current, failureOutcome(counted.Refusal))
	})
}

// QueueUnplanned queues a waiting run whose planning kept failing at its queue and ends it errored
// in the same transaction, without planning it again (B143).
func (s *RunService) QueueUnplanned(ctx context.Context, id uuid.UUID, snapshot model.Snapshot, arrived Arrival) (*model.Run, error) {
	return s.runs.MoveUnplanned(ctx, id, arrived.Pack, queuedWith(snapshot, &arrived.Totals, arrived.Stages), func(current model.Run) (model.Run, error) {
		return s.finishedBy(current, model.Errored(model.SummaryPlanningFailed))
	})
}

// Refuse finishes a waiting run errored at its intake before it has a tree to queue with: a
// commit the repository lacks, a count that ran into its timeout (B69, B92). commit is the commit
// the run was taken for, the pushed snapshot's or its ref: a finished run names its commit, with
// the stages of its push (B8). A run that no longer waits is model.ErrConflict.
func (s *RunService) Refuse(ctx context.Context, id uuid.UUID, commit string, cause error, stages model.Stages) (*model.Run, error) {
	return s.runs.MoveRefused(ctx, id, func(current model.Run) (model.Run, error) {
		if current.State != model.RunStateWaiting {
			return model.Run{}, fmt.Errorf("run %s is %s, only a waiting run is refused at its intake: %w", id, current.State, model.ErrConflict)
		}
		current.Commit = commit
		current.Stages = current.Stages.With(stages)
		return s.finishedBy(current, failureOutcome(cause))
	})
}

// LoseFiles ends a queued or running run errored whose files no server has any more (B166).
func (s *RunService) LoseFiles(ctx context.Context, id uuid.UUID) error {
	_, err := s.FinishRecovered(ctx, id, model.Errored(model.SummaryFilesLost), model.Stages{})
	return err
}

// LoseFamily is LoseFiles of a split run and, before it, of its open parts, in one write under
// the split run's lock (B166): no part is inserted meanwhile, and none is left open. It answers the
// runs it ended.
func (s *RunService) LoseFamily(ctx context.Context, parent uuid.UUID) (ended []uuid.UUID, err error) {
	err = s.runs.UnderSplitLock(ctx, parent, func(ctx context.Context, parts []model.Run) error {
		ids := make([]uuid.UUID, 0, len(parts)+1)
		for _, part := range parts {
			if !part.State.Ended() {
				ids = append(ids, part.ID)
			}
		}
		for _, id := range append(ids, parent) {
			switch err := s.LoseFiles(ctx, id); {
			case errors.Is(err, model.ErrConflict): // ended meanwhile
			case err != nil:
				return fmt.Errorf("end run %s: %w", id, err)
			default:
				ended = append(ended, id)
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return ended, nil
}

// LosePush ends a waiting run errored whose kept push is not the one to run (B166): the refusal
// of an intake, so its header goes in the same transaction.
func (s *RunService) LosePush(ctx context.Context, id uuid.UUID, commit string) error {
	_, err := s.runs.MoveRefused(ctx, id, func(current model.Run) (model.Run, error) {
		if current.State != model.RunStateWaiting {
			return model.Run{}, fmt.Errorf("run %s is %s, only a waiting run loses its push: %w", id, current.State, model.ErrConflict)
		}
		current.Commit = commit
		return s.finishedBy(current, model.Errored(model.SummaryFilesLost))
	})
	return err
}

// finishedBy is the run finished with outcome by this server: a run the record ended names the
// version of the server that recorded its end, unless one that executed it is named (B41).
func (s *RunService) finishedBy(current model.Run, outcome model.Outcome) (model.Run, error) {
	finished, err := current.Finished(outcome)
	finished.ServerVersion = cmp.Or(current.ServerVersion, s.version)
	return finished, err
}

// queuedWith is the move to queued with a snapshot, its tree's totals, if known, and the stages of
// its push; a repeat of the same snapshot keeps the run as it is (B66).
func queuedWith(snapshot model.Snapshot, totals *model.TreeTotals, stages model.Stages) func(current model.Run) (model.Run, error) {
	return func(current model.Run) (model.Run, error) {
		next, err := current.Queued(snapshot)
		if err != nil || next.State == current.State {
			return next, err // a repeated queue records nothing again
		}
		next.TreeTotals = totals
		next.Stages = current.Stages.With(stages)
		return next, nil
	}
}

// Start marks a queued run running: a sandbox took it as start says (model.Run.Started), after
// the stages its launch passed (B8). A run cancelled meanwhile answers model.ErrConflict: the
// launch removes what it created (B62).
func (s *RunService) Start(ctx context.Context, id uuid.UUID, start model.Start, stages model.Stages) (*model.Run, error) {
	return s.runs.Move(ctx, id, "startRun", func(current model.Run) (model.Run, error) {
		started, err := current.Started(start)
		started.Stages, started.ServerVersion = current.Stages.With(stages), s.version
		return started, err
	})
}

// Assign moves a queued run to running on the agent take names, with its fence raised and its
// manifest recorded (B83): one guarded move. A units run's build payload is answered by take.Build
// before that move's transaction opens, never inside it (its source may end the run in a
// transaction of its own): the first move finds the run unbuilt and writes nothing, the second
// carries the payload, and its guard refuses a run that ended meanwhile (B120).
func (s *RunService) Assign(ctx context.Context, id uuid.UUID, take AgentTake) (*model.Run, error) {
	var unbuilt *model.Run
	assigned, err := s.runs.MoveThen(ctx, id, "assignRun", s.assignMove(take, nil, &unbuilt), s.stillIdle(take.Takes))
	if !errors.Is(err, errUnbuilt) || unbuilt == nil {
		return assigned, err
	}
	if take.Build == nil {
		return nil, fmt.Errorf("run %s has units, and this dispatch builds none: %w", id, model.ErrInvalid)
	}
	payload, err := take.Build(*unbuilt)
	if err != nil {
		return nil, err
	}
	return s.runs.MoveThen(ctx, id, "assignRun", s.assignMove(take, payload, &unbuilt), s.stillIdle(take.Takes))
}

// errUnbuilt is the assign move of a units run whose build payload is not answered yet.
var errUnbuilt = errors.New("the run's build is not answered yet")

// assignMove is Assign's move: a units run with payload as its build's, or, without a payload, the
// run kept in unbuilt and errUnbuilt.
func (s *RunService) assignMove(take AgentTake, payload json.RawMessage, unbuilt **model.Run) func(current model.Run) (model.Run, error) {
	return func(current model.Run) (model.Run, error) {
		commit, err := workspaceCommit(current)
		if err != nil {
			return model.Run{}, err
		}
		taken := model.Take{
			Agent: take.Agent, Session: take.Session, Taken: take.Taken, ImageDigest: take.Digest(current.ProjectID, current.Image),
			WorkspaceCommit: commit, ExecutionPolicy: take.Policy,
		}
		if current.IsUnits() { // its first assignment is its build (B120)
			if payload == nil {
				if current.State != model.RunStateQueued {
					return current.Assigned(taken) // the guard's own answer
				}
				*unbuilt = &current
				return model.Run{}, errUnbuilt
			}
			assigned, err := current.BuildAssigned(taken, payload)
			assigned.ServerVersion = s.version
			return assigned, err
		}
		assigned, err := current.Assigned(taken)
		assigned.ServerVersion = s.version
		return assigned, err
	}
}

// AgentTake is a queued run's assignment to an agent (B83): the agent's key and the session of its
// current connection, when its slot was taken, the digest the run's manifest binds its image to,
// and the agent's execution policy (B74).
type AgentTake struct {
	Agent, Session uuid.UUID
	Taken          time.Time
	Digest         DigestOf
	Policy         string
	// Takes says whether the agent takes a project's work: a run that goes last is not given to
	// it while such work is on its way (B174).
	Takes func(project string) bool
	// Build answers the payload of a units run's build (B120), nil where no units run is built.
	Build func(run model.Run) (json.RawMessage, error)
}

// stillIdle is what follows the move of an assignment: it refuses a run that goes last,
// model.ErrBlocked, while work of a project takes accepts is on its way (B174).
func (s *RunService) stillIdle(takes func(project string) bool) func(ctx context.Context, moved model.Run) error {
	return func(ctx context.Context, moved model.Run) error {
		if !moved.Last || takes == nil {
			return nil
		}
		return s.Idle(ctx, takes)
	}
}

// Idle answers model.ErrBlocked while work of a project takes accepts is on its way, which work
// that goes last waits for (B174); in ctx's transaction, if it carries one.
func (s *RunService) Idle(ctx context.Context, takes func(project string) bool) error {
	blocking, err := s.BlockingProjects(ctx)
	if err == nil && slices.ContainsFunc(blocking, takes) {
		err = model.ErrBlocked
	}
	return err
}

// BlockingProjects answers the projects with work on its way (B174).
func (s *RunService) BlockingProjects(ctx context.Context) ([]string, error) {
	return s.runs.BlockingProjects(ctx, blocksWhileBusy, blocksWhileUnits, blocksWhileWaiting)
}

// workspaceCommit is the commit a run's workspace sits at (B67, B74): P(T) of a pushed snapshot's
// tree, computed without git, else the ref's commit.
func workspaceCommit(run model.Run) (string, error) {
	if !run.Pushed {
		return run.Commit, nil
	}
	return git.BaseCommitID(run.Tree)
}

// DigestOf answers the digest a run's manifest binds a project's image reference to (B83, B91),
// empty for the agent's current one.
type DigestOf func(project uuid.UUID, reference string) string

// ImageMovedOnAgent takes an agent's stale for its assignment of fence (B83), digests the ones it
// read by reference: the run is assigned to it again with its image's, or ends errored "the images
// kept moving", in one write guarded by state, agent and fence.
func (s *RunService) ImageMovedOnAgent(ctx context.Context, id, agent uuid.UUID, fence int64, digests map[string]string) (*model.Run, error) {
	return s.runs.MoveForAgent(ctx, id, agent, "imageMoved", func(current model.Run) (model.Run, error) {
		moved, err := current.ImageMoved(agent, fence, digests[current.Image])
		moved.ServerVersion = cmp.Or(current.ServerVersion, s.version)
		return moved, err
	})
}

// FinishOnAgent records the verdict an agent reported for its assignment (B83, B86): the
// run's own agent and fence only, the digest of the image the agent ran.
func (s *RunService) FinishOnAgent(ctx context.Context, id uuid.UUID, verdict model.AgentVerdict) (*model.Run, error) {
	return s.ended(s.runs.MoveForAgent(ctx, id, verdict.Agent, "finishRun", func(current model.Run) (model.Run, error) {
		finished, err := current.FinishedOn(verdict)
		finished.ServerVersion = cmp.Or(current.ServerVersion, s.version)
		return finished, err
	}))
}

// MoveOffAgent queues the run again for another agent than moved names, which holds it with fence
// and could not prepare its sandbox; guarded as its verdict is, on the agent's key too: one revoked
// or bound to other projects meanwhile moves nothing.
func (s *RunService) MoveOffAgent(ctx context.Context, id uuid.UUID, moved model.Moved, fence int64) (*model.Run, error) {
	return s.runs.MoveForAgent(ctx, id, moved.Agent, "moveRunOff", func(current model.Run) (model.Run, error) {
		return current.MoveOff(moved, fence)
	})
}

// FinishAssignmentOnAgent writes a build's or unit's end as its agent reported it (B83, B123):
// guarded by its agent, fence and state; decided, when set, runs in the same transaction. Its run
// does not move.
func (s *RunService) FinishAssignmentOnAgent(ctx context.Context, id uuid.UUID, verdict model.AgentVerdict, decided func(ctx context.Context, ended model.Assignment) error) (*model.Assignment, error) {
	return s.runs.FinishAssignment(ctx, id, verdict.Agent, func(current model.Assignment) (model.Assignment, error) {
		return current.FinishedOn(verdict)
	}, decided)
}

// GiveUpAssignmentOnAgent ends a build's or unit's assignment errored as end says (B85, B86),
// guarded like its verdict; decided runs in the same transaction. Its run does not move.
func (s *RunService) GiveUpAssignmentOnAgent(ctx context.Context, id uuid.UUID, end model.GiveUp, decided func(ctx context.Context, ended model.Assignment) error) (*model.Assignment, error) {
	return s.runs.MoveAssignment(ctx, id, "giveUpAssignment", func(current model.Assignment) (model.Assignment, error) {
		return current.GivenUpOn(end)
	}, decided)
}

// TakeAssignmentAgain writes the given-up assignment taken.ID held again by taken's agent and
// session with its payload, in the transaction ctx carries (B143).
func (s *RunService) TakeAssignmentAgain(ctx context.Context, taken model.Assignment) (*model.Assignment, error) {
	return s.runs.MoveAssignment(ctx, taken.ID, "takeAssignmentAgain", func(current model.Assignment) (model.Assignment, error) {
		return current.TakenAgain(taken.Agent, taken.Session, taken.Payload)
	}, nil)
}

// EndQueued ends a queued run errored that no agent is given, as summary says why: its planning
// kept failing (B143), or none can take its files (B168). One that is not queued any more is
// model.ErrConflict.
func (s *RunService) EndQueued(ctx context.Context, id uuid.UUID, summary string) (*model.Run, error) {
	return s.runs.Move(ctx, id, "endQueuedRun", func(current model.Run) (model.Run, error) {
		if current.State != model.RunStateQueued {
			return model.Run{}, fmt.Errorf("end queued run %s: it is %s: %w", id, current.State, model.ErrConflict)
		}
		return s.finishedBy(current, model.Errored(summary))
	})
}

// HeldUnitAssignments answers the builds' and units' assignments agents hold (B83, B85).
func (s *RunService) HeldUnitAssignments(ctx context.Context) ([]model.Assignment, error) {
	return s.runs.HeldUnitAssignments(ctx)
}

// CreateAssignment writes a unit's new assignment in the transaction ctx carries (B123).
func (s *RunService) CreateAssignment(ctx context.Context, assignment model.Assignment) (*model.Assignment, error) {
	return s.runs.CreateAssignment(ctx, assignment)
}

// AssignmentByID reads an assignment, or model.ErrNotFound.
func (s *RunService) AssignmentByID(ctx context.Context, id uuid.UUID) (*model.Assignment, error) {
	return s.runs.AssignmentByID(ctx, id)
}

// BuildAssignment reads a units run's build, model.ErrNotFound while it has none.
func (s *RunService) BuildAssignment(ctx context.Context, run uuid.UUID) (*model.Assignment, error) {
	return s.runs.BuildAssignment(ctx, run)
}

// UnitAssignmentsEndedSince answers every build's and unit's assignment that ended since a time (B89).
func (s *RunService) UnitAssignmentsEndedSince(ctx context.Context, since time.Time) ([]model.Assignment, error) {
	return s.runs.UnitAssignmentsEndedSince(ctx, since, endedPage)
}

// HeldUnitAssignmentsOfAgent answers the builds' and units' assignments an agent holds (B83, B86).
func (s *RunService) HeldUnitAssignmentsOfAgent(ctx context.Context, agent uuid.UUID) ([]model.Assignment, error) {
	return s.runs.HeldUnitAssignmentsOfAgent(ctx, agent)
}

// RecordSandbox records the sandbox of agent's assignment of fence as its released names it, once
// (B90).
func (s *RunService) RecordSandbox(ctx context.Context, assignment, agent uuid.UUID, fence int64, sandbox string) (bool, error) {
	return s.runs.RecordSandbox(ctx, assignment, agent, fence, sandbox)
}

// GiveUpOnAgent finishes the run of an agent's assignment errored as end says (B85, B86): guarded
// by state, agent and fence.
func (s *RunService) GiveUpOnAgent(ctx context.Context, id uuid.UUID, end model.GiveUp) (*model.Run, error) {
	return s.runs.Move(ctx, id, "giveUpRun", func(current model.Run) (model.Run, error) {
		given, err := current.GivenUpOn(end)
		given.ServerVersion = cmp.Or(current.ServerVersion, s.version)
		return given, err
	})
}

// EndedOnAgentsSince answers every agent's run that ended since a time (B89).
func (s *RunService) EndedOnAgentsSince(ctx context.Context, since time.Time) ([]model.Run, error) {
	return s.runs.EndedOnAgentsSince(ctx, since, endedPage)
}

// endedPage is the page in which EndedOnAgentsSince reads.
const endedPage = 1000

// RunningOfAgent answers the running runs of an agent, oldest first (B83, B86).
func (s *RunService) RunningOfAgent(ctx context.Context, agent uuid.UUID) ([]model.Run, error) {
	return s.runs.RunningOfAgent(ctx, agent)
}

// Abort cancels a run for the server itself, with the reason as its summary: a run still waiting
// for its push ten minutes after its request ("no push received", B66).
func (s *RunService) Abort(ctx context.Context, id uuid.UUID, reason string) (*model.Run, error) {
	return s.runs.Move(ctx, id, "abortRun", func(current model.Run) (model.Run, error) {
		return current.Aborted(reason)
	})
}

// AbortWaiting cancels a run that still waits for its push, with the reason as its summary: the
// waiting deadline's cancel (B66). A run that moved on answers model.ErrConflict, never a cancel
// of a queued or running run (B62).
func (s *RunService) AbortWaiting(ctx context.Context, id uuid.UUID, reason string) (*model.Run, error) {
	return s.runs.Move(ctx, id, "abortRun", func(current model.Run) (model.Run, error) {
		if current.State != model.RunStateWaiting {
			return model.Run{}, fmt.Errorf("run %s is %s, only a waiting run misses its deadline: %w", id, current.State, model.ErrConflict)
		}
		return current.Aborted(reason)
	})
}

// AuthenticatePush answers the run a push may write to: the run of that id while it is waiting,
// if token is its push token (B64, B66). The token stays valid for every try while the run
// waits. An unknown run or a wrong token is model.ErrNotFound, a run that waits no more
// model.ErrConflict.
func (s *RunService) AuthenticatePush(ctx context.Context, id uuid.UUID, token string) (*model.Run, error) {
	hash, err := s.runs.PushTokenHash(ctx, id)
	if err != nil {
		return nil, err
	}
	if !secret.Matches(token, hash) {
		return nil, fmt.Errorf("push to run %s: %w", id, model.ErrNotFound)
	}
	run, err := s.runs.ByID(ctx, id)
	if err != nil {
		return nil, err
	}
	if run.State != model.RunStateWaiting {
		return nil, fmt.Errorf("push to run %s, which is %s: %w", id, run.State, model.ErrConflict)
	}
	return run, nil
}

// Answer is an answer from the record (B74): the run's key, its source, the age a source may
// have, and the answer's time for its summary.
type Answer struct {
	Key        model.AnswerKey
	Source     model.Run
	MaximumAge time.Duration
	Now        time.Time
}

// Answer finishes a queued run green with the verdict of answer's source in one guarded
// statement that re-checks, by the database's clock, that the source still is the newest judged
// run of the key, green, within the age; otherwise model.ErrConflict and nothing changes.
func (s *RunService) Answer(ctx context.Context, id uuid.UUID, answer Answer) (*model.Run, error) {
	return s.runs.Answer(ctx, id, answer.Key, answer.MaximumAge, func(current model.Run) (model.Run, error) {
		answered, err := current.Answered(answer.Source, answer.Key, answer.Now)
		answered.ServerVersion = s.version // the server that answered it; no stage past its queue (B8)
		return answered, err
	})
}

// Finish finishes a run with its outcome (B63): verdict, exit code and one summary line, cut with
// model.SummaryLine; model.TimedOut is the outcome of a timeout. A queued run finishes only as
// errored. stages are the boundaries the run passed since its start (B8).
func (s *RunService) Finish(ctx context.Context, id uuid.UUID, outcome model.Outcome, stages model.Stages) (*model.Run, error) {
	return s.ended(s.runs.Move(ctx, id, "finishRun", func(current model.Run) (model.Run, error) {
		current.Stages = current.Stages.With(stages)
		return s.finishedBy(current, outcome)
	}))
}

// OnRedPart sets who is told of each part this server ends red, before the call that ended it
// returns, so before its slot is free for another run (B139). Set before runs end.
func (s *RunService) OnRedPart(told func(split uuid.UUID)) { s.redPart = told }

func (s *RunService) ended(run *model.Run, err error) (*model.Run, error) {
	if err == nil && s.redPart != nil && run.ParentRun != nil && run.Verdict == model.VerdictRed {
		s.redPart(*run.ParentRun)
	}
	return run, err
}

// FinishRecovered is Finish of a run a stopped server left: a units run ends with its units and
// its build, so none is left waiting for an agent no server may serve it to any more (B128).
func (s *RunService) FinishRecovered(ctx context.Context, id uuid.UUID, outcome model.Outcome, stages model.Stages) (*model.Run, error) {
	return s.ended(s.runs.MoveEndingUnits(ctx, id, "finishRun", func(current model.Run) (model.Run, error) {
		current.Stages = current.Stages.With(stages)
		finished, err := s.finishedBy(current, outcome)
		if err == nil && s.units != nil && current.IsUnits() {
			finished.Assignment = current.Assignment // given up with its units, not by the move
		}
		return finished, err
	}, func(ctx context.Context, finished model.Run) error {
		return s.endUnits(ctx, finished, cmp.Or(outcome.Summary, model.SummaryServerRestarted))
	}))
}

// UnitJournal is what the record says of a units run's own log (B128).
func (s *RunService) UnitJournal(ctx context.Context, run uuid.UUID) (*model.UnitJournal, error) {
	return s.runs.UnitJournal(ctx, run)
}

// AttemptStanding is what the record says of a build's or unit's assignment of run (B128).
func (s *RunService) AttemptStanding(ctx context.Context, run, assignment uuid.UUID) (*model.AttemptStanding, error) {
	return s.runs.AttemptStanding(ctx, run, assignment)
}

// RecordMaintenance moves the waiting deadline of a run whose push a collection's window refused
// past until, that window's end (B66, B117); a run that waits no more, or whose recorded end is
// later, is left alone (B62).
func (s *RunService) RecordMaintenance(ctx context.Context, id uuid.UUID, until time.Time) error {
	_, err := s.runs.RecordMaintenance(ctx, id, until)
	return err
}

// ErrDeadlineMoved is a waiting run's deadline end that a collection's window moved past since the
// deadline was armed (B66, B117): the run waits on, for the moved deadline. It is a
// model.ErrConflict.
var ErrDeadlineMoved = fmt.Errorf("the run's waiting deadline moved: %w", model.ErrConflict)

// ExpireWaiting cancels a waiting run whose deadline passed, the one armed for maintenanceUntil
// (nil: no window moved it), with the reason as its summary (B66): a window that moved the
// deadline since answers ErrDeadlineMoved, a run that moved on model.ErrConflict.
func (s *RunService) ExpireWaiting(ctx context.Context, id uuid.UUID, reason string, maintenanceUntil *time.Time) (*model.Run, error) {
	return s.runs.MoveAtDeadline(ctx, id, "abortRun", maintenanceUntil, func(current model.Run) (model.Run, error) {
		if current.State != model.RunStateWaiting {
			return model.Run{}, fmt.Errorf("run %s is %s, only a waiting run misses its deadline: %w", id, current.State, model.ErrConflict)
		}
		if err := deadlineStands(current, maintenanceUntil); err != nil {
			return model.Run{}, err
		}
		return current.Aborted(reason)
	})
}

// ExpireUnderMaintenance finishes errored a waiting run whose deadline a collection's window
// moved past maintenanceUntil and that got no push by it (B66, B117). A window that moved the
// deadline since answers ErrDeadlineMoved, a run that moved on model.ErrConflict.
func (s *RunService) ExpireUnderMaintenance(ctx context.Context, id uuid.UUID, maintenanceUntil time.Time) (*model.Run, error) {
	return s.runs.MoveAtDeadline(ctx, id, "expireRunUnderMaintenance", &maintenanceUntil, func(current model.Run) (model.Run, error) {
		if current.State != model.RunStateWaiting {
			return model.Run{}, fmt.Errorf("run %s is %s, only a waiting run misses its deadline: %w", id, current.State, model.ErrConflict)
		}
		if err := deadlineStands(current, &maintenanceUntil); err != nil {
			return model.Run{}, err
		}
		expired, err := current.ExpiredUnderMaintenance()
		if err != nil {
			return model.Run{}, err
		}
		expired.ServerVersion = cmp.Or(current.ServerVersion, s.version)
		return expired, nil
	})
}

// ExpireAwaitingCommit finishes errored a waiting run with ref whose commit did not come by its
// deadline, the one armed for maintenanceUntil (B113), cause saying why. A window that moved the
// deadline since answers ErrDeadlineMoved, a run that moved on model.ErrConflict.
func (s *RunService) ExpireAwaitingCommit(ctx context.Context, id uuid.UUID, cause *model.CommitAwaitedError, maintenanceUntil *time.Time) (*model.Run, error) {
	return s.runs.MoveAtDeadline(ctx, id, "expireRunAwaitingCommit", maintenanceUntil, func(current model.Run) (model.Run, error) {
		if current.State != model.RunStateWaiting {
			return model.Run{}, fmt.Errorf("run %s is %s, only a waiting run misses its deadline: %w", id, current.State, model.ErrConflict)
		}
		if err := deadlineStands(current, maintenanceUntil); err != nil {
			return model.Run{}, err
		}
		return s.finishedBy(current, failureOutcome(cause))
	})
}

// deadlineStands checks that a waiting run's maintenance end is still maintenanceUntil, the one
// its expired deadline was armed for; its caller checked that the run waits.
func deadlineStands(current model.Run, maintenanceUntil *time.Time) error {
	same := (current.MaintenanceUntil == nil) == (maintenanceUntil == nil) &&
		(maintenanceUntil == nil || current.MaintenanceUntil.Equal(*maintenanceUntil))
	if !same {
		return fmt.Errorf("run %s: %w", current.ID, ErrDeadlineMoved)
	}
	return nil
}

// RecordCancelledStages writes the stages a cancelled run's execution passed before it stopped
// (B8); a run that is not cancelled is left alone (B62).
func (s *RunService) RecordCancelledStages(ctx context.Context, id uuid.UUID, stages model.Stages) error {
	_, err := s.runs.RecordCancelledStages(ctx, id, stages)
	return err
}

// ProjectLimits answers the most runs executing at once of each project that has such a limit
// (B139).
func (s *RunService) ProjectLimits(ctx context.Context) (map[uuid.UUID]int, error) {
	return s.runs.ProjectLimits(ctx)
}
