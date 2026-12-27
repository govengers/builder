package service

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
)

// CatchUpRemote is the git a new leader catches up with (B166).
type CatchUpRemote interface {
	Ensure(ctx context.Context, project uuid.UUID) error
	RunCommits(ctx context.Context, project uuid.UUID) (map[uuid.UUID]git.RunCommit, error)
	Replay(ctx context.Context, project, run uuid.UUID, commit string, body io.Reader) error
	PushedRefs(ctx context.Context, project, run uuid.UUID) (model.PushedRefs, error)
	Snapshot(ctx context.Context, project, run uuid.UUID) (model.Snapshot, error)
	TreeOf(ctx context.Context, project uuid.UUID, commit string) (string, error)
	Accept(ctx context.Context, project, run uuid.UUID, snapshot model.Snapshot, base bool) error
	EnsureBaseCommits(ctx context.Context, project uuid.UUID, trees []string) error
	Discard(ctx context.Context, project, run uuid.UUID) error
	DropPushed(ctx context.Context, project, run uuid.UUID, stray model.PushedRefs) error
	Land(ctx context.Context, project, run uuid.UUID, commit string) error
	Whole(ctx context.Context, project uuid.UUID, object string) error
	Pin(ctx context.Context, project, run uuid.UUID, commit string) error
	Cut(ctx context.Context, project uuid.UUID, tree string, keeps []func(name string) bool) ([]model.CutTree, error)
}

// CatchUpRecord is the record a new leader catches up with.
type CatchUpRecord interface {
	KeptPushes(ctx context.Context, page repository.PageBound) ([]repository.KeptPush, error)
	PushedPack(ctx context.Context, run uuid.UUID) (model.PushedPack, error)
	PushedPackChunk(ctx context.Context, receive uuid.UUID, number int) ([]byte, error)
}

// ProjectGate says what of a new leader's may be served: a project's repository from the end of
// its first pass on (Ready answers model.ErrCatchingUp before), a run once it is let out.
type ProjectGate interface {
	Ready(project uuid.UUID) error
	Assignable(run, split uuid.UUID) bool
}

// openGate is the gate of a server without standbys.
type openGate struct{}

func (openGate) Ready(uuid.UUID) error { return nil }

func (openGate) Assignable(uuid.UUID, uuid.UUID) bool { return true }

const (
	// catchUpSlots is how many projects work on this server's disk at once, and how many wait for
	// a source: a source that hangs takes no place of a first pass.
	catchUpSlots = 4
	// catchUpProjectBound bounds one pass over one project, catchUpReplayBound one replay of it
	// (the largest push allowed, 500 MiB, needs 9 MB/s), catchUpProofBound each other proof.
	catchUpProjectBound = 2 * time.Minute
	catchUpReplayBound  = time.Minute
	catchUpProofBound   = 30 * time.Second
	// catchUpLoadBound bounds each page of the reads of what a former leader left, the kept pushes
	// and the open runs. Every project is closed until they have answered.
	catchUpLoadBound = 30 * time.Second
	// catchUpSourceBound bounds one source for one project.
	catchUpSourceBound = 30 * time.Second
	// catchUpLostAfter is how long after the catch-up began a run without proof is lost, whatever
	// the reason: without it a dead origin or an unreadable object holds a run for ever. It is
	// longer than the cluster's bad minutes and shorter than an agent's backstop.
	catchUpLostAfter = 10 * time.Minute
	// catchUpRetry is the wait before the next try, doubled up to catchUpRetryMost while every
	// project is open.
	catchUpRetry     = time.Second
	catchUpRetryMost = 30 * time.Second
)

// CatchUpOptions are what NewCatchUp needs; all but Record, Remote and RunService are optional.
type CatchUpOptions struct {
	Record     CatchUpRecord
	Remote     CatchUpRemote
	RunService *RunService
	// Sources bring a project's missing objects from elsewhere, asked in order: another replica,
	// the origin's fetch. While one does not answer, no run is lost before its time.
	Sources []func(ctx context.Context, project uuid.UUID) error
	// Admit tries the run's admission at the intake (IntakeService.TryAdmit), which every kept push
	// is handled under; it never waits, and false says that a push of the run decides.
	Admit func(run uuid.UUID) (release func(), admitted bool)
	// Woken takes the intake of waiting runs whose push is here (Dispatcher.Woken). It must not
	// wait for them.
	Woken func(runs []uuid.UUID)
	// Wake is called when runs may have become assignable.
	Wake func()
	// PassBound bounds one pass over one project, ReplayBound one replay, ProofBound another proof
	// and SourceBound one source; 2 minutes, 1 minute, 30 s and 30 s when zero.
	PassBound, ReplayBound, ProofBound, SourceBound time.Duration
	// WithTimeout gives a step's context its bound, database.BoundContext when nil: steps commit, and
	// a commit keeps its time.
	WithTimeout func(ctx context.Context, bound time.Duration) (context.Context, context.CancelFunc)
	// Now is the clock of the bound after which a run without proof is lost, time.Now when nil.
	Now func() time.Time
	// Registerer, when set, gets the closed projects, since when, and the runs held back.
	Registerer prometheus.Registerer
	Namespace  string
}

// CatchUp is what a new leader does with what it may lack after a takeover (B166, B167). Each
// project has one procedure: a first pass, from this server's disk and the record alone, replays
// the kept pushes its repository has not taken and proves the files of the runs a former leader
// left; then the project is open and only the runs without proof are held back, each for itself,
// while the sources are asked. A run is lost in one place only, on proof or after 10 minutes. Until
// the record is read every project is closed.
type CatchUp struct {
	record  CatchUpRecord
	remote  CatchUpRemote
	runs    *RunService
	sources []func(ctx context.Context, project uuid.UUID) error
	admit   func(run uuid.UUID) (func(), bool)
	woken   func(runs []uuid.UUID)
	wake    func()
	bounds  catchUpBounds
	within  func(ctx context.Context, bound time.Duration) (context.Context, context.CancelFunc)
	now     func() time.Time

	disk, away chan struct{} // the places for work here and for waiting on a source

	leading sync.Mutex // one Lead or Run at a time

	mutex  sync.RWMutex
	period int // counts the Forgets: a try of an ended leadership changes nothing
	// cancel ends the context of the Lead or Run at work, so that nothing it would still write
	// outlives the leadership.
	cancel  context.CancelFunc
	loaded  bool
	pending map[uuid.UUID]*leftBehind // the projects with something left to catch up with
	former  map[uuid.UUID]bool        // the runs a former leader left that are not let out yet
	dead    map[uuid.UUID]bool        // the runs found to be over, held back until Forget
	began   time.Time                 // when the record was read
	since   time.Time                 // when the first try to read it began
}

// catchUpBounds are the bounds of one project's steps.
type catchUpBounds struct{ pass, replay, proof, source time.Duration }

// NewCatchUp fails without the record, the remote or the run service.
func NewCatchUp(options *CatchUpOptions) (*CatchUp, error) {
	if options == nil || options.Record == nil || options.Remote == nil || options.RunService == nil {
		return nil, errors.New("catch-up: Record, Remote and RunService are required")
	}
	wake, now, within, admit, woken := options.Wake, options.Now, options.WithTimeout, options.Admit, options.Woken
	if wake == nil {
		wake = func() {}
	}
	if now == nil {
		now = time.Now
	}
	if within == nil {
		within = database.BoundContext
	}
	if admit == nil {
		admit = func(uuid.UUID) (func(), bool) { return func() {}, true }
	}
	if woken == nil {
		woken = func([]uuid.UUID) {}
	}
	created := &CatchUp{
		record: options.Record, remote: options.Remote, runs: options.RunService, sources: options.Sources, admit: admit, woken: woken, wake: wake, now: now, within: within,
		bounds: catchUpBounds{
			pass: cmp.Or(options.PassBound, catchUpProjectBound), replay: cmp.Or(options.ReplayBound, catchUpReplayBound),
			proof: cmp.Or(options.ProofBound, catchUpProofBound), source: cmp.Or(options.SourceBound, catchUpSourceBound),
		},
		disk: make(chan struct{}, catchUpSlots), away: make(chan struct{}, catchUpSlots),
	}
	if options.Registerer != nil {
		if err := created.register(options.Registerer, options.Namespace); err != nil {
			return nil, err
		}
	}
	return created, nil
}

func (c *CatchUp) register(registerer prometheus.Registerer, namespace string) error {
	gauge := func(name, help string, value func() float64) prometheus.Collector {
		return prometheus.NewGaugeFunc(prometheus.GaugeOpts{Namespace: namespace, Name: name, Help: help}, func() float64 {
			c.mutex.RLock()
			defer c.mutex.RUnlock()
			return value()
		})
	}
	for _, collector := range []prometheus.Collector{
		gauge("catch_up_closed_projects", "Projects a new leader has had no first pass over yet.", func() float64 { return float64(c.closed()) }),
		gauge("catch_up_closed_since_timestamp_seconds", "Since when a project is closed, 0 for none; every one is until the record was read.", func() float64 {
			if c.since.IsZero() || c.loaded && c.closed() == 0 {
				return 0
			}
			return float64(c.since.Unix())
		}),
		gauge("catch_up_held_runs", "Runs of a former leader that are not let out yet.", func() float64 { return float64(len(c.former)) }),
	} {
		if err := registerer.Register(collector); err != nil {
			return fmt.Errorf("catch-up: register metrics: %w", err)
		}
	}
	return nil
}

// closed counts the projects still closed; the caller holds the mutex.
func (c *CatchUp) closed() (count int) {
	for _, left := range c.pending {
		if !left.open {
			count++
		}
	}
	return count
}

// Ready answers model.ErrCatchingUp for a project without its first pass.
func (c *CatchUp) Ready(project uuid.UUID) error {
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	if left := c.pending[project]; !c.loaded || left != nil && !left.open {
		return model.ErrCatchingUp
	}
	return nil
}

// Assignable says whether a run may be given to an agent: a run this leader took in itself has its
// files by its intake, one a former leader left once it is let out. A part, split its split
// run and uuid.Nil for none, waits for that one too: a closing part made after the record was read runs on its commit.
func (c *CatchUp) Assignable(run, split uuid.UUID) bool {
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	held := func(id uuid.UUID) bool { return c.former[id] || c.dead[id] }
	return c.loaded && !held(run) && !held(split) // no run is uuid.Nil
}

// CaughtUp says whether nothing of the former leader's is left to catch up with: Lead read the
// record and no run is without its proof. A leader that is not tells its standbys that it is
// incomplete, so they keep what it may still ask them for.
func (c *CatchUp) CaughtUp() bool {
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	return c.loaded && len(c.pending) == 0
}

// Forget closes everything again: the leadership ended.
func (c *CatchUp) Forget() {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.period++
	if c.cancel != nil {
		c.cancel()
	}
	c.loaded, c.pending, c.former, c.dead, c.began, c.since = false, nil, nil, nil, time.Time{}, time.Time{}
}

// leftBehind is one project's share of the catch-up.
type leftBehind struct {
	pushes []uuid.UUID // oldest first
	// over is what the kept push of a run that was over when the period began holds.
	over map[uuid.UUID]model.Snapshot
	runs []model.Run // the open ones, waiting with a kept push, queued or running: a parent before its parts
	open bool        // the first pass is done; guarded by CatchUp.mutex
	// What the tries found, one of them at a time, true for the whole period: here, the runs whose
	// files are on this disk, the runs of the other kept pushes among them; out, those let out; ended,
	// those that are over.
	here, out, ended map[uuid.UUID]bool
	// other are the runs whose kept push is another commit than their record's: never here.
	other map[uuid.UUID]string
	// headers is what the header of a kept push named when it was read, nothing for one found to
	// be gone: only with its header read is such a run here.
	headers map[uuid.UUID]model.Snapshot
	// The runs whose replay, proof or letting out ran out of time: it goes last.
	slowReplays, slowProofs, slowOuts map[uuid.UUID]bool
}

// settled says whether every run of the project is out or over.
func (l *leftBehind) settled() bool {
	return !slices.ContainsFunc(l.runs, func(run model.Run) bool { return !l.out[run.ID] && !l.ended[run.ID] })
}

// allHere says whether no run of the project lacks its files.
func (l *leftBehind) allHere() bool {
	return !slices.ContainsFunc(l.runs, func(run model.Run) bool { return !l.here[run.ID] && !l.ended[run.ID] })
}

// Lead is one try of everything that is left, each project on its own way: the first pass over a
// closed one, then, for one with a run without proof, the sources one after another, a pass after
// each, and the judgement. The first call of a period reads what the former leader left. It answers
// what is left.
func (c *CatchUp) Lead(ctx context.Context) error {
	c.leading.Lock()
	defer c.leading.Unlock()
	ctx, cancel := c.bound(ctx)
	defer cancel()
	projects, led, err := c.read(ctx)
	if err != nil {
		return err
	}
	var (
		wait     sync.WaitGroup
		mutex    sync.Mutex
		failures []error
	)
	for project, left := range projects {
		try := &projectCatchUp{CatchUp: c, led: led, project: project, left: left}
		wait.Go(func() {
			if err := try.try(ctx); err != nil {
				mutex.Lock()
				defer mutex.Unlock()
				failures = append(failures, err)
			}
		})
	}
	wait.Wait()
	return errors.Join(failures...)
}

// Run catches up until nothing is left, the leading period is over or ctx ends. Each project goes
// its own way: tried again every second while it is closed, else after 1, 2, 4 and up to 30 s, and
// never past the time at which its runs without proof are lost. report gets what a try left, from
// several goroutines.
func (c *CatchUp) Run(ctx context.Context, report func(error)) {
	c.leading.Lock()
	defer c.leading.Unlock()
	ctx, cancel := c.bound(ctx)
	defer cancel()
	var (
		projects map[uuid.UUID]*leftBehind
		led      catchUpTerm
		err      error
	)
	for {
		if projects, led, err = c.read(ctx); err == nil {
			break
		}
		if ctx.Err() != nil {
			return
		}
		report(err)
		if !rest(ctx, catchUpRetry) {
			return
		}
	}
	var wait sync.WaitGroup
	for project, left := range projects {
		try := &projectCatchUp{CatchUp: c, led: led, project: project, left: left}
		wait.Go(func() { c.keepTrying(ctx, try, report) })
	}
	wait.Wait()
}

// bound is ctx ended by the next Forget too, and what releases it.
func (c *CatchUp) bound(ctx context.Context) (context.Context, context.CancelFunc) {
	bounded, cancel := context.WithCancel(ctx)
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.cancel = cancel
	return bounded, cancel
}

// keepTrying tries one project until nothing of it is left or its leading period is over.
func (c *CatchUp) keepTrying(ctx context.Context, try *projectCatchUp, report func(error)) {
	for pause := catchUpRetry; ; {
		err := try.try(ctx)
		if err == nil || ctx.Err() != nil || try.over() {
			return
		}
		report(err)
		next := pause
		if !try.opened() {
			next, pause = catchUpRetry, catchUpRetry
		} else {
			pause = min(2*pause, catchUpRetryMost)
		}
		if until := try.led.began.Add(catchUpLostAfter).Sub(c.now()); until > 0 {
			next = min(next, until)
		}
		if !rest(ctx, next) {
			return
		}
	}
}

// rest waits for pause and answers false where ctx ended first.
func rest(ctx context.Context, pause time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(pause):
		return true
	}
}

// catchUpTerm is one the catch-up works for: its number and when its catch-up began.
type catchUpTerm struct {
	period int
	began  time.Time
}

// read answers the projects with something left and the leadership they are of, reading what a
// former leader left once a period.
func (c *CatchUp) read(ctx context.Context) (map[uuid.UUID]*leftBehind, catchUpTerm, error) {
	c.mutex.Lock()
	period, loaded := c.period, c.loaded
	if c.since.IsZero() {
		c.since = c.now()
	}
	c.mutex.Unlock()
	if !loaded {
		pending, former, err := c.load(ctx)
		if err != nil {
			return nil, catchUpTerm{}, err
		}
		c.mutex.Lock()
		if c.period == period {
			c.loaded, c.pending, c.former, c.dead, c.began = true, pending, former, map[uuid.UUID]bool{}, c.now()
		}
		c.mutex.Unlock()
		c.wake()
	}
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	return maps.Clone(c.pending), catchUpTerm{period: period, began: c.began}, nil
}

// loading is ctx within the bound of one page of load's reads.
func (c *CatchUp) loading(ctx context.Context) (context.Context, context.CancelFunc) {
	return c.within(ctx, catchUpLoadBound)
}

// load reads what a former leader left: the kept pushes and the open runs, by project.
func (c *CatchUp) load(ctx context.Context) (map[uuid.UUID]*leftBehind, map[uuid.UUID]bool, error) {
	projects := map[uuid.UUID]*leftBehind{}
	shareOf := func(project uuid.UUID) *leftBehind {
		if projects[project] == nil {
			projects[project] = &leftBehind{over: map[uuid.UUID]model.Snapshot{}, here: map[uuid.UUID]bool{}, out: map[uuid.UUID]bool{}, ended: map[uuid.UUID]bool{}, other: map[uuid.UUID]string{}, headers: map[uuid.UUID]model.Snapshot{}, slowReplays: map[uuid.UUID]bool{}, slowProofs: map[uuid.UUID]bool{}, slowOuts: map[uuid.UUID]bool{}}
		}
		return projects[project]
	}
	pushes, err := c.record.KeptPushes(ctx, c.loading)
	if err != nil {
		return nil, nil, err
	}
	kept := make(map[uuid.UUID]bool, len(pushes))
	for _, push := range pushes {
		shareOf(push.Project).pushes = append(shareOf(push.Project).pushes, push.Run)
		kept[push.Run] = true
	}
	runs, err := c.runs.InStatesEachPageWithin(ctx, c.loading, model.RunStateWaiting, model.RunStateQueued, model.RunStateRunning)
	if err != nil {
		return nil, nil, err
	}
	open := make(map[uuid.UUID]bool, len(runs))
	for _, run := range runs {
		open[run.ID] = true
	}
	for _, push := range pushes {
		if !open[push.Run] {
			shareOf(push.Project).over[push.Run] = push.Holds
		}
	}
	former := make(map[uuid.UUID]bool, len(runs))
	for _, parts := range []bool{false, true} {
		for _, run := range runs {
			if (run.ParentRun != nil) != parts || run.State == model.RunStateWaiting && !kept[run.ID] {
				continue // a waiting run without a kept push waits for one
			}
			former[run.ID] = true
			shareOf(run.ProjectID).runs = append(shareOf(run.ProjectID).runs, run)
		}
	}
	return projects, former, nil
}
