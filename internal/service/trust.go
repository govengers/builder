package service

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
)

// trustWalker is the git work of the trust index (git.Repositories): the mirror's heads and the
// first-parent walks.
type trustWalker interface {
	MirrorHeads(ctx context.Context, project uuid.UUID) (map[string]string, error)
	FirstParentMarks(ctx context.Context, project uuid.UUID, walk git.FirstParentWalk, each func(git.TrustMark) error) (bool, error)
}

// TrustService keeps B114's trust index while the server leads: built at a leading period's start,
// kept current by every fetch's end, its removals told by the publication and by a change of the
// origin, and answering lookups. Walks run outside the projects' locks, one at a time over all
// projects, the default branches first; their results are installed under the lock only when the
// branch did not move meanwhile.
type TrustService struct {
	within     boundedBy
	awaitFetch bool
	index      *trustIndex
	locks      *ProjectLocks
	walker     trustWalker
	projects   originProjects
	leadership leading
	emitter    wideevent.Emitter
	ladder     []time.Duration
	// withdrawn counts the branches withdrawn (builder_trust_withdrawals_total); nil counts nothing.
	withdrawn prometheus.Counter

	mutex   sync.Mutex
	queued  []trustBuild
	signal  chan struct{}
	leading context.Context //nolint:containedctx // the current leading period's, which every walk derives from
	// retrying are the projects whose failed reconcile waits on the ladder: one retry each.
	retrying map[uuid.UUID]bool
	// fetched are, with awaitFetch, the origin generation of each project's newest fetch that ended
	// in this leading period.
	fetched map[uuid.UUID]int64
}

// trustBuild is one branch's walk, a build or a fast-forward's additions.
type trustBuild struct {
	project   uuid.UUID
	branch    string
	isDefault bool
	attempt   int
}

// TrustServiceOptions are the dependencies of a TrustService.
type TrustServiceOptions struct {
	// AwaitFetch, set with standbys, keeps every index incomplete at the start of a leading period
	// until the first fetch of its origin in it has ended: the mirror a new leader finds may be
	// seconds old (B166).
	AwaitFetch bool
	Locks      *ProjectLocks  // required: the projects' admission boundaries, shared (B114)
	Walker     trustWalker    // required
	Projects   originProjects // required
	Leadership leading        // required
	Emitter    wideevent.Emitter
	// MaximumPerBranch is TRUST_MAXIMUM_COMMITS_PER_BRANCH, MaximumPerProject TRUST_MAXIMUM_COMMITS.
	MaximumPerBranch  int
	MaximumPerProject int
	// RetryLadder is when a failed walk is tried again, its last rung repeating; tests shorten it.
	RetryLadder []time.Duration
	// Registerer takes builder_trust_index_commits; nil registers nothing.
	Registerer prometheus.Registerer
	Namespace  string
	// WithTimeout is context.WithTimeout but in a test.
	WithTimeout boundedBy
}

// NewTrustService checks its options and registers the index's metric.
func NewTrustService(options *TrustServiceOptions) (*TrustService, error) {
	if options == nil || options.Locks == nil || options.Walker == nil || options.Projects == nil || options.Leadership == nil ||
		options.Emitter == nil || options.MaximumPerBranch < 1 || options.MaximumPerProject < options.MaximumPerBranch {
		return nil, errors.New("trust service: Locks, Walker, Projects, Leadership, Emitter and caps (the project's at least the branch's) are required")
	}
	created := &TrustService{
		awaitFetch: options.AwaitFetch,
		index:      newTrustIndex(options.MaximumPerBranch, options.MaximumPerProject), locks: options.Locks, walker: options.Walker,
		projects: options.Projects, leadership: options.Leadership, emitter: options.Emitter, ladder: orLadder(options.RetryLadder),
		within: boundedByDefault(options.WithTimeout),
		signal: make(chan struct{}, 1),
	}
	if options.Registerer != nil {
		commits := prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Namespace: options.Namespace, Subsystem: "trust", Name: "index_commits",
			Help: "Marks the trust index holds over all projects (B114).",
		}, func() float64 { return float64(created.index.commits()) })
		created.withdrawn = prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: options.Namespace, Subsystem: "trust", Name: "withdrawals_total",
			Help: "Protected branches whose marks a publication or a forced delivery withdrew (B114).",
		})
		for _, collector := range []prometheus.Collector{commits, created.withdrawn} {
			if err := options.Registerer.Register(collector); err != nil {
				return nil, fmt.Errorf("trust service: register metrics: %w", err)
			}
		}
	}
	return created, nil
}

// Lookup answers a tree's trust in the project at the origin generation the caller read (B114):
// one map read under the project's lock, which waits at most for one publication or one change of
// the origin, never for a walk.
func (s *TrustService) Lookup(ctx context.Context, project uuid.UUID, generation int64, tree string) (TrustAnswer, error) {
	unlock, err := s.locks.Lock(ctx, project)
	if err != nil {
		return snapshotAnswer, err
	}
	defer unlock()
	return s.index.lookup(project, generation, tree), nil
}

// Withdraw drops protected branches' marks before the publication that moves them otherwise than
// forward or deletes them (TrustWithdrawal, B114); the fetch's end builds them again from their new
// heads. The caller holds the project's lock.
func (s *TrustService) Withdraw(project uuid.UUID, heads map[string]string) {
	s.index.withdraw(project, heads)
	if s.withdrawn != nil {
		s.withdrawn.Add(float64(len(heads)))
	}
}

// Drop forgets the project's index in the step of a change of its origin generation, before the
// change takes effect for trust (B114). The caller holds the project's lock.
func (s *TrustService) Drop(project uuid.UUID) {
	s.mutex.Lock()
	delete(s.fetched, project) // the new origin's fetch is awaited
	s.mutex.Unlock()
	s.index.drop(project)
}

// Rebuild brings the project's index in line with its row and its mirror again, outside the
// caller's step (after a change of its origin generation, whatever its commit's outcome).
func (s *TrustService) Rebuild(project uuid.UUID) {
	s.mutex.Lock()
	leadingPeriod := s.leading
	s.mutex.Unlock()
	if leadingPeriod != nil {
		s.safely(project, func() { s.reconcile(leadingPeriod, project) })
	}
}

// Ended takes a fetch's end (OriginService's Ended): the index follows what the fetch published.
func (s *TrustService) Ended(project uuid.UUID, fetch OriginFetch) {
	s.mutex.Lock()
	leadingPeriod := s.leading
	// Looked at under the mutex: a period that ended did so before this one's maps were made.
	if s.awaitFetch && fetch.PeriodEnded != nil && fetch.PeriodEnded() { // standbys only
		s.mutex.Unlock()
		return
	}
	if leadingPeriod != nil && s.awaitFetch && !fetch.NotMirrored {
		if s.fetched == nil {
			s.fetched = map[uuid.UUID]int64{}
		}
		// An older origin's fetch may end late: it says nothing about the newer one.
		s.fetched[project] = max(s.fetched[project], fetch.Generation)
	}
	s.mutex.Unlock()
	if leadingPeriod == nil {
		return
	}
	if fetch.NotMirrored {
		s.forgetProject(leadingPeriod, project)
		return
	}
	if protected, ran := fetch.Steps[MirrorStepProtected]; ran && !protected.Failed() {
		// A successful protected step shows the origin's heads: a withdrawn head the mirror
		// still shows is the origin's again (a force push undone), and is built (B114).
		if unlock, err := s.locks.Lock(leadingPeriod, project); err == nil {
			s.index.lift(project)
			unlock()
		}
	}
	s.reconcile(leadingPeriod, project)
}

// Run keeps the index while the server leads, until ctx ends: each leading period begins with every
// mirrored project's index incomplete and built afresh (B114), and its end clears the index.
func (s *TrustService) Run(ctx context.Context) error {
	return s.leadership.WhileLeading(ctx, func(leadingPeriod context.Context) error {
		s.mutex.Lock()
		s.leading, s.queued, s.retrying, s.fetched = leadingPeriod, nil, nil, nil
		s.mutex.Unlock()
		defer func() {
			s.mutex.Lock()
			s.leading, s.queued = nil, nil
			s.mutex.Unlock()
			s.index.clear()
		}()
		s.safely(uuid.Nil, func() { s.beginPeriod(leadingPeriod) })
		s.work(leadingPeriod)
		return nil
	})
}

// beginPeriod reconciles every mirrored project, its index begun afresh.
func (s *TrustService) beginPeriod(ctx context.Context) {
	if s.awaitFetch {
		return // each project's first fetch brings it here (Ended)
	}
	for attempt := 0; ctx.Err() == nil; attempt++ {
		ids, err := s.listMirrored(ctx)
		if err == nil {
			for _, id := range ids {
				s.reconcile(ctx, id)
			}
			return
		}
		s.record("trust.start", uuid.Nil, err)
		wait := time.NewTimer(s.ladder[min(attempt, len(s.ladder)-1)])
		select {
		case <-ctx.Done():
			wait.Stop()
		case <-wait.C:
		}
	}
}

// listMirrored is one bounded read of the mirrored projects.
func (s *TrustService) listMirrored(ctx context.Context) ([]uuid.UUID, error) {
	ctx, cancel := s.within(ctx, recordAttemptTimeout)
	defer cancel()
	return s.projects.MirroredIDs(ctx)
}

// readMirrored reads the project and, of a mirrored one, its mirror's heads, within one bound.
// The project is nil for one that is gone or not mirrored (anymore).
func (s *TrustService) readMirrored(ctx context.Context, id uuid.UUID) (*model.Project, map[string]string, error) {
	ctx, cancel := s.within(ctx, recordAttemptTimeout)
	defer cancel()
	project, err := s.projects.ByID(ctx, id)
	if errors.Is(err, model.ErrNotFound) {
		return nil, nil, nil
	}
	if err != nil || !project.Mirrored() || project.DefaultBranch == nil {
		return nil, nil, err
	}
	heads, err := s.walker.MirrorHeads(ctx, id)
	return project, heads, err
}

// reconcile brings the project's index in line with its row and its mirror: begun afresh at another
// origin generation, a protected head not yet tracked added, one no longer there forgotten, and a
// walk queued for every branch whose installed head is not the mirror's.
func (s *TrustService) reconcile(ctx context.Context, id uuid.UUID) {
	err := s.reconciled(ctx, id)
	if err == nil {
		return
	}
	s.mutex.Lock()
	pending := s.retrying[id]
	if !pending {
		if s.retrying == nil {
			s.retrying = map[uuid.UUID]bool{}
		}
		s.retrying[id] = true
	}
	s.mutex.Unlock()
	if pending {
		s.record("trust.reconcile", id, err) // its retry already waits on the ladder
		return
	}
	s.later(ctx, trustRetry{event: "trust.reconcile", project: id}, err, func() error {
		err := s.reconciled(ctx, id)
		if err == nil {
			s.mutex.Lock()
			delete(s.retrying, id)
			s.mutex.Unlock()
		}
		return err
	})
}

// reconciled is one reconcile; its error is a failed read of the project or of the mirror's heads.
func (s *TrustService) reconciled(ctx context.Context, id uuid.UUID) error {
	project, heads, err := s.readMirrored(ctx, id)
	if err != nil {
		return err
	}
	if project == nil {
		s.forgetProject(ctx, id)
		return nil
	}
	selection := MirrorSelection{DefaultBranch: *project.DefaultBranch, Patterns: project.Protected()}
	protected := map[string]string{}
	for branch, head := range heads {
		if selection.Protects(branch) {
			protected[branch] = head
		}
	}
	unlock, err := s.locks.Lock(ctx, id)
	if err != nil {
		return nil //nolint:nilerr // the leading period ended: nothing to retry
	}
	// Asked under the lock, so a change of the origin cannot slip in, and of every reconcile, a
	// retry scheduled earlier too: nothing is installed of a mirror no fetch of this generation
	// has seen (B166).
	if s.awaitFetch && !s.hasFetched(id, project.OriginGeneration) {
		unlock()
		return nil // that fetch's end brings it here
	}
	stale := s.index.track(id, project.OriginGeneration, selection.DefaultBranch, protected)
	unlock()
	for _, branch := range stale {
		s.enqueue(trustBuild{project: id, branch: branch, isDefault: branch == selection.DefaultBranch})
	}
	return nil
}

// forgetProject drops a project that is gone or no longer mirrored.
func (s *TrustService) forgetProject(ctx context.Context, project uuid.UUID) {
	unlock, err := s.locks.Lock(ctx, project)
	if err != nil {
		return
	}
	defer unlock()
	s.index.forgetProject(project)
}

// enqueue queues a walk, the default branches' before the others' (B114).
func (s *TrustService) enqueue(build trustBuild) {
	s.mutex.Lock()
	if s.leading == nil {
		s.mutex.Unlock()
		return
	}
	position := len(s.queued)
	if build.isDefault {
		for index, queued := range s.queued {
			if !queued.isDefault {
				position = index
				break
			}
		}
	}
	s.queued = append(s.queued[:position], append([]trustBuild{build}, s.queued[position:]...)...)
	s.mutex.Unlock()
	select {
	case s.signal <- struct{}{}:
	default:
	}
}

// work runs the queued walks one at a time until the leading period ends.
func (s *TrustService) work(ctx context.Context) {
	for {
		s.mutex.Lock()
		var build trustBuild
		found := len(s.queued) > 0
		if found {
			build, s.queued = s.queued[0], s.queued[1:]
		}
		s.mutex.Unlock()
		if found {
			s.walk(ctx, build)
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-s.signal:
		}
	}
}

// walk builds a branch's marks, or adds a fast-forward's, outside the project's lock, and installs
// them under it when the branch did not move meanwhile; a discarded walk is queued again, a failed
// one is tried again on the retry ladder.
func (s *TrustService) walk(ctx context.Context, build trustBuild) {
	unlock, err := s.locks.Lock(ctx, build.project)
	if err != nil {
		return
	}
	walk, tracked := s.index.start(build.project, build.branch)
	unlock()
	if !tracked {
		return
	}
	heads, err := s.walker.MirrorHeads(ctx, build.project)
	if err != nil {
		s.retry(ctx, build, err)
		return
	}
	head, present := heads[build.branch]
	if !present {
		s.reconcile(ctx, build.project) // deleted meanwhile: the reconcile forgets it
		return
	}
	if head == walk.head || head == walk.withdrawnFrom {
		return // nothing new, or still the head the branch was withdrawn from
	}
	marks, rebuild, err := s.marks(ctx, build, walk, head)
	if err != nil {
		s.retry(ctx, build, err)
		return
	}
	unlock, err = s.locks.Lock(ctx, build.project)
	if err != nil {
		return
	}
	var installed bool
	if rebuild {
		installed = s.index.install(build.project, build.branch, walk, head, marks)
	} else {
		installed = s.index.add(build.project, build.branch, walk, head, marks)
	}
	unlock()
	if !installed {
		s.enqueue(trustBuild{project: build.project, branch: build.branch, isDefault: build.isDefault}) // moved meanwhile: walked again
	}
}

// marks walks the branch: its additions from its installed head when they join it (the oldest
// added commit's first parent is the installed head) within the cap; else the whole chain from the
// new head. A move that is not forward is withdrawn before the publication (B114); the join is
// checked all the same, so a move that bypassed it is rebuilt, never added beside the old marks.
func (s *TrustService) marks(ctx context.Context, build trustBuild, walk walkStart, head string) ([]git.TrustMark, bool, error) {
	var marks []git.TrustMark
	collect := func(mark git.TrustMark) error {
		marks = append(marks, mark)
		return nil
	}
	if walk.head != "" {
		_, err := s.walker.FirstParentMarks(ctx, build.project, git.FirstParentWalk{Head: head, Stop: walk.head, Limit: s.index.perBranch}, collect)
		if err == nil && len(marks) > 0 && marks[len(marks)-1].Parent == walk.head {
			return withoutParents(marks), false, nil
		}
		// Additions that do not join (more of them than the branch's cap among them), or a stop the
		// mirror no longer holds: a rebuild from the new head (B114).
		marks = nil
	}
	if _, err := s.walker.FirstParentMarks(ctx, build.project, git.FirstParentWalk{Head: head, Limit: s.index.perBranch}, collect); err != nil {
		return nil, false, err
	}
	return withoutParents(marks), true, nil
}

// withoutParents drops the first parents the walk read: the index keeps commit, tree and time only.
func withoutParents(marks []git.TrustMark) []git.TrustMark {
	for index := range marks {
		marks[index].Parent = ""
	}
	return marks
}

// retry records a failed walk and queues it again after the ladder's next rung, while leading; the
// project's index stays incomplete meanwhile (B114: a failed build reads snapshot until rebuilt).
func (s *TrustService) retry(ctx context.Context, build trustBuild, err error) {
	build.attempt++
	s.later(ctx, trustRetry{event: "trust.walk", project: build.project, attempt: build.attempt - 1}, fmt.Errorf("%s: %w", build.branch, err), func() error {
		s.enqueue(build)
		return nil
	})
}

// trustRetry is a failure tried again later: the event that records it, its project and the rung
// of the ladder it waits on first.
type trustRetry struct {
	event   string
	project uuid.UUID
	attempt int
}

// later records a failure and tries again after the ladder's rung for the attempt, its last rung
// repeating, until again succeeds or the leading period ends; each wait ends with the period.
func (s *TrustService) later(ctx context.Context, retry trustRetry, err error, again func() error) {
	if ctx.Err() != nil {
		return
	}
	s.record(retry.event, retry.project, err)
	s.safely(retry.project, func() {
		for attempt := retry.attempt; ; attempt++ {
			wait := time.NewTimer(s.ladder[min(attempt, len(s.ladder)-1)])
			select {
			case <-ctx.Done():
				wait.Stop()
				return
			case <-wait.C:
			}
			err := again()
			if err == nil || ctx.Err() != nil {
				return
			}
			s.record(retry.event, retry.project, err)
		}
	})
}

// safely runs work on a goroutine of its own whose panic is recorded, not the server's end (CON-001).
func (s *TrustService) safely(project uuid.UUID, work func()) {
	go func() {
		defer func() {
			if recovered := recover(); recovered != nil {
				s.record("trust.panic", project, fmt.Errorf("%v", recovered))
			}
		}()
		work()
	}()
}

func (s *TrustService) record(name string, project uuid.UUID, err error) {
	we := wideevent.Begin(s.emitter, name)
	if project != uuid.Nil {
		we.String("project.id", project.String())
	}
	we.Err("error", err)
	we.Emit()
}

// hasFetched says whether a fetch of the project's origin of generation ended in this leading
// period.
func (s *TrustService) hasFetched(project uuid.UUID, generation int64) bool {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	fetched, ended := s.fetched[project]
	return ended && fetched == generation
}
