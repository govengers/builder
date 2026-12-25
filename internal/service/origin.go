package service

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/livewire"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/client/origin"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
)

// retryLadder is when a fetch with a failed step is tried again; after its last rung the step's
// mirror is stale until a later request succeeds (B112).
var retryLadder = []time.Duration{time.Minute, 5 * time.Minute, 15 * time.Minute, 60 * time.Minute}

// originProjects read what a fetch needs of a project (repository.ProjectRepository).
type originProjects interface {
	ByID(ctx context.Context, id uuid.UUID) (*model.Project, error)
	MirroredIDsEachPageWithin(ctx context.Context, page repository.PageBound) ([]uuid.UUID, error)
}

// RelaySession is the relay of one fetch (origin.Session).
type RelaySession interface {
	RefLister
	URL() string
	Close() error
}

// OpenRelay opens the relay session of a fetch: main wraps origin.Relay.Open.
type OpenRelay func(ctx context.Context, target origin.Target) (RelaySession, error)

var _ RelaySession = (*origin.Session)(nil)

// originRepositories are the git work of a fetch around its steps (git.Repositories).
type originRepositories interface {
	MirrorHeads(ctx context.Context, project uuid.UUID) (map[string]string, error)
	RemoveScratch(directory string) error
	CleanStaging() error
}

// roomReserver reserves room on the data volume (RoomLedger, B112, B117).
type roomReserver interface {
	Reserve(size int64) (func(), error)
}

// leading runs work while the server leads (leadership.Leader.WhileLeading).
type leading interface {
	WhileLeading(ctx context.Context, work func(ctx context.Context) error) error
}

// OriginService fetches the projects' origins (B111, B112): admission, the two steps of each
// fetch, retries and the stale status. Nothing polls: a fetch starts on a request, a timer is the
// end of an interval or a retry's deadline.
type OriginService struct {
	within       boundedBy
	projects     originProjects
	relay        OpenRelay
	repositories originRepositories
	fetcher      *MirrorFetcher
	publisher    *MirrorPublisher
	leadership   leading
	limits       model.FetchLimits
	interval     time.Duration
	atOnce       int
	room         roomReserver
	unavailable  error
	metrics      *OriginMetrics
	emitter      wideevent.Emitter
	ended        func(project uuid.UUID, fetch OriginFetch)
	ladder       []time.Duration
	feed         livewire.ChangeFeed
	secrets      *OriginSecrets

	targets targetRegistry

	mutex   sync.Mutex
	run     context.Context //nolint:containedctx // the current leading period's, which every fetch derives from
	states  map[uuid.UUID]*originState
	running int
	// fetches counts the fetches started, waits are the runs that wait for one (origin_waits.go).
	fetches uint64
	waits   map[uuid.UUID]*originWait
	// imports counts the publications under way per project, over every leading period.
	imports map[uuid.UUID]int
	woken   func(runs []uuid.UUID)
	// fetching counts the fetches under way, which Run waits for before it returns.
	fetching sync.WaitGroup
	// ends is closed, and made anew, as a fetch of the current period ends (origin_source.go).
	ends chan struct{}
}

// originState is one project's admission (B112): at most one fetch, the interval between starts,
// one pending flag.
type originState struct {
	running    bool
	pending    bool
	seen       bool  // compared with the record in this leading period
	generation int64 // the origin generation compared
	pendingAt  time.Time
	lastStart  time.Time
	timer      *time.Timer
	failures   int
	// rung is when the ladder's next retry is due, zero past its end; early says that the fetch
	// asked for next is a sooner retry, for a run that waits, and counts whether the admitted one
	// climbs the ladder (B113).
	rung       time.Time
	early      bool
	counts     bool
	staleSince map[MirrorStep]time.Time
	// fetched is the origin generation of this period's last successful fetch, nil before one.
	fetched *int64
}

// OriginServiceOptions are the dependencies of an OriginService.
type OriginServiceOptions struct {
	Projects     originProjects     // required
	Relay        OpenRelay          // required
	Repositories originRepositories // required
	Fetcher      *MirrorFetcher     // required
	Publisher    *MirrorPublisher   // required
	Leadership   leading            // required
	Limits       model.FetchLimits
	// Interval is ORIGIN_FETCH_INTERVAL_SECONDS (10 s); AtOnce ORIGIN_FETCHES_AT_ONCE (2).
	Interval time.Duration
	AtOnce   int
	// Room is the data volume's ledger, shared with B117's collection: a fetch holds its scratch
	// quota in it from its start to its end.
	Room roomReserver // required
	// RetryLadder overrides when a failed fetch is tried again: tests shorten it.
	RetryLadder []time.Duration
	// Unavailable is the start check's verdict (B111): non-nil, the server mirrors nothing.
	Unavailable error
	Metrics     *OriginMetrics
	Emitter     wideevent.Emitter // required
	// Ended, when set, is told every fetch's end: the intake's waiting runs and the trust index.
	Ended func(project uuid.UUID, fetch OriginFetch)
	// Woken, when set, is told the runs that wait for a project's fetch whenever one of it ended,
	// or the project lost its mirror (B113): their intakes are taken again.
	Woken func(runs []uuid.UUID)
	// ChangeFeed brings the projects' changes after their commits (B112 (4)); without it a leading
	// period's start fetches every mirrored project, and only fetchOrigin asks later.
	ChangeFeed livewire.ChangeFeed
	// Secrets open a private origin's credential for the relay; nil fetches every origin without one.
	Secrets *OriginSecrets
	// WithTimeout is database.BoundContext but in a test.
	WithTimeout boundedBy
}

// NewOriginService checks its options.
func NewOriginService(options *OriginServiceOptions) (*OriginService, error) {
	if options == nil || options.Projects == nil || options.Relay == nil || options.Repositories == nil || options.Fetcher == nil ||
		options.Publisher == nil || options.Leadership == nil || options.Room == nil || options.Emitter == nil ||
		options.Interval <= 0 || options.AtOnce < 1 || options.Limits.Budget <= 0 {
		return nil, errors.New("origin service: Projects, Relay, Repositories, Fetcher, Publisher, Leadership, Room, Emitter, a positive Interval, AtOnce and Limits are required")
	}
	return &OriginService{
		within:   boundedByDefault(options.WithTimeout),
		projects: options.Projects, relay: options.Relay, repositories: options.Repositories, fetcher: options.Fetcher,
		publisher: options.Publisher, leadership: options.Leadership, limits: options.Limits, interval: options.Interval,
		atOnce: options.AtOnce, room: options.Room, unavailable: options.Unavailable, metrics: options.Metrics,
		emitter: options.Emitter, ended: options.Ended, woken: options.Woken, states: map[uuid.UUID]*originState{}, waits: map[uuid.UUID]*originWait{}, imports: map[uuid.UUID]int{},
		ladder: orLadder(options.RetryLadder), feed: options.ChangeFeed, secrets: orSecrets(options.Secrets),
		targets: targetRegistry{byName: map[string]WebhookTarget{}, names: map[uuid.UUID]string{}},
		ends:    make(chan struct{}),
	}, nil
}

func orSecrets(secrets *OriginSecrets) *OriginSecrets {
	if secrets == nil {
		return NewOriginSecrets(nil)
	}
	return secrets
}

func orLadder(ladder []time.Duration) []time.Duration {
	if len(ladder) == 0 {
		return retryLadder
	}
	return ladder
}

// Run serves fetches while the server leads, until ctx ends. Each leading period starts by
// removing every scratch leftover and requesting a fetch of every mirrored project (B112 (5));
// a pause ends every fetch, which publishes nothing, and starts none.
func (s *OriginService) Run(ctx context.Context) error {
	if !s.mirrors() {
		return nil // the start check's degraded event said why
	}
	// The fetches end with their period's context, a later period not waiting for them; Run does,
	// so nothing of them writes after it returned.
	defer s.fetching.Wait()
	return s.leadership.WhileLeading(ctx, func(leadingContext context.Context) error {
		s.begin(leadingContext)
		defer s.end()
		if err := s.repositories.CleanStaging(); err != nil {
			s.record(leadingContext, "origin.clean_staging", uuid.Nil, err)
		}
		if s.feed != nil {
			s.follow(leadingContext) // its first resync fetches every mirrored project
			return nil
		}
		for _, id := range s.mirroredIDs(leadingContext, "origin.start") {
			s.Request(id)
		}
		<-leadingContext.Done()
		return nil
	})
}

// Mirrors is nil when the server's git can mirror, the start check's reason otherwise (B111).
func (s *OriginService) Mirrors() error {
	return s.unavailable
}

// mirrors says whether the server's git can mirror (B111's start check).
func (s *OriginService) mirrors() bool {
	return s.unavailable == nil
}

// begin starts a leading period with no state of a former one.
func (s *OriginService) begin(ctx context.Context) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.run, s.states, s.running = ctx, map[uuid.UUID]*originState{}, 0
}

// end stops every timer of the period and drops its stale series, which the next period's
// fetches decide again; its fetches end with its context.
func (s *OriginService) end() {
	s.forgetTargets()
	s.mutex.Lock()
	defer s.mutex.Unlock()
	for project, state := range s.states {
		if state.timer != nil {
			state.timer.Stop()
		}
		if s.metrics != nil {
			s.metrics.forget(project)
		}
	}
	s.run = nil
}

// Request asks for a fetch of the project's origin (B112): it starts now, or at the end of the
// project's running fetch or interval, or when a slot of the global bound frees; pending state is
// one flag. A request while the server does not lead is dropped: the next leading period fetches
// every mirrored project anyway.
func (s *OriginService) Request(project uuid.UUID) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.request(project)
}

// request is Request for a caller that holds the mutex.
func (s *OriginService) request(project uuid.UUID) {
	if !s.isLeading() || !s.mirrors() {
		return
	}
	state := s.state(project)
	if !state.pending {
		state.pending, state.pendingAt = true, time.Now()
	}
	s.schedule()
}

func (s *OriginService) state(project uuid.UUID) *originState {
	state, found := s.states[project]
	if !found {
		state = &originState{staleSince: map[MirrorStep]time.Time{}}
		s.states[project] = state
	}
	return state
}

// isLeading says whether the leading period still runs: a pause cancels its context before end
// drops it. The caller holds the mutex.
func (s *OriginService) isLeading() bool {
	return s.run != nil && s.run.Err() == nil
}

// schedule starts the pending fetches that admission allows, in the order their flags were set;
// the caller holds the mutex.
func (s *OriginService) schedule() {
	if !s.isLeading() {
		return
	}
	for _, project := range s.pendingInOrder() {
		state := s.states[project]
		if state.running {
			continue // its end schedules again
		}
		if wait := time.Until(state.lastStart.Add(s.interval)); wait > 0 {
			s.arm(project, state, wait)
			continue
		}
		if s.running >= s.atOnce {
			return // a fetch's end schedules again
		}
		release, err := s.room.Reserve(s.limits.ScratchBytes)
		if !s.isLeading() { // paused during the reservation, which may take a while: nothing counts
			if err == nil {
				release()
			}
			return
		}
		if err != nil {
			if s.running > 0 && errors.Is(err, model.ErrNoRoom) {
				return // the running fetches' reservations may be what is short: their end schedules again
			}
			s.admit(project, state) // a failed start: the next waits the interval
			s.refused(project, state, fmt.Errorf("the data volume lacks room for a fetch: %w", err))
			continue
		}
		s.admit(project, state)
		state.running = true
		s.running++
		s.fetches++
		s.fetching.Add(1)
		go s.fetch(s.run, project, s.fetches, release)
	}
}

// admit takes the project's pending fetch as started now, after the disk's reservation, which may
// have taken a while, and decides whether its failure climbs the retry ladder: not one a waiting
// run asked for before the ladder's next rung is due (B113), whatever happens to the run while it
// runs. The caller holds the mutex.
func (s *OriginService) admit(project uuid.UUID, state *originState) {
	now := time.Now()
	state.counts = (!state.early && !s.awaited(project)) || !now.Before(state.rung)
	state.pending, state.early, state.lastStart = false, false, now
}

func (s *OriginService) pendingInOrder() []uuid.UUID {
	var pending []uuid.UUID
	for project, state := range s.states {
		if state.pending {
			pending = append(pending, project)
		}
	}
	slices.SortFunc(pending, func(left, right uuid.UUID) int {
		return s.states[left].pendingAt.Compare(s.states[right].pendingAt)
	})
	return pending
}

// arm sets the project's one timer to schedule again after wait.
func (s *OriginService) arm(project uuid.UUID, state *originState, wait time.Duration) {
	if state.timer != nil {
		state.timer.Stop()
	}
	run := s.run
	state.timer = time.AfterFunc(wait, func() {
		s.mutex.Lock()
		defer s.mutex.Unlock()
		if s.run == run && s.run != nil {
			s.schedule()
		}
	})
}

// refused counts a fetch the data volume had no room for as begun and failed then, in both steps
// (B112).
func (s *OriginService) refused(project uuid.UUID, state *originState, err error) {
	if s.metrics != nil {
		for _, step := range mirrorSteps {
			s.metrics.fetched(OutcomeNoRoom, step, 0, 0)
		}
	}
	we := wideevent.Begin(s.emitter, "origin.fetch")
	we.String("project.id", project.String()).String("fetch.outcome", string(OutcomeNoRoom)).Err("fetch.error", err)
	we.Emit()
	s.noteFailure(project, classifyFailure(err))
	s.decided(project, state, bothFailed())
}

// decided takes a fetch's outcome per step (true: failed) into the project's admission: a failed
// step's mirror is stale once the retry ladder is used up, a step that succeeded is not; a failed
// step puts the project on the ladder's next rung, both steps succeeding take it off (B112). A
// failure that comes for a waiting run before the ladder's next rung is due climbs nothing (B113):
// the runs' retries never use up the ladder.
func (s *OriginService) decided(project uuid.UUID, state *originState, failedSteps map[MirrorStep]bool) {
	now, failed := time.Now(), false
	for step, stepFailed := range failedSteps {
		if !stepFailed {
			delete(state.staleSince, step)
			continue
		}
		failed = true
		if _, stale := state.staleSince[step]; !stale && state.counts && state.failures >= len(s.ladder) {
			state.staleSince[step] = now
		}
	}
	switch {
	case failed:
		if state.counts {
			s.climb(state, now)
		}
		s.retry(project, state)
	case len(failedSteps) == len(mirrorSteps):
		state.failures, state.rung = 0, time.Time{}
	}
	if s.metrics != nil {
		s.metrics.stale(project, state.staleSince)
	}
}

// forget drops a project's retries and stale status: it has no mirrored origin (anymore).
func (s *OriginService) forget(project uuid.UUID, state *originState) {
	state.failures, state.rung, state.staleSince = 0, time.Time{}, map[MirrorStep]time.Time{}
	if s.metrics != nil {
		s.metrics.forget(project)
	}
}

// climb takes the project to the ladder's next rung, past whose end nothing is due.
func (s *OriginService) climb(state *originState, now time.Time) {
	state.failures++
	state.rung = time.Time{}
	if state.failures <= len(s.ladder) {
		state.rung = now.Add(s.ladder[state.failures-1])
	}
}

// retry arms the project's next fetch: at the ladder's due rung; past the last one it waits for a
// later request. While a run waits for a commit it tries again after the first rung where that is
// sooner (B113).
func (s *OriginService) retry(project uuid.UUID, state *originState) {
	var delay time.Duration
	due := !state.rung.IsZero()
	if due {
		delay = max(0, time.Until(state.rung))
	}
	early := s.awaited(project) && (!due || s.ladder[0] < delay)
	switch {
	case early:
		delay = s.ladder[0]
	case !due:
		return
	}
	if state.timer != nil {
		state.timer.Stop()
	}
	run := s.run
	state.timer = time.AfterFunc(delay, func() {
		s.mutex.Lock()
		defer s.mutex.Unlock()
		if s.run == run && run != nil {
			s.state(project).early = early
			s.request(project)
		}
	})
}

// record emits a wide event of a failure of the service's own work.
func (s *OriginService) record(_ context.Context, name string, project uuid.UUID, err error) {
	we := wideevent.Begin(s.emitter, name)
	if project != uuid.Nil {
		we.String("project.id", project.String())
	}
	we.Err("error", err)
	we.Emit()
}

// finished ends a fetch's admission and schedules again; a fetch of a former leading period
// changes nothing of the current one.
func (s *OriginService) finished(run context.Context, project uuid.UUID, number uint64, fetch OriginFetch) []uuid.UUID {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	state, found := s.states[project]
	if !found || s.run == nil || s.run != run {
		return nil
	}
	waiting := s.fetchEnded(project, number, fetch) // before the admission reads the waits
	state.running = false
	s.running--
	if fetch.NotMirrored {
		s.forget(project, state)
	} else {
		s.decided(project, state, fetch.failedSteps())
	}
	if fetch.Succeeded() {
		state.fetched = &fetch.Generation
	}
	close(s.ends)
	s.ends = make(chan struct{})
	s.schedule()
	return waiting
}

// StaleSince answers since when a step's mirror of the project is stale, zero when it is not.
func (s *OriginService) StaleSince(project uuid.UUID, step MirrorStep) time.Time {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if state, found := s.states[project]; found {
		return state.staleSince[step]
	}
	return time.Time{}
}

// fetch runs one fetch of a project within its budget and reports its end.
func (s *OriginService) fetch(run context.Context, project uuid.UUID, number uint64, release func()) {
	defer s.fetching.Done()
	began := time.Now()
	ctx, cancel := context.WithTimeout(run, s.limits.Budget)
	defer cancel()
	fetch := s.fetchSteps(ctx, project)
	fetch.PeriodEnded = func() bool { return run.Err() != nil }
	fetch.Duration = time.Since(began)
	s.report(project, fetch)
	if s.ended != nil {
		s.ended(project, fetch)
	}
	release() // before the admission schedules again
	s.wake(s.finished(run, project, number, fetch))
}

// fetchSteps marks the mirror, opens the relay session and runs both steps.
func (s *OriginService) fetchSteps(ctx context.Context, id uuid.UUID) OriginFetch {
	fetch := OriginFetch{ID: uuid.Must(uuid.NewV7()), Steps: map[MirrorStep]StepOutcome{}}
	project, err := s.projects.ByID(ctx, id)
	if err != nil {
		return fetch.failedBefore(err)
	}
	if !project.Mirrored() || project.DefaultBranch == nil {
		fetch.NotMirrored = true
		return fetch
	}
	fetch.Generation = project.OriginGeneration
	address, err := url.Parse(*project.OriginURL)
	if err != nil {
		return fetch.failedBefore(fmt.Errorf("the origin's URL: %w", err))
	}
	if _, err := s.publisher.Mark(ctx, id, project.OriginURLGeneration); err != nil {
		return fetch.failedBefore(err)
	}
	credential, private, err := s.secrets.OpenCredential(*project)
	if err != nil {
		return fetch.failedBefore(err)
	}
	target := origin.Target{URL: address, MaximumAnswerBytes: s.limits.AnswerBytes}
	if private {
		target.Credential = &credential
	}
	session, err := s.relay(ctx, target)
	if err != nil {
		return fetch.failedBefore(err)
	}
	defer func() { _ = session.Close() }() // the steps' outcomes carry what failed
	run := stepRun{
		project: project, fetchID: fetch.ID, session: session,
		selection: MirrorSelection{DefaultBranch: *project.DefaultBranch, Patterns: project.Protected()},
	}
	for _, step := range mirrorSteps {
		fetch.Steps[step] = s.runStep(ctx, run, step)
	}
	return fetch
}

// stepRun is what both steps of one fetch share.
type stepRun struct {
	project   *model.Project
	fetchID   uuid.UUID
	selection MirrorSelection
	session   RelaySession
}

// runStep lists, publishes the listing's deletions, fetches, validates, imports and publishes
// one step, and removes its scratch repository.
func (s *OriginService) runStep(ctx context.Context, run stepRun, step MirrorStep) StepOutcome {
	project, selection, session := run.project, run.selection, run.session
	publication := MirrorPublication{
		Project: project.ID, Step: step, Selection: selection, OriginGeneration: project.OriginGeneration,
		URLGeneration: project.OriginURLGeneration, Limits: s.limits,
	}
	result, err := s.fetcher.Step(ctx, MirrorStepRequest{
		Project: project.ID, FetchID: run.fetchID, Step: step, Selection: selection, Lister: session, URL: session.URL(),
		Seeds: func(ctx context.Context) (map[string]string, error) {
			return s.repositories.MirrorHeads(ctx, project.ID)
		},
		Limits: s.limits,
		Listed: func(ctx context.Context, listed map[string]string) error {
			deletions := publication
			deletions.Listed = listed
			_, err := s.publisher.PublishDeletions(ctx, deletions)
			return err
		},
	})
	if err != nil {
		return stepOutcome(err, nil)
	}
	defer func() { _ = s.repositories.RemoveScratch(result.Fetched.Directory) }() // a leftover goes at the next leading start
	publication.Listed, publication.Fetched = result.Listed, result.Fetched
	published, err := s.publish(ctx, publication)
	if err != nil {
		return stepOutcome(err, nil)
	}
	return stepOutcome(nil, &stepFetched{published: published, packBytes: result.Fetched.PackBytes})
}

// publish imports and publishes a step's fetch, marked for the runs that wait (B113).
func (s *OriginService) publish(ctx context.Context, publication MirrorPublication) (*MirrorPublished, error) {
	defer s.importing(publication.Project)()
	return s.publisher.Publish(ctx, publication)
}

// report emits the fetch's wide event and counts it (B116).
func (s *OriginService) report(project uuid.UUID, fetch OriginFetch) {
	we := wideevent.Begin(s.emitter, "origin.fetch")
	we.String("project.id", project.String()).String("fetch.id", fetch.ID.String()).Float64("fetch.duration_seconds", fetch.Duration.Seconds())
	if fetch.Before != nil {
		we.Err("fetch.error", fetch.Before)
		if s.metrics != nil { // a failure before the steps is one of both (B112)
			for _, step := range mirrorSteps {
				s.metrics.fetched(outcomeOf(fetch.Before), step, 0, 0)
			}
		}
	}
	for step, outcome := range fetch.Steps {
		prefix := "fetch." + string(step) + "."
		we.String(prefix+"outcome", string(outcome.Outcome)).Int64(prefix+"pack_bytes", outcome.PackBytes)
		if outcome.Err != nil {
			we.Err(prefix+"error", outcome.Err)
		}
		if s.metrics != nil {
			s.metrics.fetched(outcome.Outcome, step, fetch.Duration, outcome.PackBytes)
		}
	}
	if fetch.Failed() {
		we.Bool("degraded", true)
	}
	we.Success()
	we.Emit()
}
