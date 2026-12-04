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
)

// retryLadder is when a fetch with a failed step is tried again; after its last rung the step's
// mirror is stale until a later request succeeds (B112).
var retryLadder = []time.Duration{time.Minute, 5 * time.Minute, 15 * time.Minute, 60 * time.Minute}

// originProjects read what a fetch needs of a project (repository.ProjectRepository).
type originProjects interface {
	ByID(ctx context.Context, id uuid.UUID) (*model.Project, error)
	MirroredIDs(ctx context.Context) ([]uuid.UUID, error)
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
	MarkMirror(ctx context.Context, project uuid.UUID, urlGeneration int64) (bool, error)
	MirrorHeads(ctx context.Context, project uuid.UUID) (map[string]string, error)
	RemoveScratch(directory string) error
	CleanStaging() error
}

// leading runs work while the server leads (leadership.Leader.WhileLeading).
type leading interface {
	WhileLeading(ctx context.Context, work func(ctx context.Context) error) error
}

// OriginService fetches the projects' origins (B111, B112): admission, the two steps of each
// fetch, retries and the stale status. Nothing polls: a fetch starts on a request, a timer is the
// end of an interval or a retry's deadline.
type OriginService struct {
	projects     originProjects
	relay        OpenRelay
	repositories originRepositories
	fetcher      *MirrorFetcher
	publisher    *MirrorPublisher
	leadership   leading
	limits       model.FetchLimits
	interval     time.Duration
	atOnce       int
	freeBytes    func() (int64, error)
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
	staleSince map[MirrorStep]time.Time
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
	// FreeBytes answers the data volume's free space (statfs).
	FreeBytes func() (int64, error) // required
	// RetryLadder overrides when a failed fetch is tried again: tests shorten it.
	RetryLadder []time.Duration
	// Unavailable is the start check's verdict (B111): non-nil, the server mirrors nothing.
	Unavailable error
	Metrics     *OriginMetrics
	Emitter     wideevent.Emitter // required
	// Ended, when set, is told every fetch's end: the intake's waiting runs and the trust index.
	Ended func(project uuid.UUID, fetch OriginFetch)
	// ChangeFeed brings the projects' changes after their commits (B112 (4)); without it a leading
	// period's start fetches every mirrored project, and only fetchOrigin asks later.
	ChangeFeed livewire.ChangeFeed
	// Secrets open a private origin's credential for the relay; nil fetches every origin without one.
	Secrets *OriginSecrets
}

// NewOriginService checks its options.
func NewOriginService(options *OriginServiceOptions) (*OriginService, error) {
	if options == nil || options.Projects == nil || options.Relay == nil || options.Repositories == nil || options.Fetcher == nil ||
		options.Publisher == nil || options.Leadership == nil || options.FreeBytes == nil || options.Emitter == nil ||
		options.Interval <= 0 || options.AtOnce < 1 || options.Limits.Budget <= 0 {
		return nil, errors.New("origin service: Projects, Relay, Repositories, Fetcher, Publisher, Leadership, FreeBytes, Emitter, a positive Interval, AtOnce and Limits are required")
	}
	return &OriginService{
		projects: options.Projects, relay: options.Relay, repositories: options.Repositories, fetcher: options.Fetcher,
		publisher: options.Publisher, leadership: options.Leadership, limits: options.Limits, interval: options.Interval,
		atOnce: options.AtOnce, freeBytes: options.FreeBytes, unavailable: options.Unavailable, metrics: options.Metrics,
		emitter: options.Emitter, ended: options.Ended, states: map[uuid.UUID]*originState{},
		ladder: orLadder(options.RetryLadder), feed: options.ChangeFeed, secrets: orSecrets(options.Secrets),
		targets: targetRegistry{byName: map[string]WebhookTarget{}, names: map[uuid.UUID]string{}},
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
// a pause ends every fetch, which publishes nothing.
func (s *OriginService) Run(ctx context.Context) error {
	if !s.mirrors() {
		return nil // the start check's degraded event said why
	}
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
		ids, err := s.projects.MirroredIDs(leadingContext)
		if err != nil {
			s.record(leadingContext, "origin.start", uuid.Nil, err)
		}
		for _, id := range ids {
			s.Request(id)
		}
		<-leadingContext.Done()
		return nil
	})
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

// end stops every timer of the period; its fetches end with its context.
func (s *OriginService) end() {
	s.forgetTargets()
	s.mutex.Lock()
	defer s.mutex.Unlock()
	for _, state := range s.states {
		if state.timer != nil {
			state.timer.Stop()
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
	if s.run == nil || !s.mirrors() {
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

// schedule starts the pending fetches that admission allows, in the order their flags were set;
// the caller holds the mutex.
func (s *OriginService) schedule() {
	now := time.Now()
	for _, project := range s.pendingInOrder() {
		state := s.states[project]
		if state.running {
			continue // its end schedules again
		}
		if wait := state.lastStart.Add(s.interval).Sub(now); wait > 0 {
			s.arm(project, state, wait)
			continue
		}
		if s.running >= s.atOnce {
			return // a fetch's end schedules again
		}
		if room := s.room(); room != nil {
			if s.running > 0 {
				return // only the running fetches' reservations are short: their end schedules again
			}
			state.pending = false
			s.failed(project, state, room)
			continue
		}
		state.pending, state.running, state.lastStart = false, true, now
		s.running++
		go s.fetch(s.run, project)
	}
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

// room: the data volume's free space holds the scratch quota of this fetch and of each running
// one (B112).
func (s *OriginService) room() error {
	free, err := s.freeBytes()
	if err != nil {
		return fmt.Errorf("the data volume's free space: %w", err)
	}
	if need := int64(s.running+1) * s.limits.ScratchBytes; free < need {
		return &model.FetchBoundedError{Limit: model.LimitQuota, Detail: fmt.Sprintf(
			"the data volume lacks room for a fetch: %d bytes free, %d needed", free, need)}
	}
	return nil
}

// failed counts a fetch that failed or could not start: the next rung of the retry ladder, after
// which the project's mirror is stale until a later request succeeds (B112).
func (s *OriginService) failed(project uuid.UUID, state *originState, err error) {
	if err != nil {
		if s.metrics != nil {
			s.metrics.fetched(OutcomeNoRoom, MirrorStepProtected, 0, 0)
			s.metrics.fetched(OutcomeNoRoom, MirrorStepOther, 0, 0)
		}
		s.recordLocked(project, err)
	}
	state.failures++
	if state.failures > len(s.ladder) {
		return
	}
	if state.timer != nil {
		state.timer.Stop()
	}
	run := s.run
	state.timer = time.AfterFunc(s.ladder[state.failures-1], func() {
		s.mutex.Lock()
		current := s.run
		s.mutex.Unlock()
		if current == run && current != nil {
			s.Request(project)
		}
	})
}

// recordLocked emits a wide event for a failure outside a fetch.
func (s *OriginService) recordLocked(project uuid.UUID, err error) {
	we := wideevent.Begin(s.emitter, "origin.fetch")
	we.String("project.id", project.String()).String("fetch.outcome", string(OutcomeNoRoom)).Err("fetch.error", err)
	we.Emit()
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

// finished ends a fetch's admission and schedules again.
func (s *OriginService) finished(project uuid.UUID, fetch OriginFetch) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	state, found := s.states[project]
	if !found || s.run == nil {
		return // a fetch of a former leading period
	}
	state.running = false
	s.running--
	now := time.Now()
	for _, step := range []MirrorStep{MirrorStepProtected, MirrorStepOther} {
		if result, ran := fetch.Steps[step]; ran && result.Failed() {
			if _, stale := state.staleSince[step]; !stale && state.failures >= len(s.ladder) {
				state.staleSince[step] = now
			}
		} else if ran {
			delete(state.staleSince, step)
		}
	}
	switch {
	case fetch.Failed() && !fetch.Discarded():
		s.failed(project, state, nil)
	case !fetch.Failed():
		state.failures = 0
	}
	if s.metrics != nil {
		s.metrics.stale(project, state.staleSince, now)
	}
	s.schedule()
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
func (s *OriginService) fetch(run context.Context, project uuid.UUID) {
	began := time.Now()
	ctx, cancel := context.WithTimeout(run, s.limits.Budget)
	defer cancel()
	fetch := s.fetchSteps(ctx, project)
	fetch.Duration = time.Since(began)
	s.report(project, fetch)
	if s.ended != nil {
		s.ended(project, fetch)
	}
	s.finished(project, fetch)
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
	address, err := url.Parse(*project.OriginURL)
	if err != nil {
		return fetch.failedBefore(fmt.Errorf("the origin's URL: %w", err))
	}
	if _, err := s.repositories.MarkMirror(ctx, id, project.OriginURLGeneration); err != nil {
		return fetch.failedBefore(err)
	}
	credential, err := s.secrets.OpenCredential(*project)
	if err != nil {
		return fetch.failedBefore(err)
	}
	session, err := s.relay(ctx, origin.Target{URL: address, Credential: credential, MaximumAnswerBytes: s.limits.AnswerBytes})
	if err != nil {
		return fetch.failedBefore(err)
	}
	defer func() { _ = session.Close() }() // the steps' outcomes carry what failed
	run := stepRun{
		project: project, fetchID: fetch.ID, session: session,
		selection: MirrorSelection{DefaultBranch: *project.DefaultBranch, Patterns: project.Protected()},
	}
	for _, step := range []MirrorStep{MirrorStepProtected, MirrorStepOther} {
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
	seeds, err := s.repositories.MirrorHeads(ctx, project.ID)
	if err != nil {
		return stepOutcome(err, nil)
	}
	publication := MirrorPublication{
		Project: project.ID, Step: step, Selection: selection, OriginGeneration: project.OriginGeneration,
		URLGeneration: project.OriginURLGeneration, Limits: s.limits,
	}
	result, err := s.fetcher.Step(ctx, MirrorStepRequest{
		Project: project.ID, FetchID: run.fetchID, Step: step, Selection: selection, Lister: session, URL: session.URL(),
		Seeds: seeds, Limits: s.limits,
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
	published, err := s.publisher.Publish(ctx, publication)
	if err != nil {
		return stepOutcome(err, nil)
	}
	return stepOutcome(nil, &stepFetched{published: published, packBytes: result.Fetched.PackBytes})
}

// report emits the fetch's wide event and counts it (B116).
func (s *OriginService) report(project uuid.UUID, fetch OriginFetch) {
	we := wideevent.Begin(s.emitter, "origin.fetch")
	we.String("project.id", project.String()).String("fetch.id", fetch.ID.String()).Float64("fetch.duration_seconds", fetch.Duration.Seconds())
	if fetch.Before != nil {
		we.Err("fetch.error", fetch.Before)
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
