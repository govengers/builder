package service_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/livewire"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/origin"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
)

// leadingOnce leads from Run's start until the test pauses it.
type leadingOnce struct {
	mutex sync.Mutex
	pause context.CancelFunc
}

func (l *leadingOnce) WhileLeading(ctx context.Context, work func(ctx context.Context) error) error {
	leading, cancel := context.WithCancel(ctx)
	l.mutex.Lock()
	l.pause = cancel
	l.mutex.Unlock()
	_ = work(leading)
	<-ctx.Done()
	return nil
}

// heldProjects hold every fetch at its start until the test releases it; the projects are not
// mirrored, so a released fetch ends at once.
type heldProjects struct {
	started  chan uuid.UUID
	mutex    sync.Mutex
	releases map[uuid.UUID]chan struct{}
	mirrored []uuid.UUID
	// failing fails every fetch at once, before its steps, while set; mirroredFailures fails as
	// many reads of the mirrored projects.
	failing          atomic.Bool
	mirroredFailures atomic.Int32
}

func newHeldProjects() *heldProjects {
	return &heldProjects{started: make(chan uuid.UUID, 64), releases: map[uuid.UUID]chan struct{}{}}
}

func (p *heldProjects) release(id uuid.UUID) chan struct{} {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	release, found := p.releases[id]
	if !found {
		release = make(chan struct{}, 64)
		p.releases[id] = release
	}
	return release
}

func (p *heldProjects) ByID(ctx context.Context, id uuid.UUID) (*model.Project, error) {
	if p.failing.Load() {
		return nil, errors.New("the record is down")
	}
	p.started <- id
	select {
	case <-p.release(id):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return &model.Project{ID: id}, nil
}

func (p *heldProjects) MirroredIDsEachPageWithin(context.Context, repository.PageBound) ([]uuid.UUID, error) {
	if p.mirroredFailures.Add(-1) >= 0 {
		return nil, errors.New("the record is down")
	}
	return p.mirrored, nil
}

type cleaningRepositories struct{ cleaned atomic.Int64 }

func (r *cleaningRepositories) MirrorHeads(context.Context, uuid.UUID) (map[string]string, error) {
	return map[string]string{}, nil
}
func (r *cleaningRepositories) RemoveScratch(string) error { return nil }
func (r *cleaningRepositories) CleanStaging() error        { r.cleaned.Add(1); return nil }

type originHarness struct {
	service      *service.OriginService
	projects     *heldProjects
	leadership   *leadingOnce
	repositories *cleaningRepositories
	events       *testapplication.Events
	free         atomic.Int64
	room         *service.RoomLedger
	registry     *prometheus.Registry
	done         chan struct{}
}

// originHarnessOptions change the origin service's options before it is built.
type originHarnessOptions func(options *service.OriginServiceOptions)

func newOriginHarness(t *testing.T, interval time.Duration, atOnce int, mirrored ...uuid.UUID) *originHarness {
	t.Helper()
	return newOriginHarnessWith(t, interval, atOnce, nil, mirrored...)
}

func newOriginHarnessWith(t *testing.T, interval time.Duration, atOnce int, configure originHarnessOptions, mirrored ...uuid.UUID) *originHarness {
	t.Helper()
	harness := &originHarness{
		projects: newHeldProjects(), leadership: &leadingOnce{}, repositories: &cleaningRepositories{},
		events: &testapplication.Events{}, registry: prometheus.NewRegistry(), done: make(chan struct{}),
	}
	metrics, err := service.NewOriginMetrics(harness.registry, "builder")
	require.NoError(t, err)
	harness.projects.mirrored = mirrored
	limits := model.NewFetchLimits(1)
	harness.free.Store(1 << 40)
	harness.room = service.NewRoomLedgerOf(func() (int64, error) { return harness.free.Load(), nil })
	fetcher, err := service.NewMirrorFetcher(&service.MirrorFetcherOptions{Repositories: &fetches{}})
	require.NoError(t, err)
	publisher, err := service.NewMirrorPublisher(&service.MirrorPublisherOptions{
		Repositories: &mirrorStore{heads: map[string]string{}}, Fence: fence{}, Locks: service.NewProjectLocks(), Consolidations: &consolidationRequests{}, RepositoryMaximumBytes: 1 << 30,
	})
	require.NoError(t, err)
	options := &service.OriginServiceOptions{
		Projects: harness.projects, Repositories: harness.repositories, Fetcher: fetcher, Publisher: publisher,
		Relay: func(context.Context, origin.Target) (service.RelaySession, error) {
			t.Error("a project that is not mirrored opens no relay")
			return nil, context.Canceled
		},
		Leadership: harness.leadership, Limits: limits, Interval: interval, AtOnce: atOnce,
		Room: harness.room, Emitter: harness.events,
		RetryLadder: []time.Duration{50 * time.Millisecond}, Metrics: metrics,
	}
	if configure != nil {
		configure(options)
	}
	harness.service, err = service.NewOriginService(options)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	go func() {
		defer close(harness.done)
		_ = harness.service.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		testapplication.Receive(t, harness.done, testapplication.AwaitDeadline, "harness.done")
	})
	return harness
}

// awaitStart waits for the next fetch's start and answers its project.
func (h *originHarness) awaitStart(t *testing.T) uuid.UUID {
	t.Helper()
	select {
	case id := <-h.projects.started:
		return id
	case <-time.After(10 * time.Second):
		t.Fatal("no fetch started")
		return uuid.Nil
	}
}

// requireNoStart requires that no fetch starts. It is asked in a synctest bubble, outside which
// synctest.Wait panics: the bubble's time passes only once every goroutine of the test waits, so a
// loaded host delays no start past it.
func (h *originHarness) requireNoStart(t *testing.T) {
	t.Helper()
	synctest.Wait()
	select {
	case id := <-h.projects.started:
		t.Fatalf("a fetch of %s started", id)
	case <-time.After(time.Second): //nolint:forbidigo // the bubble's time: synctest.Wait above panics outside one
	}
}

func TestALeadingPeriodCleansTheStagingAndFetchesEveryMirroredProject(t *testing.T) {
	first, second := uuid.New(), uuid.New()
	harness := newOriginHarness(t, time.Millisecond, 4, first, second)

	started := []uuid.UUID{harness.awaitStart(t), harness.awaitStart(t)}

	require.ElementsMatch(t, []uuid.UUID{first, second}, started)
	require.Equal(t, int64(1), harness.repositories.cleaned.Load())
}

func TestAProjectHasOneFetchAtATimeAndOnePendingFlag(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		harness := newOriginHarness(t, time.Millisecond, 4)
		project := uuid.New()
		waitForLeading(t, harness)

		harness.service.Request(project)
		require.Equal(t, project, harness.awaitStart(t))
		for range 3 {
			harness.service.Request(project)
		}
		harness.requireNoStart(t)
		harness.projects.release(project) <- struct{}{}

		require.Equal(t, project, harness.awaitStart(t), "the requests during the fetch made one more")
		harness.projects.release(project) <- struct{}{}
		harness.requireNoStart(t)
	})
}

func TestTwoStartsOfAProjectAreAnIntervalApart(t *testing.T) {
	harness := newOriginHarness(t, 400*time.Millisecond, 4)
	project := uuid.New()
	waitForLeading(t, harness)
	harness.service.Request(project)
	harness.awaitStart(t)
	began := time.Now()
	harness.service.Request(project)
	harness.projects.release(project) <- struct{}{}

	harness.awaitStart(t)

	require.GreaterOrEqual(t, time.Since(began), 300*time.Millisecond)
	harness.projects.release(project) <- struct{}{}
}

func TestTheGlobalBoundStartsPendingProjectsInTheOrderTheyAsked(t *testing.T) {
	harness := newOriginHarness(t, time.Millisecond, 1)
	waitForLeading(t, harness)
	projects := []uuid.UUID{uuid.New(), uuid.New(), uuid.New()}
	for _, project := range projects {
		harness.service.Request(project)
		time.Sleep(5 * time.Millisecond) //nolint:forbidigo // distinct times of asking
	}

	for _, project := range projects {
		require.Equal(t, project, harness.awaitStart(t))
		harness.projects.release(project) <- struct{}{}
	}
}

func TestAFetchShortOfRoomOnlyThroughRunningOnesWaitsForTheirEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		harness := newOriginHarness(t, time.Millisecond, 4)
		waitForLeading(t, harness)
		harness.free.Store(model.NewFetchLimits(1).ScratchBytes + 1) // room for one fetch
		first, second := uuid.New(), uuid.New()
		harness.service.Request(first)
		require.Equal(t, first, harness.awaitStart(t))

		harness.service.Request(second)
		harness.requireNoStart(t)
		require.Empty(t, harness.events.Matching("fetch.outcome", "no_room"), "a reservation is no failure")
		harness.projects.release(first) <- struct{}{}

		require.Equal(t, second, harness.awaitStart(t))
		harness.projects.release(second) <- struct{}{}
	})
}

func TestAFetchShortOfRoomWithNoneRunningFailsAndIsRetried(t *testing.T) {
	harness := newOriginHarness(t, time.Millisecond, 4)
	waitForLeading(t, harness)
	harness.free.Store(0)
	project := uuid.New()

	harness.service.Request(project)

	harness.events.Await(t, "fetch.outcome", "no_room")
	harness.free.Store(1 << 40)
	harness.room = service.NewRoomLedgerOf(func() (int64, error) { return harness.free.Load(), nil })
	require.Equal(t, project, harness.awaitStart(t), "the retry ladder asks again")
	harness.projects.release(project) <- struct{}{}
}

func TestAPauseEndsTheRunningFetch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		harness := newOriginHarness(t, time.Millisecond, 4)
		waitForLeading(t, harness)
		project := uuid.New()
		harness.service.Request(project)
		harness.awaitStart(t)

		harness.leadership.mutex.Lock()
		harness.leadership.pause()
		harness.leadership.mutex.Unlock()

		harness.events.Await(t, "project.id", project.String())
		harness.service.Request(project)
		harness.requireNoStart(t)
	})
}

// A pause cancels the leading period before the period's own goroutine ends it. Held in that
// window, the service takes no request, and the running fetch's end starts no pending one.
func TestAPausedPeriodStartsNoFetchBeforeItEnded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		held := &heldCleaning{cleaningRepositories: &cleaningRepositories{}, release: make(chan struct{})}
		harness := newOriginHarnessWith(t, time.Millisecond, 1, func(options *service.OriginServiceOptions) { options.Repositories = held })
		t.Cleanup(func() { close(held.release) }) // before the harness's cleanup, which waits for Run
		require.Eventually(t, func() bool { return held.cleaned.Load() > 0 }, 10*time.Second, time.Millisecond)
		running, pending := uuid.New(), uuid.New()
		harness.service.Request(running)
		require.Equal(t, running, harness.awaitStart(t))
		harness.service.Request(pending) // the one slot is taken

		harness.leadership.mutex.Lock()
		harness.leadership.pause()
		harness.leadership.mutex.Unlock()
		late := uuid.New()
		harness.service.Request(late)

		require.False(t, harness.service.HoldsFetchState(late), "a request after the pause is dropped")
		harness.events.Await(t, "project.id", running.String())
		harness.requireNoStart(t)
	})
}

// heldCleaning holds the period's goroutine at its cleaning of the staging until the test releases it.
type heldCleaning struct {
	*cleaningRepositories
	release chan struct{}
}

func (r *heldCleaning) CleanStaging() error {
	r.cleaned.Add(1)
	<-r.release
	return nil
}

// A pause that falls into a fetch's reservation starts and records nothing, and what was reserved
// is given back.
func TestAPauseDuringAReservationStartsAndRecordsNothing(t *testing.T) {
	for name, refusal := range map[string]error{"reserved": nil, "no room": model.ErrNoRoom} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				room := &pausingRoom{refusal: refusal}
				harness := newOriginHarnessWith(t, time.Millisecond, 1, func(options *service.OriginServiceOptions) { options.Room = room })
				waitForLeading(t, harness)
				room.pause = func() {
					harness.leadership.mutex.Lock()
					defer harness.leadership.mutex.Unlock()
					harness.leadership.pause()
				}

				harness.service.Request(uuid.New()) // reserves before it returns

				require.Empty(t, harness.events.Matching("fetch.outcome", "no_room"))
				require.Equal(t, refusal == nil, room.released.Load())
				harness.requireNoStart(t)
			})
		})
	}
}

// pausingRoom pauses the leadership while it answers a reservation.
type pausingRoom struct {
	pause    func()
	refusal  error
	released atomic.Bool
}

func (r *pausingRoom) Reserve(int64) (func(), error) {
	r.pause()
	if r.refusal != nil {
		return nil, r.refusal
	}
	return func() { r.released.Store(true) }, nil
}

// waitForLeading waits until Run leads: its leading period cleaned the staging.
func waitForLeading(t *testing.T, harness *originHarness) {
	t.Helper()
	require.Eventually(t, func() bool { return harness.repositories.cleaned.Load() > 0 }, 10*time.Second, time.Millisecond)
}

// projectsFeed delivers the changes the test sends, after its first resync, which waits for
// connected when set.
type projectsFeed struct {
	changes   chan livewire.Change
	connected chan struct{}
}

func (f *projectsFeed) Run(ctx context.Context, onChange func(livewire.Change), onResync func()) error {
	if f.connected != nil {
		<-f.connected
	}
	onResync()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case change := <-f.changes:
			onChange(change)
		}
	}
}

// generationsProjects answer mirrored projects with the generations the test sets.
type generationsProjects struct {
	mutex       sync.Mutex
	generations map[uuid.UUID]int64
	secrets     map[uuid.UUID]model.OriginSecrets
	failing     bool // every read fails, as with the record down
}

func (p *generationsProjects) ByID(_ context.Context, id uuid.UUID) (*model.Project, error) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	if p.failing {
		return nil, errors.New("the record is down")
	}
	generation, found := p.generations[id]
	if !found {
		return nil, model.ErrNotFound
	}
	return &model.Project{
		ID: id, Name: id.String(), OriginURL: new("https://example.com/x.git"), OriginSettings: model.OriginSettings{DefaultBranch: new("main")},
		OriginGeneration: generation, Secrets: p.secrets[id],
	}, nil
}

func (p *generationsProjects) setSecrets(id uuid.UUID, secrets model.OriginSecrets) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	if p.secrets == nil {
		p.secrets = map[uuid.UUID]model.OriginSecrets{}
	}
	p.secrets[id] = secrets
}

func (p *generationsProjects) fail(failing bool) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	p.failing = failing
}

func (p *generationsProjects) MirroredIDsEachPageWithin(context.Context, repository.PageBound) ([]uuid.UUID, error) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	ids := make([]uuid.UUID, 0, len(p.generations))
	for id := range p.generations {
		ids = append(ids, id)
	}
	return ids, nil
}

func (p *generationsProjects) set(id uuid.UUID, generation int64) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	p.generations[id] = generation
}

func (p *generationsProjects) remove(id uuid.UUID) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	delete(p.generations, id)
}

// newFollowingOrigins runs an origin service on the feed, telling each fetch's end.
func newFollowingOrigins(t *testing.T, projects *generationsProjects, feed *projectsFeed, configure ...func(*service.OriginServiceOptions)) (*service.OriginService, <-chan uuid.UUID) {
	t.Helper()
	requested := make(chan uuid.UUID, 16)
	fetcher, err := service.NewMirrorFetcher(&service.MirrorFetcherOptions{Repositories: &fetches{}})
	require.NoError(t, err)
	publisher, err := service.NewMirrorPublisher(&service.MirrorPublisherOptions{
		Repositories: &mirrorStore{heads: map[string]string{}}, Fence: fence{}, Locks: service.NewProjectLocks(), Consolidations: &consolidationRequests{}, RepositoryMaximumBytes: 1 << 30,
	})
	require.NoError(t, err)
	options := &service.OriginServiceOptions{
		Projects: projects, Repositories: &cleaningRepositories{}, Fetcher: fetcher, Publisher: publisher,
		Relay: func(context.Context, origin.Target) (service.RelaySession, error) {
			return nil, errors.New("no origin in this test")
		},
		Leadership: &leadingOnce{}, Limits: model.NewFetchLimits(1), Interval: time.Millisecond, AtOnce: 4,
		Room: service.NewRoomLedgerOf(func() (int64, error) { return 1 << 40, nil }), Emitter: &testapplication.Events{}, ChangeFeed: feed,
		RetryLadder: []time.Duration{time.Hour},
		Ended:       func(project uuid.UUID, _ service.OriginFetch) { requested <- project },
	}
	for _, change := range configure {
		change(options)
	}
	origins, err := service.NewOriginService(options)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); _ = origins.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	return origins, requested
}

func TestTheChangeFeedRequestsANewOrChangedOriginAfterItsCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		existing, created := uuid.New(), uuid.New()
		projects := &generationsProjects{generations: map[uuid.UUID]int64{existing: 3}}
		feed := &projectsFeed{changes: make(chan livewire.Change)}
		_, requested := newFollowingOrigins(t, projects, feed)

		require.Equal(t, existing, awaitFetch(t, requested), "the first resync fetches every mirrored project")

		projects.set(created, 0)
		feed.changes <- livewire.Change{Table: "projects", ID: created.String()}
		require.Equal(t, created, awaitFetch(t, requested))

		feed.changes <- livewire.Change{Table: "projects", ID: existing.String()}
		feed.changes <- livewire.Change{Table: "recipes", ID: existing.String()}
		synctest.Wait() // the unchanged one is compared before its generation moves
		projects.set(existing, 4)
		feed.changes <- livewire.Change{Table: "projects", ID: existing.String()}
		require.Equal(t, existing, awaitFetch(t, requested), "only the moved generation fetches again")
		select {
		case project := <-requested:
			t.Fatalf("an unchanged generation fetched %s", project)
		case <-time.After(time.Second): //nolint:forbidigo // the bubble's time: a fetch still to come has started by then
		}
	})
}

func TestTheWebhookTargetsAreLoadedByTheFirstResyncAndKeptCurrent(t *testing.T) {
	mirrored := uuid.New()
	projects := &generationsProjects{generations: map[uuid.UUID]int64{mirrored: 1}}
	feed := &projectsFeed{changes: make(chan livewire.Change), connected: make(chan struct{})}
	origins, requested := newFollowingOrigins(t, projects, feed)

	_, _, err := origins.WebhookTarget(mirrored.String())
	require.ErrorIs(t, err, service.ErrTargetsLoading, "before the first resync a delivery is answered as a standby's")

	close(feed.connected)
	require.Equal(t, mirrored, awaitFetch(t, requested))
	target, found, err := origins.WebhookTarget(mirrored.String())
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, mirrored, target.Project)
	_, found, err = origins.WebhookTarget("unknown")
	require.NoError(t, err)
	require.False(t, found)

	projects.remove(mirrored)
	feed.changes <- livewire.Change{Table: "projects", ID: mirrored.String()}
	require.Eventually(t, func() bool {
		_, found, _ := origins.WebhookTarget(mirrored.String())
		return !found
	}, 10*time.Second, 5*time.Millisecond, "a project gone or no longer mirrored has no target")
}

func awaitFetch(t *testing.T, ended <-chan uuid.UUID) uuid.UUID {
	t.Helper()
	select {
	case project := <-ended:
		return project
	case <-time.After(10 * time.Second):
		t.Fatal("no fetch")
		return uuid.Nil
	}
}

// currentSecret answers the webhook secret a target verifies with now, empty without a target.
func currentSecret(t *testing.T, origins *service.OriginService, project uuid.UUID) (string, string) {
	t.Helper()
	target, found, err := origins.WebhookTarget(project.String())
	if err != nil || !found {
		return "", ""
	}
	return target.Keys.Valid(time.Now())
}

func TestTheWebhookKeysFollowARotationAndAClearThroughTheFeed(t *testing.T) {
	secrets := newSecrets(t)
	mirrored := uuid.New()
	projects := &generationsProjects{generations: map[uuid.UUID]int64{mirrored: 1}}
	first, err := secrets.RotateWebhookSecret(model.Project{ID: mirrored}, time.Now())
	require.NoError(t, err)
	projects.setSecrets(mirrored, first.Secrets)
	feed := &projectsFeed{changes: make(chan livewire.Change)}
	origins, requested := newFollowingOrigins(t, projects, feed, func(options *service.OriginServiceOptions) { options.Secrets = secrets })
	awaitFetch(t, requested)
	current, _ := currentSecret(t, origins, mirrored)
	require.Equal(t, first.Secret, current)

	second, err := secrets.RotateWebhookSecret(model.Project{ID: mirrored, Secrets: first.Secrets}, time.Now())
	require.NoError(t, err)
	projects.setSecrets(mirrored, second.Secrets)
	feed.changes <- livewire.Change{Table: "projects", ID: mirrored.String()}
	require.Eventually(t, func() bool {
		current, former := currentSecret(t, origins, mirrored)
		return current == second.Secret && former == first.Secret
	}, 10*time.Second, 5*time.Millisecond, "a rotation reaches the verifier: the new secret, the former one within its day")

	projects.setSecrets(mirrored, model.OriginSecrets{}) // clearOriginWebhookSecret
	feed.changes <- livewire.Change{Table: "projects", ID: mirrored.String()}
	require.Eventually(t, func() bool {
		current, former := currentSecret(t, origins, mirrored)
		return current == "" && former == ""
	}, 10*time.Second, 5*time.Millisecond, "a cleared secret stops verifying")
}

func TestAFailedReadDropsTheWebhookTargetAndIsTriedAgain(t *testing.T) {
	secrets := newSecrets(t)
	mirrored := uuid.New()
	projects := &generationsProjects{generations: map[uuid.UUID]int64{mirrored: 1}}
	rotated, err := secrets.RotateWebhookSecret(model.Project{ID: mirrored}, time.Now())
	require.NoError(t, err)
	projects.setSecrets(mirrored, rotated.Secrets)
	feed := &projectsFeed{changes: make(chan livewire.Change)}
	origins, requested := newFollowingOrigins(t, projects, feed, func(options *service.OriginServiceOptions) {
		options.Secrets, options.RetryLadder = secrets, []time.Duration{50 * time.Millisecond}
	})
	awaitFetch(t, requested)

	projects.fail(true)
	projects.setSecrets(mirrored, model.OriginSecrets{}) // cleared while the record is down
	feed.changes <- livewire.Change{Table: "projects", ID: mirrored.String()}
	require.Eventually(t, func() bool {
		_, found, err := origins.WebhookTarget(mirrored.String())
		return err == nil && !found
	}, 10*time.Second, 5*time.Millisecond, "fail closed: the target is gone while the project cannot be read")
	again, err := secrets.RotateWebhookSecret(model.Project{ID: mirrored}, time.Now())
	require.NoError(t, err)
	projects.setSecrets(mirrored, again.Secrets)
	projects.fail(false)

	require.Eventually(t, func() bool {
		current, _ := currentSecret(t, origins, mirrored)
		return current == again.Secret
	}, 10*time.Second, 5*time.Millisecond, "the read is tried again without another change")
}

func TestAResyncDropsTheTargetsItDidNotList(t *testing.T) {
	secrets := newSecrets(t)
	kept, dropped := uuid.New(), uuid.New()
	projects := &generationsProjects{generations: map[uuid.UUID]int64{kept: 1, dropped: 1}}
	for _, id := range []uuid.UUID{kept, dropped} {
		rotated, err := secrets.RotateWebhookSecret(model.Project{ID: id}, time.Now())
		require.NoError(t, err)
		projects.setSecrets(id, rotated.Secrets)
	}
	feed := &askedResyncs{resyncs: make(chan struct{})}
	origins, requested := newFollowingOrigins(t, projects, &projectsFeed{changes: make(chan livewire.Change)}, func(options *service.OriginServiceOptions) {
		options.Secrets, options.ChangeFeed = secrets, feed
	})
	awaitFetch(t, requested)
	awaitFetch(t, requested)
	_, found, err := origins.WebhookTarget(dropped.String())
	require.NoError(t, err)
	require.True(t, found)

	projects.remove(dropped) // no longer mirrored while the feed was down: no change arrives
	feed.resyncs <- struct{}{}

	require.Eventually(t, func() bool {
		_, found, _ := origins.WebhookTarget(dropped.String())
		return !found
	}, 10*time.Second, 5*time.Millisecond)
	_, found, err = origins.WebhookTarget(kept.String())
	require.NoError(t, err)
	require.True(t, found)
}

// A delivery answered as loading is not retried by its sender, so the fetch that covers it must
// start after the targets are loaded. A fetch's admission reserves its room synchronously, so the
// room sees the order without any timing.
func TestNoFetchIsAdmittedBeforeTheFirstResyncLoadedTheTargets(t *testing.T) {
	mirrored := uuid.New()
	projects := &generationsProjects{generations: map[uuid.UUID]int64{mirrored: 1, uuid.New(): 1}}
	room := &loadingWatchingRoom{name: mirrored.String()}
	feed := &gatedFeed{connects: make(chan struct{})}
	origins, requested := newFollowingOrigins(t, projects, &projectsFeed{changes: make(chan livewire.Change)}, func(options *service.OriginServiceOptions) {
		options.Room, options.ChangeFeed = room, feed
	})
	room.origins = origins // before the connect that starts the reads
	feed.connects <- struct{}{}

	awaitFetch(t, requested)
	awaitFetch(t, requested)
	require.False(t, room.early.Load(), "a fetch was admitted while a delivery was still answered as loading")
}

// loadingWatchingRoom notes a reservation made while the targets are still loading.
type loadingWatchingRoom struct {
	origins *service.OriginService
	name    string
	early   atomic.Bool
}

func (r *loadingWatchingRoom) Reserve(int64) (func(), error) {
	if _, _, err := r.origins.WebhookTarget(r.name); errors.Is(err, service.ErrTargetsLoading) {
		r.early.Store(true)
	}
	return func() {}, nil
}

// A leading period that ends during the resync's last read loads no targets: a delivery taken
// then would ask for a fetch nobody starts.
func TestAResyncCutShortByTheEndOfItsPeriodLoadsNoTargets(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	mirrored := uuid.New()
	projects := &endingProjects{generationsProjects: &generationsProjects{generations: map[uuid.UUID]int64{mirrored: 1}}, end: cancel}
	harness := newOriginHarnessWith(t, time.Millisecond, 1, func(options *service.OriginServiceOptions) {
		options.Projects, options.Leadership = projects, neverLeading{}
	})

	harness.service.CompareOnResync(ctx)

	_, _, err := harness.service.WebhookTarget(mirrored.String())
	require.ErrorIs(t, err, service.ErrTargetsLoading)
}

// endingProjects end the leading period while a project is read.
type endingProjects struct {
	*generationsProjects
	end context.CancelFunc
}

func (p *endingProjects) ByID(ctx context.Context, id uuid.UUID) (*model.Project, error) {
	p.end()
	return p.generationsProjects.ByID(ctx, id)
}

type neverLeading struct{}

func (neverLeading) WhileLeading(ctx context.Context, _ func(ctx context.Context) error) error {
	<-ctx.Done()
	return nil
}

// A delivery refused while a project's read failed is not sent again: the read that succeeds asks
// for a fetch, though the origin did not change.
func TestTheReadThatSucceedsAfterAFailedOneRequestsAFetch(t *testing.T) {
	mirrored := uuid.New()
	projects := &generationsProjects{generations: map[uuid.UUID]int64{mirrored: 1}}
	feed := &projectsFeed{changes: make(chan livewire.Change)}
	origins, requested := newFollowingOrigins(t, projects, feed, func(options *service.OriginServiceOptions) {
		options.RetryLadder = []time.Duration{50 * time.Millisecond}
	})
	awaitFetch(t, requested) // the start's, which fails for want of an origin
	awaitFetch(t, requested) // its one retry: nothing else is due now

	projects.fail(true)
	feed.changes <- livewire.Change{Table: "projects", ID: mirrored.String()}
	require.Eventually(t, func() bool {
		_, found, err := origins.WebhookTarget(mirrored.String())
		return err == nil && !found
	}, 10*time.Second, 5*time.Millisecond)
	projects.fail(false)

	require.Equal(t, mirrored, awaitFetch(t, requested))
}

// askedResyncs resyncs at its connect and whenever the test asks, as after a lost connection.
type askedResyncs struct {
	resyncs chan struct{}
}

func (f *askedResyncs) Run(ctx context.Context, _ func(livewire.Change), onResync func()) error {
	onResync()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-f.resyncs:
			onResync()
		}
	}
}

// gatedFeed resyncs once per connect the test lets through, each leading period's Run connecting
// anew.
type gatedFeed struct {
	connects chan struct{}
}

func (f *gatedFeed) Run(ctx context.Context, _ func(livewire.Change), onResync func()) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-f.connects:
	}
	onResync()
	<-ctx.Done()
	return ctx.Err()
}

func TestTheEndOfALeadingPeriodDropsTheTargetsAndTheNextLoadsThemAfresh(t *testing.T) {
	mirrored := uuid.New()
	projects := &generationsProjects{generations: map[uuid.UUID]int64{mirrored: 1}}
	periods := &leadingPeriods{}
	feed := &gatedFeed{connects: make(chan struct{})}
	origins, requested := newFollowingOrigins(t, projects, &projectsFeed{changes: make(chan livewire.Change)}, func(options *service.OriginServiceOptions) {
		options.ChangeFeed, options.Leadership = feed, periods
	})
	feed.connects <- struct{}{}
	awaitFetch(t, requested)
	_, found, err := origins.WebhookTarget(mirrored.String())
	require.NoError(t, err)
	require.True(t, found)

	periods.pauseOnce()

	require.Eventually(t, func() bool {
		_, _, err := origins.WebhookTarget(mirrored.String())
		return errors.Is(err, service.ErrTargetsLoading)
	}, 10*time.Second, 5*time.Millisecond, "the next period verifies nothing before its first resync")
	feed.connects <- struct{}{}
	require.Eventually(t, func() bool {
		_, found, err := origins.WebhookTarget(mirrored.String())
		return err == nil && found
	}, 10*time.Second, 5*time.Millisecond)
}
