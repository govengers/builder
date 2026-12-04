package service_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/origin"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
)

// leadingOnce leads from Run's start until the test pauses it.
type leadingOnce struct {
	mutex   sync.Mutex
	pause   context.CancelFunc
	leading chan struct{} // closed when the work began; nil makes none
}

func (l *leadingOnce) WhileLeading(ctx context.Context, work func(ctx context.Context) error) error {
	leading, cancel := context.WithCancel(ctx)
	l.mutex.Lock()
	l.pause = cancel
	l.mutex.Unlock()
	if l.leading != nil {
		go func() {
			time.Sleep(10 * time.Millisecond) // past the period's clean and start requests
			close(l.leading)
		}()
	}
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
	p.started <- id
	select {
	case <-p.release(id):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return &model.Project{ID: id}, nil
}

func (p *heldProjects) MirroredIDs(context.Context) ([]uuid.UUID, error) { return p.mirrored, nil }

type cleaningRepositories struct{ cleaned atomic.Int64 }

func (r *cleaningRepositories) MarkMirror(context.Context, uuid.UUID, int64) (bool, error) {
	return false, nil
}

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
	done         chan struct{}
}

func newOriginHarness(t *testing.T, interval time.Duration, atOnce int, mirrored ...uuid.UUID) *originHarness {
	t.Helper()
	harness := &originHarness{
		projects: newHeldProjects(), leadership: &leadingOnce{}, repositories: &cleaningRepositories{},
		events: &testapplication.Events{}, done: make(chan struct{}),
	}
	harness.projects.mirrored = mirrored
	limits := model.NewFetchLimits(1)
	harness.free.Store(1 << 40)
	fetcher, err := service.NewMirrorFetcher(&service.MirrorFetcherOptions{Repositories: &fetches{}})
	require.NoError(t, err)
	publisher, err := service.NewMirrorPublisher(&service.MirrorPublisherOptions{
		Repositories: &mirrorStore{heads: map[string]string{}}, Fence: fence{}, RepositoryMaximumBytes: 1 << 30,
	})
	require.NoError(t, err)
	harness.service, err = service.NewOriginService(&service.OriginServiceOptions{
		Projects: harness.projects, Repositories: harness.repositories, Fetcher: fetcher, Publisher: publisher,
		Relay: func(context.Context, origin.Target) (service.RelaySession, error) {
			t.Error("a project that is not mirrored opens no relay")
			return nil, context.Canceled
		},
		Leadership: harness.leadership, Limits: limits, Interval: interval, AtOnce: atOnce,
		FreeBytes: func() (int64, error) { return harness.free.Load(), nil }, Emitter: harness.events,
		RetryLadder: []time.Duration{50 * time.Millisecond},
	})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	go func() {
		defer close(harness.done)
		_ = harness.service.Run(ctx)
	}()
	t.Cleanup(func() { cancel(); <-harness.done })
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

// requireNoStart requires that no fetch starts within a moment.
func (h *originHarness) requireNoStart(t *testing.T, within time.Duration) {
	t.Helper()
	select {
	case id := <-h.projects.started:
		t.Fatalf("a fetch of %s started", id)
	case <-time.After(within):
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
	harness := newOriginHarness(t, time.Millisecond, 4)
	project := uuid.New()
	waitForLeading(t, harness)

	harness.service.Request(project)
	require.Equal(t, project, harness.awaitStart(t))
	for range 3 {
		harness.service.Request(project)
	}
	harness.requireNoStart(t, 100*time.Millisecond)
	harness.projects.release(project) <- struct{}{}

	require.Equal(t, project, harness.awaitStart(t), "the requests during the fetch made one more")
	harness.projects.release(project) <- struct{}{}
	harness.requireNoStart(t, 200*time.Millisecond)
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
		time.Sleep(5 * time.Millisecond) // distinct times of asking
	}

	for _, project := range projects {
		require.Equal(t, project, harness.awaitStart(t))
		harness.projects.release(project) <- struct{}{}
	}
}

func TestAFetchShortOfRoomOnlyThroughRunningOnesWaitsForTheirEnd(t *testing.T) {
	harness := newOriginHarness(t, time.Millisecond, 4)
	waitForLeading(t, harness)
	harness.free.Store(model.NewFetchLimits(1).ScratchBytes + 1) // room for one fetch
	first, second := uuid.New(), uuid.New()
	harness.service.Request(first)
	require.Equal(t, first, harness.awaitStart(t))

	harness.service.Request(second)
	harness.requireNoStart(t, 100*time.Millisecond)
	require.Empty(t, harness.events.Matching("fetch.outcome", "no_room"), "a reservation is no failure")
	harness.projects.release(first) <- struct{}{}

	require.Equal(t, second, harness.awaitStart(t))
	harness.projects.release(second) <- struct{}{}
}

func TestAFetchShortOfRoomWithNoneRunningFailsAndIsRetried(t *testing.T) {
	harness := newOriginHarness(t, time.Millisecond, 4)
	waitForLeading(t, harness)
	harness.free.Store(0)
	project := uuid.New()

	harness.service.Request(project)

	harness.events.Await(t, "fetch.outcome", "no_room")
	harness.free.Store(1 << 40)
	require.Equal(t, project, harness.awaitStart(t), "the retry ladder asks again")
	harness.projects.release(project) <- struct{}{}
}

func TestAPauseEndsTheRunningFetch(t *testing.T) {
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
	harness.requireNoStart(t, 100*time.Millisecond)
}

// waitForLeading waits until Run leads: its leading period cleaned the staging.
func waitForLeading(t *testing.T, harness *originHarness) {
	t.Helper()
	require.Eventually(t, func() bool { return harness.repositories.cleaned.Load() > 0 }, 10*time.Second, time.Millisecond)
}
