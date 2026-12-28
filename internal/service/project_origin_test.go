package service_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/process"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/livewire"
)

// mirrorResets records the resets of a project's mirror and checks that the project's lock is held.
type mirrorResets struct {
	locks  *service.ProjectLocks
	resets []int64
	fail   error
	during func() // runs inside a reset, when set
}

func (m *mirrorResets) ResetMirror(_ context.Context, project uuid.UUID, urlGeneration int64) error {
	if !m.locks.Held(project) {
		return errors.New("reset outside the project's lock")
	}
	if m.fail != nil {
		return m.fail
	}
	m.resets = append(m.resets, urlGeneration)
	if m.during != nil {
		m.during()
	}
	return nil
}

func TestAChangeOfTheOriginResetsTheMirrorBeforeItCommits(t *testing.T) {
	t.Parallel()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	mirror := &mirrorResets{locks: service.NewProjectLocks()}
	projects, err := service.NewProjectService(&service.ProjectServiceOptions{ProjectRepository: repositories.Projects, Mirror: mirror, Locks: mirror.locks, Leadership: alwaysLeading{}})
	require.NoError(t, err)
	keys, err := service.NewKeyService(&service.KeyServiceOptions{KeyRepository: repositories.Keys})
	require.NoError(t, err)
	ctx := (&services{keys: keys}).acting(t, model.RoleAdmin)
	_, err = projects.Create(ctx, model.NewProject{
		Name: "mirrored", Image: "sandbox:1", OriginURL: new("https://example.com/a.git"),
		OriginSettings: model.OriginSettings{DefaultBranch: new("main")},
	})
	require.NoError(t, err)

	_, err = projects.Update(ctx, "mirrored", model.ProjectChange{Image: new("sandbox:2")})
	require.NoError(t, err)
	require.Empty(t, mirror.resets, "a change that keeps the origin keeps the mirror")

	moved, err := projects.Update(ctx, "mirrored", model.ProjectChange{OriginURL: new("https://example.com/b.git")})
	require.NoError(t, err)
	require.Equal(t, []int64{1}, mirror.resets)
	require.Equal(t, int64(1), moved.OriginURLGeneration)

	mirror.fail = errors.New("the repository cannot be written")
	_, err = projects.Update(ctx, "mirrored", model.ProjectChange{OriginURL: new("https://example.com/c.git")})
	require.Error(t, err)
	read, err := projects.ByName(ctx, "mirrored")
	require.NoError(t, err)
	require.Equal(t, "https://example.com/b.git", *read.OriginURL, "a change whose reset failed does not commit")
}

func TestAChangeThatKeepsTheGenerationsTakesNoLock(t *testing.T) {
	t.Parallel()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	mirror := &mirrorResets{locks: service.NewProjectLocks()}
	projects, err := service.NewProjectService(&service.ProjectServiceOptions{ProjectRepository: repositories.Projects, Mirror: mirror, Locks: mirror.locks, Leadership: alwaysLeading{}})
	require.NoError(t, err)
	keys, err := service.NewKeyService(&service.KeyServiceOptions{KeyRepository: repositories.Keys})
	require.NoError(t, err)
	ctx := (&services{keys: keys}).acting(t, model.RoleAdmin)
	created, err := projects.Create(ctx, model.NewProject{
		Name: "mirrored", Image: "sandbox:1", OriginURL: new("https://example.com/a.git"),
		OriginSettings: model.OriginSettings{DefaultBranch: new("main")},
	})
	require.NoError(t, err)
	unlock := mustLock(mirror.locks, created.ID) // a publication's transactions, say

	_, err = projects.Update(ctx, "mirrored", model.ProjectChange{Image: new("sandbox:2")})

	require.NoError(t, err, "an image's change does not wait for the project's lock")
	unlock()
	version, _ := mirror.locks.Observe(created.ID)
	require.Zero(t, version, "no generation noted")
}

func TestAPublicationWaitingWhileTheDefaultBranchChangesPublishesNothing(t *testing.T) {
	t.Parallel()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	locks := service.NewProjectLocks()
	projects, err := service.NewProjectService(&service.ProjectServiceOptions{ProjectRepository: repositories.Projects, Mirror: &mirrorResets{locks: locks}, Locks: locks, Leadership: alwaysLeading{}})
	require.NoError(t, err)
	keys, err := service.NewKeyService(&service.KeyServiceOptions{KeyRepository: repositories.Keys})
	require.NoError(t, err)
	ctx := (&services{keys: keys}).acting(t, model.RoleAdmin)
	created, err := projects.Create(ctx, model.NewProject{
		Name: "mirrored", Image: "sandbox:1", OriginURL: new("https://example.com/a.git"),
		OriginSettings: model.OriginSettings{DefaultBranch: new("main")},
	})
	require.NoError(t, err)
	store := &mirrorStore{heads: map[string]string{}, holdUntil: make(chan struct{}), holding: make(chan struct{})}
	publisher, err := service.NewMirrorPublisher(&service.MirrorPublisherOptions{
		Repositories: store, Fence: fence{generation: created.OriginGeneration}, Locks: locks,
		Consolidations: &consolidationRequests{}, RepositoryMaximumBytes: 1 << 30,
	})
	require.NoError(t, err)
	listed := map[string]string{"main": "a"}
	publication := publication(service.MirrorStepProtected, listed, listed)
	publication.Project, publication.OriginGeneration = created.ID, created.OriginGeneration
	published := make(chan error, 1)
	go func() { _, err := publisher.Publish(t.Context(), publication); published <- err }()
	testapplication.Receive(t, store.holding, testapplication.AwaitDeadline, "the publication waits for its hold")
	time.Sleep(50 * time.Millisecond) //nolint:forbidigo // nothing is to follow the hold, and nothing would say so

	moved, err := projects.Update(ctx, "mirrored", model.ProjectChange{DefaultBranch: new("trunk")})
	require.NoError(t, err)
	require.Greater(t, moved.OriginGeneration, created.OriginGeneration)
	close(store.holdUntil)

	require.ErrorIs(t, testapplication.Receive(t, published, testapplication.AwaitDeadline, "published"), model.ErrMirrorGenerationMoved, "B111: the former selection publishes nothing")
	require.Empty(t, store.transactions)
}

// originFixture is a project with an https origin and the service that changes it, with the
// options the test sets.
type originFixture struct {
	projects     *service.ProjectService
	repositories *testapplication.Repositories
	locks        *service.ProjectLocks
	pool         *pgxpool.Pool
	ctx          context.Context //nolint:containedctx // the admin's, for the test's calls
	created      *model.Project
}

func newOriginFixture(t *testing.T, mirror interface {
	ResetMirror(ctx context.Context, project uuid.UUID, urlGeneration int64) error
}, configure func(options *service.ProjectServiceOptions),
) originFixture {
	t.Helper()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	fixture := originFixture{locks: service.NewProjectLocks(), pool: pool, repositories: repositories}
	if resets, isFake := mirror.(*mirrorResets); isFake {
		resets.locks = fixture.locks
	}
	options := &service.ProjectServiceOptions{ProjectRepository: repositories.Projects, Mirror: mirror, Locks: fixture.locks, Leadership: alwaysLeading{}}
	if configure != nil {
		configure(options)
	}
	var err error
	fixture.projects, err = service.NewProjectService(options)
	require.NoError(t, err)
	keys, err := service.NewKeyService(&service.KeyServiceOptions{KeyRepository: repositories.Keys})
	require.NoError(t, err)
	fixture.ctx = (&services{keys: keys}).acting(t, model.RoleAdmin)
	fixture.created, err = fixture.projects.Create(fixture.ctx, model.NewProject{
		Name: "mirrored", Image: "sandbox:1", OriginURL: new("https://example.com/a.git"),
		OriginSettings: model.OriginSettings{DefaultBranch: new("main")},
	})
	require.NoError(t, err)
	return fixture
}

// moveOrigin is a change of the URL: it resets the mirror.
var moveOrigin = model.ProjectChange{OriginURL: new("https://example.com/b.git"), DefaultBranch: new("main")}

// lockRow takes the project's row with FOR UPDATE in a transaction of the test's own, which the
// test ends with commit or rollback.
func (f originFixture) lockRow(t *testing.T) pgx.Tx {
	t.Helper()
	holder, err := f.pool.Begin(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { _ = holder.Rollback(context.WithoutCancel(t.Context())) })
	_, err = holder.Exec(t.Context(), "SELECT 1 FROM projects WHERE id = $1 FOR UPDATE", f.created.ID)
	require.NoError(t, err)
	return holder
}

// delayedReset is a mirror's reset that takes its time first, and says whether its context ended.
type delayedReset struct {
	delay  time.Duration
	remote *git.Repositories
	mutex  sync.Mutex
	cut    error
}

func (d *delayedReset) ResetMirror(ctx context.Context, project uuid.UUID, urlGeneration int64) error {
	select {
	case <-time.After(d.delay): //nolint:forbidigo // the time the fake reset takes
	case <-ctx.Done():
		d.mutex.Lock()
		d.cut = ctx.Err()
		d.mutex.Unlock()
		return ctx.Err()
	}
	if d.remote == nil {
		return nil
	}
	return d.remote.ResetMirror(ctx, project, urlGeneration)
}

func (d *delayedReset) cutBy() error {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	return d.cut
}

func TestAChangeOfTheURLResetsTheRealMirrorAndCommits(t *testing.T) {
	t.Parallel()
	remote, err := git.New(&git.Options{Runner: process.Exec{}, Program: "git", DataDirectory: t.TempDir(), MaximumPackBytes: 1 << 20})
	require.NoError(t, err)
	require.NoError(t, remote.Prepare())
	reset := &delayedReset{delay: 100 * time.Millisecond, remote: remote}
	fixture := newOriginFixture(t, reset, nil)
	project := fixture.created
	_, err = remote.MarkMirror(t.Context(), project.ID, project.OriginURLGeneration)
	require.NoError(t, err)
	commit := emptyCommit(t, remote.Path(project.ID))
	require.NoError(t, remote.PublishMirror(t.Context(), project.ID, project.OriginURLGeneration, []git.MirrorRefUpdate{{Branch: "main", New: commit}}))

	moved, err := fixture.projects.Update(fixture.ctx, "mirrored", moveOrigin)

	require.NoError(t, err)
	require.NoError(t, reset.cutBy())
	require.Equal(t, "https://example.com/b.git", *moved.OriginURL)
	heads, err := remote.MirrorHeads(t.Context(), project.ID)
	require.NoError(t, err)
	require.Empty(t, heads)
}

func TestARequestThatEndsDuringTheResetDoesNotCutIt(t *testing.T) {
	t.Parallel()
	reset := &delayedReset{delay: 500 * time.Millisecond}
	fixture := newOriginFixture(t, reset, nil)
	request, cancel := context.WithCancel(fixture.ctx)
	time.AfterFunc(100*time.Millisecond, cancel)

	_, err := fixture.projects.Update(request, "mirrored", moveOrigin)

	require.Error(t, err, "the commit runs on the request's context")
	require.NoError(t, reset.cutBy(), "the reset ran to its end: a ref transaction is never cut by a request")
}

// alwaysLeading is a leadership that never ends.
type alwaysLeading struct{}

func (alwaysLeading) FenceContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return ctx, func() {}
}

// leadingUntil is a leadership that ends when its context does.
type leadingUntil struct{ leading context.Context } //nolint:containedctx // the leading period

func (l leadingUntil) FenceContext(ctx context.Context) (context.Context, context.CancelFunc) {
	fenced, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(l.leading, cancel)
	return fenced, func() { stop(); cancel() }
}

func TestTheEndOfLeadingAndTheResetsBoundEndAReset(t *testing.T) {
	t.Parallel()
	leading, stop := context.WithCancel(t.Context())
	shut := &delayedReset{delay: time.Minute}
	fixture := newOriginFixture(t, shut, func(options *service.ProjectServiceOptions) { options.Leadership = leadingUntil{leading: leading} })
	time.AfterFunc(100*time.Millisecond, stop) // the server stops leading

	_, err := fixture.projects.Update(fixture.ctx, "mirrored", moveOrigin)

	require.Error(t, err)
	require.ErrorIs(t, shut.cutBy(), context.Canceled)
	read, err := fixture.projects.ByName(fixture.ctx, "mirrored")
	require.NoError(t, err)
	require.Equal(t, "https://example.com/a.git", *read.OriginURL, "a reset cut leaves the change uncommitted")

	bounded := &delayedReset{delay: time.Minute}
	other := newOriginFixture(t, bounded, func(options *service.ProjectServiceOptions) { options.MirrorResetBound = 100 * time.Millisecond })
	_, err = other.projects.Update(other.ctx, "mirrored", moveOrigin)
	require.Error(t, err)
	require.ErrorIs(t, bounded.cutBy(), context.DeadlineExceeded)
}

func TestAPublicationWhoseNoteTurnsUnknownDuringItsReadIsRefused(t *testing.T) {
	locks := service.NewProjectLocks()
	project := uuid.New()
	locks.Unknown(project) // the publication reads with a lock
	store := &mirrorStore{heads: map[string]string{}}
	publisher, err := service.NewMirrorPublisher(&service.MirrorPublisherOptions{
		Repositories: store, Locks: locks, Consolidations: &consolidationRequests{}, RepositoryMaximumBytes: 1 << 30,
		Fence: fence{generation: 3, reading: func(bool) { locks.Unknown(project) }}, // another change's answer is lost during the read
	})
	require.NoError(t, err)
	listed := map[string]string{"main": "a"}
	publication := publication(service.MirrorStepProtected, listed, listed)
	publication.Project = project

	_, err = publisher.Publish(t.Context(), publication)

	require.ErrorIs(t, err, model.ErrMirrorGenerationMoved, "the note was observed before the read: the read may predate the commit")
	require.Empty(t, store.transactions)
}

// newFencedPublisher is a publisher whose fence is the project's row in PostgreSQL.
func newFencedPublisher(t *testing.T, fixture originFixture, store *mirrorStore) *service.MirrorPublisher {
	t.Helper()
	publisher, err := service.NewMirrorPublisher(&service.MirrorPublisherOptions{
		Repositories: store, Fence: fixture.repositories.Projects, Locks: fixture.locks, Consolidations: &consolidationRequests{}, RepositoryMaximumBytes: 1 << 30,
	})
	require.NoError(t, err)
	return publisher
}

func (f originFixture) publication(generation int64) service.MirrorPublication {
	listed := map[string]string{"main": "a"}
	publication := publication(service.MirrorStepProtected, listed, listed)
	publication.Project, publication.OriginGeneration = f.created.ID, generation
	return publication
}

func TestAChangeTheEnginesTransactionRollsBackLeavesPublicationsWorking(t *testing.T) {
	t.Parallel()
	fixture := newOriginFixture(t, &mirrorResets{}, nil)
	engine, err := fixture.pool.Begin(t.Context())
	require.NoError(t, err)
	inEngine := livewire.WithTransaction(fixture.ctx, engine) // a batch whose later call fails, say

	changed, err := fixture.projects.Update(inEngine, "mirrored", model.ProjectChange{DefaultBranch: new("trunk")})
	require.NoError(t, err)
	require.Greater(t, changed.OriginGeneration, fixture.created.OriginGeneration)
	require.NoError(t, engine.Rollback(t.Context()))

	store := &mirrorStore{heads: map[string]string{}}
	_, err = newFencedPublisher(t, fixture, store).Publish(t.Context(), fixture.publication(fixture.created.OriginGeneration))
	require.NoError(t, err, "the row kept its generation: a fetch of it publishes")
	require.NotEmpty(t, store.transactions)
}

func TestAChangeTheEnginesTransactionCommitsMovesTheGeneration(t *testing.T) {
	t.Parallel()
	fixture := newOriginFixture(t, &mirrorResets{}, nil)
	engine, err := fixture.pool.Begin(t.Context())
	require.NoError(t, err)
	inEngine := livewire.WithTransaction(fixture.ctx, engine)

	changed, err := fixture.projects.Update(inEngine, "mirrored", model.ProjectChange{DefaultBranch: new("trunk")})
	require.NoError(t, err)
	require.NoError(t, engine.Commit(t.Context()))

	_, err = newFencedPublisher(t, fixture, &mirrorStore{heads: map[string]string{}}).Publish(t.Context(), fixture.publication(fixture.created.OriginGeneration))
	require.ErrorIs(t, err, model.ErrMirrorGenerationMoved, "a fetch of the former generation")
	store := &mirrorStore{heads: map[string]string{}}
	_, err = newFencedPublisher(t, fixture, store).Publish(t.Context(), fixture.publication(changed.OriginGeneration))
	require.NoError(t, err, "a fetch of the committed generation publishes")
	require.NotEmpty(t, store.transactions)
}

func TestAPublicationReadsTheRowWithALockWhileAnOutcomeIsUnknown(t *testing.T) {
	t.Parallel()
	fixture := newOriginFixture(t, &mirrorResets{}, nil)
	fixture.locks.Unknown(fixture.created.ID)
	holder := fixture.lockRow(t) // a change in flight that commits a new generation
	_, err := holder.Exec(t.Context(), "UPDATE projects SET origin_generation = origin_generation + 1 WHERE id = $1", fixture.created.ID)
	require.NoError(t, err)
	committed := make(chan error, 1)
	time.AfterFunc(300*time.Millisecond, func() { committed <- holder.Commit(context.WithoutCancel(t.Context())) })

	_, err = newFencedPublisher(t, fixture, &mirrorStore{heads: map[string]string{}}).Publish(t.Context(), fixture.publication(fixture.created.OriginGeneration))

	require.NoError(t, testapplication.Receive(t, committed, testapplication.AwaitDeadline, "committed"))
	require.ErrorIs(t, err, model.ErrMirrorGenerationMoved, "the fence waited for the change's commit: a plain read would have answered the row before it")
}

func TestAMirrorWithoutTheLeadershipIsRefused(t *testing.T) {
	t.Parallel()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	_, err := service.NewProjectService(&service.ProjectServiceOptions{
		ProjectRepository: repositories.Projects, Mirror: &mirrorResets{}, Locks: service.NewProjectLocks(),
	})
	require.Error(t, err, "a reset needs the leadership to end with")
}

func TestAPublicationsLockingReadSettlesAnUnknownOutcomeAndPublishes(t *testing.T) {
	t.Parallel()
	fixture := newOriginFixture(t, &mirrorResets{}, nil)
	fixture.locks.Unknown(fixture.created.ID) // a change whose answer was lost; its commit rolled back
	store := &mirrorStore{heads: map[string]string{}}
	generation := fixture.created.OriginGeneration

	_, err := newFencedPublisher(t, fixture, store).Publish(t.Context(), fixture.publication(generation))

	require.NoError(t, err, "its own locking read found the row as the change left it")
	require.NotEmpty(t, store.transactions)
	require.NoError(t, fixture.locks.CheckGeneration(fixture.created.ID, observed(fixture.locks, fixture.created.ID, generation, false), generation),
		"and noted it: a plain read now agrees")
}

func TestARowWhoseGenerationsMovedMeanwhileIsNotSaved(t *testing.T) {
	t.Parallel()
	mirror := &mirrorResets{}
	fixture := newOriginFixture(t, mirror, nil)
	mirror.during = func() { // a writer outside the service, which no lock orders
		_, err := fixture.pool.Exec(t.Context(), "UPDATE projects SET origin_generation = origin_generation + 5 WHERE id = $1", fixture.created.ID)
		require.NoError(t, err)
	}

	_, err := fixture.projects.Update(fixture.ctx, "mirrored", moveOrigin)

	require.Error(t, err, "the change was planned on generations the row no longer has")
	read, err := fixture.projects.ByName(fixture.ctx, "mirrored")
	require.NoError(t, err)
	require.Equal(t, "https://example.com/a.git", *read.OriginURL)
}

// fetchRecorder records the projects a fetch was asked for.
type fetchRecorder struct {
	mutex       sync.Mutex
	requested   []uuid.UUID
	unavailable error
}

func (r *fetchRecorder) Mirrors() error { return r.unavailable }

func (r *fetchRecorder) Request(project uuid.UUID) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.requested = append(r.requested, project)
}

func TestFetchOriginAsksForAFetchOfAMirroredProject(t *testing.T) {
	t.Parallel()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	fetches := &fetchRecorder{}
	projects, err := service.NewProjectService(&service.ProjectServiceOptions{ProjectRepository: repositories.Projects, Fetches: fetches})
	require.NoError(t, err)
	keys, err := service.NewKeyService(&service.KeyServiceOptions{KeyRepository: repositories.Keys})
	require.NoError(t, err)
	ctx := (&services{keys: keys}).acting(t, model.RoleAdmin)
	created, err := projects.Create(ctx, model.NewProject{
		Name: "mirrored", Image: "sandbox:1", OriginURL: new("https://example.com/a.git"),
		OriginSettings: model.OriginSettings{DefaultBranch: new("main")},
	})
	require.NoError(t, err)
	_, err = projects.Create(ctx, model.NewProject{Name: "pushed", Image: "sandbox:1"})
	require.NoError(t, err)
	require.Empty(t, fetches.requested, "a creation reaches the origins through the change feed, after its commit")

	_, err = projects.FetchOrigin(ctx, "mirrored")
	require.NoError(t, err)
	require.Equal(t, []uuid.UUID{created.ID}, fetches.requested)
	_, err = projects.FetchOrigin(ctx, "pushed")
	require.ErrorIs(t, err, model.ErrInvalid)
	_, err = projects.FetchOrigin(ctx, "missing")
	require.ErrorIs(t, err, model.ErrNotFound)
	fetches.unavailable = model.ErrMirrorUnavailable
	_, err = projects.FetchOrigin(ctx, "mirrored")
	require.ErrorIs(t, err, model.ErrConflict, "a server that cannot mirror accepts no fetch")
	require.Len(t, fetches.requested, 1)
}

func TestTheRowIsNotLockedAcrossTheReset(t *testing.T) {
	t.Parallel()
	mirror := &mirrorResets{}
	fixture := newOriginFixture(t, mirror, nil)
	engine, err := fixture.pool.Begin(t.Context())
	require.NoError(t, err)
	defer func() { _ = engine.Rollback(context.WithoutCancel(t.Context())) }()
	var duringReset error
	mirror.during = func() { // a run request of the project reads its row with a share lock
		_, duringReset = fixture.pool.Exec(t.Context(), "SELECT 1 FROM projects WHERE id = $1 FOR SHARE NOWAIT", fixture.created.ID)
	}

	_, err = fixture.projects.Update(livewire.WithTransaction(fixture.ctx, engine), "mirrored", moveOrigin)

	require.NoError(t, err)
	require.NoError(t, duringReset, "the change locks its row only after the reset")
}

func TestAPublicationThatReadBeforeAnEngineCommittedChangeIsRefused(t *testing.T) {
	t.Parallel()
	fixture := newOriginFixture(t, &mirrorResets{}, nil)
	store := &mirrorStore{heads: map[string]string{}, holdUntil: make(chan struct{}), holding: make(chan struct{})}
	published := make(chan error, 1)
	go func() { // it reads the row before the change, then waits for its hold
		_, err := newFencedPublisher(t, fixture, store).Publish(t.Context(), fixture.publication(fixture.created.OriginGeneration))
		published <- err
	}()
	testapplication.Receive(t, store.holding, testapplication.AwaitDeadline, "the publication waits for its hold")
	time.Sleep(100 * time.Millisecond) //nolint:forbidigo // as above
	engine, err := fixture.pool.Begin(t.Context())
	require.NoError(t, err)

	_, err = fixture.projects.Update(livewire.WithTransaction(fixture.ctx, engine), "mirrored", model.ProjectChange{DefaultBranch: new("trunk")})
	require.NoError(t, err)
	require.NoError(t, engine.Commit(t.Context()))
	close(store.holdUntil)

	require.ErrorIs(t, testapplication.Receive(t, published, testapplication.AwaitDeadline, "published"), model.ErrMirrorGenerationMoved, "its read came before the change: the note of unknown refuses it")
	require.Empty(t, store.transactions)
}

func TestAnUnchangedStepSettlesAnUnknownOutcome(t *testing.T) {
	t.Parallel()
	fixture := newOriginFixture(t, &mirrorResets{}, nil)
	fixture.locks.Unknown(fixture.created.ID)
	generation := fixture.created.OriginGeneration
	publication := fixture.publication(generation)
	publication.Fetched.Pack, publication.Listed, publication.Fetched.Heads = "", map[string]string{"main": "a"}, map[string]string{"main": "a"}
	store := &mirrorStore{heads: map[string]string{"main": "a"}}

	published, err := newFencedPublisher(t, fixture, store).Publish(t.Context(), publication)

	require.NoError(t, err)
	require.Empty(t, store.transactions, "nothing to publish")
	require.False(t, published.Imported)
	_, unknown := fixture.locks.Observe(fixture.created.ID)
	require.False(t, unknown, "its locking read settled the note: the next poll reads plainly")
}

func TestAChangeOfTheURLRequestsAFetchWhateverItsCommit(t *testing.T) {
	t.Parallel()
	fetches := &fetchRecorder{}
	fixture := newOriginFixture(t, &mirrorResets{}, func(options *service.ProjectServiceOptions) { options.Fetches = fetches })
	engine, err := fixture.pool.Begin(t.Context())
	require.NoError(t, err)

	_, err = fixture.projects.Update(livewire.WithTransaction(fixture.ctx, engine), "mirrored", moveOrigin)
	require.NoError(t, err)
	require.NoError(t, engine.Rollback(t.Context()), "a batch's later call failed, say")

	require.Equal(t, []uuid.UUID{fixture.created.ID}, fetches.requested, "the reset emptied the mirror: B110's fetch request")
	_, err = fixture.projects.Update(fixture.ctx, "mirrored", model.ProjectChange{DefaultBranch: new("trunk")})
	require.NoError(t, err)
	require.Len(t, fetches.requested, 1, "a change without a reset reaches the origins through the change feed")
}

func TestAChangeOfTheURLWhoseResetFailedRequestsAFetchToo(t *testing.T) {
	t.Parallel()
	fetches := &fetchRecorder{}
	fixture := newOriginFixture(t, &mirrorResets{fail: errors.New("update-ref: interrupted")}, func(options *service.ProjectServiceOptions) { options.Fetches = fetches })

	_, err := fixture.projects.Update(fixture.ctx, "mirrored", moveOrigin)

	require.Error(t, err)
	require.Equal(t, []uuid.UUID{fixture.created.ID}, fetches.requested, "a failed reset may have emptied part of the mirror")
}

func TestAPublicationsLockingReadEndsWithTheFetchsContext(t *testing.T) {
	t.Parallel()
	fixture := newOriginFixture(t, &mirrorResets{}, nil)
	fixture.locks.Unknown(fixture.created.ID)
	fixture.lockRow(t) // a transaction that holds the row past the fetch's budget
	fetching, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()

	began := time.Now()
	_, err := newFencedPublisher(t, fixture, &mirrorStore{heads: map[string]string{}}).Publish(fetching, fixture.publication(fixture.created.OriginGeneration))

	require.Error(t, err)
	require.Less(t, time.Since(began), 5*time.Second, "the read ends with the fetch's bound (the origin service's budget), not the row's holder")
}

func TestABatchHoldingTheRowAndAChangeHoldingTheLockEndWithinTheBound(t *testing.T) {
	t.Parallel()
	fixture := newOriginFixture(t, &mirrorResets{}, func(options *service.ProjectServiceOptions) { options.RowLockTimeout = time.Second })
	batch, err := fixture.pool.Begin(t.Context())
	require.NoError(t, err)
	defer func() { _ = batch.Rollback(context.WithoutCancel(t.Context())) }()
	inBatch := livewire.WithTransaction(fixture.ctx, batch)
	_, err = fixture.projects.Update(inBatch, "mirrored", model.ProjectChange{Image: new("sandbox:2")}) // its first call holds the row
	require.NoError(t, err)
	other := make(chan error, 1)
	began := time.Now()
	go func() { // another change of the origin takes the project's lock and waits for the row
		_, err := fixture.projects.Update(fixture.ctx, "mirrored", model.ProjectChange{DefaultBranch: new("trunk")})
		other <- err
	}()
	require.Eventually(t, func() bool { return fixture.locks.Held(fixture.created.ID) }, testapplication.AwaitDeadline, time.Millisecond,
		"the other change holds the project's lock")
	time.Sleep(100 * time.Millisecond) //nolint:forbidigo // room for it to wait for the row, which its lock does not say
	require.Empty(t, other, "and still waits for the row")

	_, err = fixture.projects.Update(inBatch, "mirrored", model.ProjectChange{ProtectedBranches: []string{"main", "release/*"}}) // its second call asks for the lock

	require.NoError(t, err, "the other change gave the lock back at its bound")
	require.ErrorIs(t, testapplication.Receive(t, other, testapplication.AwaitDeadline, "other"), model.ErrConflict, "the project is busy, try again (409)")
	require.Less(t, time.Since(began), 3*time.Second, "nothing waits past the bound")
	require.NoError(t, batch.Commit(t.Context()))
}

func TestAWaitForTheProjectsLockEndsWithTheRequest(t *testing.T) {
	t.Parallel()
	locks := service.NewProjectLocks()
	project := uuid.New()
	unlock := mustLock(locks, project)
	defer unlock()
	request, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()

	_, err := locks.Lock(request, project)

	require.ErrorIs(t, err, context.DeadlineExceeded)
}

// trustDrops records the trust index's drops, and whether each came under the project's lock.
type trustDrops struct {
	locks    *service.ProjectLocks
	mutex    sync.Mutex
	dropped  []bool // whether the lock was held at the drop
	rebuilds int
}

func (d *trustDrops) Drop(project uuid.UUID) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	unlock, err := d.locks.Lock(ctx, project)
	if err == nil {
		unlock()
	}
	d.mutex.Lock()
	defer d.mutex.Unlock()
	d.dropped = append(d.dropped, err != nil)
}

func (d *trustDrops) Rebuild(uuid.UUID) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	d.rebuilds++
}

func TestAChangeOfTheOriginGenerationDropsTheTrustIndexInItsLockedStep(t *testing.T) {
	t.Parallel()
	drops := &trustDrops{}
	fixture := newOriginFixture(t, &mirrorResets{}, func(options *service.ProjectServiceOptions) { options.Trust = drops })
	drops.locks = fixture.locks

	_, err := fixture.projects.Update(fixture.ctx, "mirrored", model.ProjectChange{Image: new("sandbox:2")})
	require.NoError(t, err)
	require.Empty(t, drops.dropped, "a change that leaves the origin generation keeps the index")

	_, err = fixture.projects.Update(fixture.ctx, "mirrored", model.ProjectChange{ProtectedBranches: []string{"main", "release/*"}})
	require.NoError(t, err)
	require.Equal(t, []bool{true}, drops.dropped, "dropped once, under the project's lock")
	require.Equal(t, 1, drops.rebuilds, "and built again after the change")
}
