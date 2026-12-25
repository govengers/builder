package service_test

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/process"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
)

// mirrorStore is a project's repository as the publisher sees it, recording what happens in
// which order.
type mirrorStore struct {
	mutex        sync.Mutex
	heads        map[string]string
	bytes        int64
	packs        int
	rewrites     map[string]bool // old+new pairs that are not forward
	walked       []string        // the branches' old heads the first-parent test was asked about
	transactions [][]git.MirrorRefUpdate
	events       []string
	imported     bool
	dropped      bool    // the pack is a refetch's whose every object the repository holds
	failPublish  []error // per transaction, in order
	holdUntil    chan struct{}
	importing    chan struct{} // closed at the import, when set
}

func (s *mirrorStore) record(event string) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.events = append(s.events, event)
}

// recorded answers the events so far.
func (s *mirrorStore) recorded() []string {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return slices.Clone(s.events)
}

func (s *mirrorStore) Hold(ctx context.Context, _ uuid.UUID, _ model.HoldKind) (context.Context, func(), error) {
	if s.holdUntil != nil {
		select {
		case <-s.holdUntil:
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		}
	}
	s.record("hold")
	return ctx, func() { s.record("release") }, nil
}

func (s *mirrorStore) MirrorHeads(context.Context, uuid.UUID) (map[string]string, error) {
	return s.heads, nil
}

func (s *mirrorStore) PublishMirror(_ context.Context, _ uuid.UUID, _ int64, updates []git.MirrorRefUpdate) error {
	if len(updates) == 0 {
		return nil
	}
	if len(s.failPublish) > 0 {
		failure := s.failPublish[0]
		s.failPublish = s.failPublish[1:]
		if failure != nil {
			return failure
		}
	}
	s.record("transaction")
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.transactions = append(s.transactions, updates)
	return nil
}

func (s *mirrorStore) MirrorPackNeeded(_ context.Context, _ uuid.UUID, fetched *git.MirrorFetched) (bool, error) {
	return fetched.Pack != "" && !s.dropped, nil
}

func (s *mirrorStore) ImportMirror(uuid.UUID, *git.MirrorFetched) error {
	s.record("import")
	s.imported = true
	if s.importing != nil {
		close(s.importing)
	}
	return nil
}

func (s *mirrorStore) RepositoryBytes(uuid.UUID) (int64, error) { return s.bytes, nil }

func (s *mirrorStore) MarkMirror(context.Context, uuid.UUID, int64) (bool, error) {
	s.record("mark")
	return false, nil
}

func (s *mirrorStore) ResetMirror(context.Context, uuid.UUID, int64) error {
	s.record("reset")
	return nil
}

func (s *mirrorStore) PackCount(uuid.UUID) (int, error) { return s.packs, nil }

func (s *mirrorStore) FirstParentForward(_ context.Context, _, old, new string, _ model.FetchLimits) (bool, error) {
	s.walked = append(s.walked, old)
	return !s.rewrites[old+new], nil
}

type fence struct {
	generation int64
	reading    func(settled bool) // runs inside a read, when set
}

func (f fence) OriginGeneration(context.Context, uuid.UUID) (int64, error) {
	if f.reading != nil {
		f.reading(false)
	}
	return f.generation, nil
}

func (f fence) SettledOriginGeneration(context.Context, uuid.UUID) (int64, error) {
	if f.reading != nil {
		f.reading(true)
	}
	return f.generation, nil
}

type withdrawals struct {
	store    *mirrorStore
	branches []string
	from     map[string]string // the head each branch was withdrawn from
}

func (w *withdrawals) Withdraw(_ uuid.UUID, heads map[string]string) {
	w.store.record("withdraw")
	if w.from == nil {
		w.from = map[string]string{}
	}
	for branch, head := range heads {
		w.branches = append(w.branches, branch)
		w.from[branch] = head
	}
}

type consolidationRequests struct {
	requested []uuid.UUID
	fail      error
}

func (c *consolidationRequests) RequestConsolidation(_ context.Context, project uuid.UUID) error {
	c.requested = append(c.requested, project)
	return c.fail
}

func newPublisher(t *testing.T, store publishingStore, generation int64, trust service.TrustWithdrawal) *service.MirrorPublisher {
	t.Helper()
	return newPublisherWith(t, store, generation, trust, &consolidationRequests{})
}

func newPublisherWith(t *testing.T, store publishingStore, generation int64, trust service.TrustWithdrawal, consolidations service.Consolidations) *service.MirrorPublisher {
	t.Helper()
	publisher, err := service.NewMirrorPublisher(&service.MirrorPublisherOptions{
		Repositories: store, Fence: fence{generation: generation}, Trust: trust, Locks: service.NewProjectLocks(),
		Consolidations: consolidations, RepositoryMaximumBytes: 1 << 30,
	})
	require.NoError(t, err)
	return publisher
}

// newLockingPublisher shares the test's project locks.
func newLockingPublisher(t *testing.T, store publishingStore, locks *service.ProjectLocks) *service.MirrorPublisher {
	t.Helper()
	publisher, err := service.NewMirrorPublisher(&service.MirrorPublisherOptions{
		Repositories: store, Fence: fence{generation: 3}, Locks: locks, Consolidations: &consolidationRequests{}, RepositoryMaximumBytes: 1 << 30,
	})
	require.NoError(t, err)
	return publisher
}

// publishingStore is what a MirrorPublisher takes as its Repositories.
type publishingStore interface {
	Hold(ctx context.Context, project uuid.UUID, kind model.HoldKind) (context.Context, func(), error)
	MirrorHeads(ctx context.Context, project uuid.UUID) (map[string]string, error)
	PublishMirror(ctx context.Context, project uuid.UUID, urlGeneration int64, updates []git.MirrorRefUpdate) error
	MirrorPackNeeded(ctx context.Context, project uuid.UUID, fetched *git.MirrorFetched) (bool, error)
	ImportMirror(project uuid.UUID, fetched *git.MirrorFetched) error
	RepositoryBytes(project uuid.UUID) (int64, error)
	PackCount(project uuid.UUID) (int, error)
	FirstParentForward(ctx context.Context, directory, old, new string, limits model.FetchLimits) (bool, error)
	ResetMirror(ctx context.Context, project uuid.UUID, urlGeneration int64) error
	MarkMirror(ctx context.Context, project uuid.UUID, urlGeneration int64) (bool, error)
}

func publication(step service.MirrorStep, listed map[string]string, fetched map[string]string) service.MirrorPublication {
	result := service.MirrorPublication{
		Project: uuid.New(), Step: step, Selection: selection, OriginGeneration: 3, URLGeneration: 1,
		Listed: listed, Limits: model.NewFetchLimits(64),
	}
	if fetched != nil {
		result.Fetched = &git.MirrorFetched{Directory: "/scratch", Pack: "/scratch/objects/pack/p.pack", PackBytes: 100, Heads: fetched}
	}
	return result
}

func TestAStepPublishesRemovalsAndRewritesFirstAndCreationsAndForwardMovesSecond(t *testing.T) {
	store := &mirrorStore{
		heads:    map[string]string{"main": "a", "release/1": "b", "release/2": "c", "feature": "d"},
		rewrites: map[string]bool{"bb2": true},
	}
	trust := &withdrawals{store: store}
	listed := map[string]string{"main": "a2", "release/1": "b2", "release/3": "e"}

	published, err := newPublisher(t, store, 3, trust).Publish(t.Context(), publication(service.MirrorStepProtected, listed, listed))

	require.NoError(t, err)
	require.Equal(t, []git.MirrorRefUpdate{
		{Branch: "release/2", Old: "c"},
		{Branch: "release/1", Old: "b", New: "b2"},
	}, store.transactions[0], "a deleted protected branch and a rewrite; feature belongs to the other step")
	require.Equal(t, []git.MirrorRefUpdate{
		{Branch: "main", Old: "a", New: "a2"},
		{Branch: "release/3", New: "e"},
	}, store.transactions[1])
	require.Equal(t, []string{"hold", "import", "withdraw", "transaction", "transaction", "release"}, store.events,
		"the hold covers the import and both transactions; trust goes before the refs move")
	require.ElementsMatch(t, []string{"release/2", "release/1"}, trust.branches)
	require.Equal(t, map[string]string{"release/2": "c", "release/1": "b"}, trust.from, "each with the head it is moved from")
	require.Equal(t, []string{"release/2"}, published.Deleted)
	require.Equal(t, []string{"release/1"}, published.Rewritten)
	require.Equal(t, []string{"release/3"}, published.Created)
	require.Equal(t, []string{"main"}, published.Moved)
}

func TestAMirrorRefInTheWayOfANewNameIsDeletedInTheFirstTransaction(t *testing.T) {
	store := &mirrorStore{heads: map[string]string{"main": "a", "release": "b"}}
	listed := map[string]string{"main": "a", "release/1.0": "c"}

	_, err := newPublisher(t, store, 3, nil).Publish(t.Context(), publication(service.MirrorStepProtected, listed, listed))

	require.NoError(t, err)
	require.Equal(t, []git.MirrorRefUpdate{{Branch: "release", Old: "b"}}, store.transactions[0],
		"the unprotected release belongs to the other step, but the origin cannot hold it beside release/1.0")
	require.Equal(t, []git.MirrorRefUpdate{{Branch: "release/1.0", New: "c"}}, store.transactions[1])
}

func TestTheListingsDeletionsArePublishedWithoutAFetch(t *testing.T) {
	store := &mirrorStore{heads: map[string]string{"main": "a", "production": "p", "feature": "f"}}

	published, err := newPublisher(t, store, 3, nil).PublishDeletions(t.Context(),
		publication(service.MirrorStepProtected, map[string]string{"production": "p"}, nil))

	require.NoError(t, err)
	require.Equal(t, [][]git.MirrorRefUpdate{{{Branch: "main", Old: "a"}}}, store.transactions,
		"the default branch renamed on the origin leaves the mirror; the other step's feature stays")
	require.False(t, store.imported)
	require.Equal(t, []string{"main"}, published.Deleted)
}

func TestAFetchOfAnotherOriginGenerationPublishesNothing(t *testing.T) {
	store := &mirrorStore{heads: map[string]string{}}
	listed := map[string]string{"main": "a"}

	_, err := newPublisher(t, store, 4, nil).Publish(t.Context(), publication(service.MirrorStepProtected, listed, listed))

	require.ErrorIs(t, err, model.ErrMirrorGenerationMoved)
	require.Empty(t, store.events)
}

func TestAPublicationAfterTheLeadersEndPublishesNothing(t *testing.T) {
	store := &mirrorStore{heads: map[string]string{}}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	_, err := newPublisher(t, store, 3, nil).Publish(ctx, publication(service.MirrorStepProtected, map[string]string{}, map[string]string{}))

	require.ErrorIs(t, err, context.Canceled)
	require.Empty(t, store.events)
}

func TestTheOtherStepLeavesThePackLimitFreeForTheProtectedOne(t *testing.T) {
	// The pack fits the bound by one byte: only the reserve refuses it.
	store := &mirrorStore{heads: map[string]string{}, bytes: 1<<30 - 100 - 1}
	listed := map[string]string{"feature": "f"}

	_, err := newPublisher(t, store, 3, nil).Publish(t.Context(), publication(service.MirrorStepOther, listed, listed))

	var bounded *model.FetchBoundedError
	require.ErrorAs(t, err, &bounded)
	require.Equal(t, model.LimitRepository, bounded.Limit)
	require.False(t, store.imported)

	protected := map[string]string{"main": "a"}
	_, err = newPublisher(t, store, 3, nil).Publish(t.Context(), publication(service.MirrorStepProtected, protected, protected))
	require.NoError(t, err, "the reserve is the protected step's")
	require.True(t, store.imported)
}

func TestARefetchsPackThatWillBeDroppedIsNeverRefusedForItsSize(t *testing.T) {
	store := &mirrorStore{heads: map[string]string{}, bytes: 1 << 30, dropped: true}
	listed := map[string]string{"main": "a"}

	published, err := newPublisher(t, store, 3, nil).Publish(t.Context(), publication(service.MirrorStepProtected, listed, listed))

	require.NoError(t, err, "the drop is decided before the room is checked")
	require.False(t, published.Imported)
	require.Equal(t, []string{"main"}, published.Created)
}

func TestAnImportAsksForAConsolidationPastThirtyTwoPacks(t *testing.T) {
	for packs, asked := range map[int]bool{32: false, 33: true} {
		store := &mirrorStore{heads: map[string]string{}, packs: packs}
		consolidations := &consolidationRequests{}
		listed := map[string]string{"main": "a"}
		publication := publication(service.MirrorStepProtected, listed, listed)

		_, err := newPublisherWith(t, store, 3, nil, consolidations).Publish(t.Context(), publication)

		require.NoError(t, err)
		require.Equal(t, asked, len(consolidations.requested) == 1, "%d packs", packs)
	}
}

func TestAPublicationWaitsForTheHoldAndEndsWithItsContext(t *testing.T) {
	store := &mirrorStore{heads: map[string]string{}, holdUntil: make(chan struct{})}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	listed := map[string]string{"main": "a"}

	_, err := newPublisher(t, store, 3, nil).Publish(ctx, publication(service.MirrorStepProtected, listed, listed))

	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Empty(t, store.events, "nothing imported or published while a window holds the objects")
}

func TestTheListingsDeletionsNeedNoHoldAndPublishNothingElse(t *testing.T) {
	store := &mirrorStore{heads: map[string]string{"main": "a", "release/gone": "g"}, holdUntil: make(chan struct{})}
	publication := publication(service.MirrorStepProtected, map[string]string{"main": "a", "new": "n"}, map[string]string{"main": "a", "new": "n"})

	published, err := newPublisher(t, store, 3, nil).PublishDeletions(t.Context(), publication)

	require.NoError(t, err, "a deletion names no object: no hold, no wait for a window")
	require.Equal(t, [][]git.MirrorRefUpdate{{{Branch: "release/gone", Old: "g"}}}, store.transactions, "the fetched step is not published")
	require.False(t, store.imported)
	require.Empty(t, published.Created)
}

func TestAFailedSecondTransactionAnswersWhatTheFirstPublished(t *testing.T) {
	store := &mirrorStore{heads: map[string]string{"main": "a", "release/old": "o"}, failPublish: []error{nil, errors.New("ref moved")}}
	listed := map[string]string{"main": "a", "new": "n"}

	published, err := newPublisher(t, store, 3, nil).Publish(t.Context(), publication(service.MirrorStepProtected, listed, listed))

	require.Error(t, err)
	require.Equal(t, []string{"release/old"}, published.Deleted, "the first transaction's removals stand (B111)")
	require.Empty(t, published.Created)
	require.True(t, published.Imported)
}

func TestOnlyAProtectedBranchsMoveIsWalkedAndWithdrawn(t *testing.T) {
	store := &mirrorStore{heads: map[string]string{"feature": "f"}, rewrites: map[string]bool{"ff2": true}}
	trust := &withdrawals{store: store}
	listed := map[string]string{"feature": "f2"}

	_, err := newPublisher(t, store, 3, trust).Publish(t.Context(), publication(service.MirrorStepOther, listed, listed))

	require.NoError(t, err)
	require.Empty(t, store.walked, "an unprotected branch moves with the creations, whatever its history")
	require.Empty(t, trust.branches)
	require.Equal(t, [][]git.MirrorRefUpdate{{{Branch: "feature", Old: "f", New: "f2"}}}, store.transactions)
}

func TestThePublicationTakesTheProjectsLockOnlyInsideItsHold(t *testing.T) {
	locks := service.NewProjectLocks()
	store := &mirrorStore{heads: map[string]string{}, holdUntil: make(chan struct{}), importing: make(chan struct{})}
	listed := map[string]string{"main": "a"}
	publication := publication(service.MirrorStepProtected, listed, listed)
	publisher := newLockingPublisher(t, store, locks)
	done := make(chan error, 1)
	go func() { _, err := publisher.Publish(t.Context(), publication); done <- err }()

	time.Sleep(50 * time.Millisecond) //nolint:forbidigo // room for the publication to reach its wait; a later one passes too
	free := make(chan struct{})
	go func() { mustLock(locks, publication.Project)(); close(free) }()
	select {
	case <-free:
	case <-time.After(10 * time.Second):
		t.Fatal("the publication holds the project's lock while it waits for its hold")
	}

	unlock := mustLock(locks, publication.Project)
	close(store.holdUntil)
	testapplication.Receive(t, store.importing, testapplication.AwaitDeadline, "store.importing")
	time.Sleep(50 * time.Millisecond) //nolint:forbidigo // room for the publication to reach its wait; a later one passes too
	require.Equal(t, []string{"hold", "import"}, store.recorded(), "the refs wait for the project's lock")
	unlock()
	require.NoError(t, testapplication.Receive(t, done, testapplication.AwaitDeadline, "done"))
	require.Equal(t, []string{"hold", "import", "transaction", "release"}, store.recorded())
}

func TestAPublicationWhoseLeaderEndedWhileItWaitedForTheLockPublishesNothing(t *testing.T) {
	locks := service.NewProjectLocks()
	store := &mirrorStore{heads: map[string]string{"release/old": "o"}}
	publication := publication(service.MirrorStepProtected, map[string]string{}, nil)
	ctx, cancel := context.WithCancel(t.Context())
	unlock := mustLock(locks, publication.Project)
	done := make(chan error, 1)
	go func() {
		_, err := newLockingPublisher(t, store, locks).PublishDeletions(ctx, publication)
		done <- err
	}()

	time.Sleep(50 * time.Millisecond) //nolint:forbidigo // room for the publication to reach its wait; a later one passes too
	cancel()
	unlock()

	require.ErrorIs(t, testapplication.Receive(t, done, testapplication.AwaitDeadline, "done"), context.Canceled)
	require.Empty(t, store.recorded())
}

func TestAnUnprotectedBranchsDeletionWithdrawsNoTrust(t *testing.T) {
	store := &mirrorStore{heads: map[string]string{"main": "a", "feature": "f"}}
	trust := &withdrawals{store: store}

	published, err := newPublisher(t, store, 3, trust).PublishDeletions(t.Context(), publication(service.MirrorStepOther, map[string]string{}, nil))

	require.NoError(t, err)
	require.Equal(t, []string{"feature"}, published.Deleted)
	require.Empty(t, trust.branches, "only a protected branch's trust is withdrawn (B114)")
}

func TestAFailedConsolidationRequestLeavesThePublicationStanding(t *testing.T) {
	store := &mirrorStore{heads: map[string]string{}, packs: 40}
	consolidations := &consolidationRequests{fail: errors.New("the queue is down")}
	listed := map[string]string{"main": "a"}

	published, err := newPublisherWith(t, store, 3, nil, consolidations).Publish(t.Context(), publication(service.MirrorStepProtected, listed, listed))

	require.NoError(t, err)
	require.Equal(t, []string{"main"}, published.Created)
	require.ErrorIs(t, published.ConsolidationFailure, consolidations.fail)
	require.Equal(t, "release", store.recorded()[len(store.recorded())-1], "the request comes after the hold")
}

func TestAnUnchangedStepTakesNoHold(t *testing.T) {
	store := &mirrorStore{heads: map[string]string{"main": "a"}, holdUntil: make(chan struct{})}
	listed := map[string]string{"main": "a"}
	publication := publication(service.MirrorStepProtected, listed, listed)
	publication.Fetched.Pack = ""

	published, err := newPublisher(t, store, 3, nil).Publish(t.Context(), publication)

	require.NoError(t, err, "a running window is not waited for to change nothing")
	require.Empty(t, store.recorded())
	require.False(t, published.Imported)
}

func TestProjectLocksSerialiseAProjectOnly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		locks := service.NewProjectLocks()
		project, other := uuid.New(), uuid.New()
		unlock := mustLock(locks, project)
		mustLock(locks, other)() // another project's lock is free

		taken := make(chan struct{})
		go func() { mustLock(locks, project)(); close(taken) }()
		select {
		case <-taken:
			t.Fatal("the project's lock was taken twice")
		case <-time.After(time.Hour): // the bubble's: it passes once the second taker waits
		}
		unlock()
		testapplication.Receive(t, taken, testapplication.AwaitDeadline, "taken")
	})
}

func TestAFailedFirstTransactionKeepsTheWithdrawal(t *testing.T) {
	store := &mirrorStore{heads: map[string]string{"main": "a"}, failPublish: []error{errors.New("ref moved")}}
	trust := &withdrawals{store: store}

	_, err := newPublisher(t, store, 3, trust).PublishDeletions(t.Context(), publication(service.MirrorStepProtected, map[string]string{}, nil))

	require.Error(t, err)
	require.Equal(t, []string{"main"}, trust.branches, "a failed publication keeps the removals it made (B114)")
}

func TestNewMirrorPublisherNeedsItsDependencies(t *testing.T) {
	_, err := service.NewMirrorPublisher(&service.MirrorPublisherOptions{})
	require.Error(t, err)
}

// windowDuringWithdrawal runs a collection window of the project's repository at the moment the
// publisher withdraws trust: inside the publication's hold, between its import and its refs.
type windowDuringWithdrawal struct {
	repositories *git.Repositories
	collection   model.Collection
}

func (w *windowDuringWithdrawal) Withdraw(project uuid.UUID, _ map[string]string) {
	w.collection = w.repositories.Collect(context.Background(), project, model.CollectOptions{
		Drain: 300 * time.Millisecond, Bound: func(int64) time.Duration { return time.Minute },
		Admit: func(context.Context, int64, int64) (func(), error) { return func() {}, nil },
	})
}

func TestACollectionWindowDuringAPublicationIsBusy(t *testing.T) {
	repositories, err := git.New(&git.Options{Runner: process.Exec{}, Program: "git", DataDirectory: t.TempDir(), MaximumPackBytes: 1 << 20})
	require.NoError(t, err)
	require.NoError(t, repositories.Prepare())
	project := uuid.New()
	_, err = repositories.MarkMirror(t.Context(), project, 1)
	require.NoError(t, err)
	commit := emptyCommit(t, repositories.Path(project))
	require.NoError(t, repositories.PublishMirror(t.Context(), project, 1, []git.MirrorRefUpdate{{Branch: "release/9", New: commit}}))
	window := &windowDuringWithdrawal{repositories: repositories}
	publisher, err := service.NewMirrorPublisher(&service.MirrorPublisherOptions{
		Repositories: repositories, Fence: fence{generation: 3}, Trust: window, Locks: service.NewProjectLocks(),
		Consolidations: &consolidationRequests{}, RepositoryMaximumBytes: 1 << 30,
	})
	require.NoError(t, err)
	publication := publication(service.MirrorStepProtected, map[string]string{"main": commit}, map[string]string{"main": commit})
	publication.Project, publication.Fetched.Pack = project, ""

	published, err := publisher.Publish(t.Context(), publication)

	require.NoError(t, err)
	require.Equal(t, model.CollectionBusy, window.collection.Result, "the publication holds the objects (B117's hold 3)")
	require.Equal(t, []string{"release/9"}, published.Deleted)
	after := repositories.Collect(t.Context(), project, model.CollectOptions{
		Drain: 300 * time.Millisecond, Bound: func(int64) time.Duration { return time.Minute },
		Admit: func(context.Context, int64, int64) (func(), error) { return func() {}, nil },
	})
	require.Equal(t, model.CollectionCollected, after.Result, "the hold ends with the publication: %v", after.Reason)
}

// emptyCommit writes a commit of the empty tree into a bare repository.
func emptyCommit(t *testing.T, repository string) string {
	t.Helper()
	git := func(input string, arguments ...string) string {
		command := exec.CommandContext(t.Context(), "git", append([]string{"-C", repository}, arguments...)...)
		command.Stdin = strings.NewReader(input)
		command.Env = append(os.Environ(), "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull,
			"GIT_AUTHOR_NAME=a", "GIT_AUTHOR_EMAIL=a@example.com", "GIT_COMMITTER_NAME=a", "GIT_COMMITTER_EMAIL=a@example.com")
		output, err := command.Output()
		require.NoError(t, err, "git %v", arguments)
		return strings.TrimSpace(string(output))
	}
	tree := git("", "hash-object", "-w", "-t", "tree", "--stdin")
	return git("", "commit-tree", "-m", "empty", tree)
}

func TestTheMarkWaitsForTheProjectsLockNoLongerThanItsContext(t *testing.T) {
	t.Parallel()
	store := &mirrorStore{heads: map[string]string{}}
	locks := service.NewProjectLocks()
	publisher := newLockingPublisher(t, store, locks)
	project := uuid.New()
	unlock := mustLock(locks, project) // a reset of the origin in flight
	waiting, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()

	_, err := publisher.Mark(waiting, project, 1)

	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Empty(t, store.recorded(), "the marker is compared only under the lock")
	unlock()
	_, err = publisher.Mark(t.Context(), project, 1)
	require.NoError(t, err)
	require.Equal(t, []string{"mark"}, store.recorded())
}
