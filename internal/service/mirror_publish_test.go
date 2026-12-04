package service_test

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
)

// mirrorStore is a project's repository as the publisher sees it, recording what happens in
// which order.
type mirrorStore struct {
	heads        map[string]string
	bytes        int64
	rewrites     map[string]bool // old+new pairs that are not forward
	transactions [][]git.MirrorRefUpdate
	events       []string
	imported     bool
	failPublish  error
}

func (s *mirrorStore) MirrorHeads(context.Context, uuid.UUID) (map[string]string, error) {
	return s.heads, nil
}

func (s *mirrorStore) PublishMirror(_ context.Context, _ uuid.UUID, _ int64, updates []git.MirrorRefUpdate) error {
	if len(updates) == 0 {
		return nil
	}
	if s.failPublish != nil {
		return s.failPublish
	}
	s.events = append(s.events, "transaction")
	s.transactions = append(s.transactions, updates)
	return nil
}

func (s *mirrorStore) ImportMirror(context.Context, uuid.UUID, *git.MirrorFetched) (bool, error) {
	s.events = append(s.events, "import")
	s.imported = true
	return true, nil
}

func (s *mirrorStore) RepositoryBytes(uuid.UUID) (int64, error) { return s.bytes, nil }

func (s *mirrorStore) ResetMirror(context.Context, uuid.UUID, int64) error {
	s.events = append(s.events, "reset")
	return nil
}

func (s *mirrorStore) FirstParentForward(_ context.Context, _, old, new string) (bool, error) {
	return !s.rewrites[old+new], nil
}

type fence struct{ generation int64 }

func (f fence) OriginGeneration(context.Context, uuid.UUID) (int64, error) { return f.generation, nil }

type withdrawals struct {
	store    *mirrorStore
	branches []string
}

func (w *withdrawals) Withdraw(_ uuid.UUID, branches []string) {
	w.store.events = append(w.store.events, "withdraw")
	w.branches = append(w.branches, branches...)
}

func newPublisher(t *testing.T, store *mirrorStore, generation int64, trust service.TrustWithdrawal) *service.MirrorPublisher {
	t.Helper()
	publisher, err := service.NewMirrorPublisher(&service.MirrorPublisherOptions{
		Repositories: store, Fence: fence{generation: generation}, Trust: trust, RepositoryMaximumBytes: 1 << 30,
	})
	require.NoError(t, err)
	return publisher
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
	require.Equal(t, []string{"import", "withdraw", "transaction", "transaction"}, store.events, "trust goes before the refs move")
	require.ElementsMatch(t, []string{"release/2", "release/1"}, trust.branches)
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
	limits := model.NewFetchLimits(64)
	store := &mirrorStore{heads: map[string]string{}, bytes: 1<<30 - limits.PackBytes - 50}
	listed := map[string]string{"feature": "f"}

	_, err := newPublisher(t, store, 3, nil).Publish(t.Context(), publication(service.MirrorStepOther, listed, listed))

	var bounded *model.FetchBoundedError
	require.ErrorAs(t, err, &bounded)
	require.Equal(t, model.LimitRepository, bounded.Limit)
	require.False(t, store.imported)

	protected := map[string]string{"main": "a"}
	_, err = newPublisher(t, store, 3, nil).Publish(t.Context(), publication(service.MirrorStepProtected, protected, protected))
	require.NoError(t, err, "the reserve is the protected step's")
}

func TestAFailedFirstTransactionKeepsTheWithdrawal(t *testing.T) {
	store := &mirrorStore{heads: map[string]string{"main": "a"}, failPublish: errors.New("ref moved")}
	trust := &withdrawals{store: store}

	_, err := newPublisher(t, store, 3, trust).PublishDeletions(t.Context(), publication(service.MirrorStepProtected, map[string]string{}, nil))

	require.Error(t, err)
	require.Equal(t, []string{"main"}, trust.branches, "a failed publication keeps the removals it made (B114)")
}

func TestNewMirrorPublisherNeedsItsDependencies(t *testing.T) {
	_, err := service.NewMirrorPublisher(&service.MirrorPublisherOptions{})
	require.Error(t, err)
}
