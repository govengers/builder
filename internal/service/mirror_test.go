package service_test

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/client/origin"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
)

// listing answers ls-refs from a fixed set of refs, by prefix, and records the prefixes.
type listing struct {
	refs     []origin.Ref
	prefixes [][]string
}

// ListRefs keeps and counts as the relay's session does: the refs under the prefixes that keep
// selects, more than maximumRefs of them a *origin.TooManyRefsError.
func (l *listing) ListRefs(_ context.Context, prefixes []string, keep func(name string) bool, maximumRefs int) ([]origin.Ref, error) {
	l.prefixes = append(l.prefixes, prefixes)
	var answered []origin.Ref
	for _, ref := range l.refs {
		if !slices.ContainsFunc(prefixes, func(prefix string) bool { return strings.HasPrefix(ref.Name, prefix) }) || !keep(ref.Name) {
			continue
		}
		if len(answered) == maximumRefs {
			return nil, &origin.TooManyRefsError{Maximum: maximumRefs}
		}
		answered = append(answered, ref)
	}
	return answered, nil
}

// fetches answers FetchMirror with the scripted errors, then success, and records the fetches.
type fetches struct {
	errors  []error
	fetched []git.MirrorFetch
}

func (f *fetches) FetchMirror(_ context.Context, fetch git.MirrorFetch) (*git.MirrorFetched, error) {
	f.fetched = append(f.fetched, fetch)
	if len(f.errors) > 0 {
		err := f.errors[0]
		f.errors = f.errors[1:]
		return nil, err
	}
	return &git.MirrorFetched{Directory: fetch.Name}, nil
}

func ref(branch string) origin.Ref {
	return origin.Ref{Name: "refs/heads/" + branch, ID: fmt.Sprintf("%040x", len(branch))}
}

var selection = service.MirrorSelection{DefaultBranch: "main", Patterns: []model.BranchPattern{"release/*", "production"}}

func step(t *testing.T, repositories *fetches, lister *listing, which service.MirrorStep) (*service.MirrorStepResult, error) {
	t.Helper()
	fetcher, err := service.NewMirrorFetcher(&service.MirrorFetcherOptions{Repositories: repositories})
	require.NoError(t, err)
	return fetcher.Step(t.Context(), service.MirrorStepRequest{
		Project: uuid.New(), FetchID: uuid.New(), Step: which, Selection: selection, Lister: lister, URL: "http://127.0.0.1/x/",
		Limits: model.NewFetchLimits(64),
	})
}

func TestTheProtectedStepAsksOnlyForItsPrefixesAndFetchesItsMatchesExactly(t *testing.T) {
	lister := &listing{refs: []origin.Ref{
		ref("main"), ref("main-old"), ref("release/1.0"), ref("release/x/y"), ref("feature"),
	}}
	repositories := &fetches{}

	result, err := step(t, repositories, lister, service.MirrorStepProtected)

	require.NoError(t, err)
	require.Equal(t, [][]string{{"refs/heads/main", "refs/heads/production", "refs/heads/release/"}}, lister.prefixes)
	require.Equal(t, []string{"main", "release/1.0"}, repositories.fetched[0].Branches,
		"main-old shares the prefix and release/x/y is one level deeper: neither is protected")
	require.Len(t, result.Listed, 2)
}

func TestTheOtherStepTakesEveryBranchTheProtectedOneDoesNot(t *testing.T) {
	lister := &listing{refs: []origin.Ref{ref("main"), ref("release/1.0"), ref("release/x/y"), ref("feature")}}
	repositories := &fetches{}

	_, err := step(t, repositories, lister, service.MirrorStepOther)

	require.NoError(t, err)
	require.Equal(t, [][]string{{"refs/heads/"}}, lister.prefixes)
	require.Equal(t, []string{"feature", "release/x/y"}, repositories.fetched[0].Branches)
}

func TestAMissingProtectedBranchIsNoFailure(t *testing.T) {
	repositories := &fetches{}

	result, err := step(t, repositories, &listing{}, service.MirrorStepProtected)

	require.NoError(t, err, "an empty origin, a renamed default branch, a pattern for a branch not yet created")
	require.Empty(t, result.Listed)
	require.Empty(t, repositories.fetched[0].Branches)
}

func TestANameGoneSinceTheListingIsListedAndFetchedOnceMore(t *testing.T) {
	lister := &listing{refs: []origin.Ref{ref("main")}}
	repositories := &fetches{errors: []error{model.ErrOriginRefGone}}

	_, err := step(t, repositories, lister, service.MirrorStepProtected)

	require.NoError(t, err)
	require.Len(t, lister.prefixes, 2)
	require.Len(t, repositories.fetched, 2)

	gone := &fetches{errors: []error{model.ErrOriginRefGone, model.ErrOriginRefGone}}
	_, err = step(t, gone, lister, service.MirrorStepProtected)
	require.ErrorIs(t, err, model.ErrOriginRefGone, "only once")
}

func TestARejectionWithoutAPackIsFetchedOnceMoreWithRefetch(t *testing.T) {
	lister := &listing{refs: []origin.Ref{ref("main")}}
	repositories := &fetches{errors: []error{&model.FetchRejectedError{Check: model.RejectionMissing, WithoutPack: true}}}

	_, err := step(t, repositories, lister, service.MirrorStepProtected)

	require.NoError(t, err)
	require.Len(t, repositories.fetched, 2)
	require.False(t, repositories.fetched[0].Refetch)
	require.True(t, repositories.fetched[1].Refetch)
	require.NotEqual(t, repositories.fetched[0].Name, repositories.fetched[1].Name, "a new scratch repository")

	withPack := &fetches{errors: []error{&model.FetchRejectedError{Check: model.RejectionMissing}}}
	_, err = step(t, withPack, lister, service.MirrorStepProtected)
	require.ErrorIs(t, err, model.ErrFetchRejected)
	require.Len(t, withPack.fetched, 1, "a pack that lacks objects is rejected, not fetched again")
}

func TestNamesTheProtectedStepDoesNotTakeNeverStopIt(t *testing.T) {
	refs := []origin.Ref{ref("main"), ref("release/1.0")}
	for index := range model.MaximumOriginBranches + 1 {
		refs = append(refs, ref(fmt.Sprintf("release/x/%d", index)))
	}
	repositories := &fetches{}

	result, err := step(t, repositories, &listing{refs: refs}, service.MirrorStepProtected)

	require.NoError(t, err, "10 001 names below the pattern's prefix that it does not match")
	require.Equal(t, []string{"main", "release/1.0"}, repositories.fetched[0].Branches)
	require.Len(t, result.Listed, 2)
}

func TestAStepOverTheBranchBoundIsBounded(t *testing.T) {
	refs := make([]origin.Ref, model.MaximumOriginBranches+1)
	for index := range refs {
		refs[index] = ref(fmt.Sprintf("feature-%d", index))
	}
	repositories := &fetches{}

	_, err := step(t, repositories, &listing{refs: refs}, service.MirrorStepOther)

	var bounded *model.FetchBoundedError
	require.ErrorAs(t, err, &bounded)
	require.Equal(t, model.LimitCount, bounded.Limit)
	require.Empty(t, repositories.fetched)
}

func TestNewMirrorFetcherNeedsItsRepositories(t *testing.T) {
	_, err := service.NewMirrorFetcher(&service.MirrorFetcherOptions{})
	require.Error(t, err)
}

func TestAStepReadsItsSeedsAfterItsListingsDeletionsWerePublished(t *testing.T) {
	lister := &listing{refs: []origin.Ref{ref("main")}}
	var order []string

	repositories := &fetches{}
	fetcher, err := service.NewMirrorFetcher(&service.MirrorFetcherOptions{Repositories: repositories})
	require.NoError(t, err)

	_, err = fetcher.Step(t.Context(), service.MirrorStepRequest{
		Project: uuid.New(), FetchID: uuid.New(), Step: service.MirrorStepProtected, Selection: selection, Lister: lister,
		URL: "http://127.0.0.1/x/", Limits: model.NewFetchLimits(64),
		Listed: func(context.Context, map[string]string) error {
			order = append(order, "deletions published")
			return nil
		},
		Seeds: func(context.Context) (map[string]string, error) {
			order = append(order, "seeds read")
			return map[string]string{"release/gone": "1"}, nil
		},
	})

	require.NoError(t, err)
	require.Equal(t, []string{"deletions published", "seeds read"}, order, "a seed the deletions removed is no seed")
	require.Equal(t, map[string]string{"release/gone": "1"}, repositories.fetched[0].Seeds, "the fetch negotiates from the seeds read then")
}
