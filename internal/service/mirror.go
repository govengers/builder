package service

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/client/origin"
	"github.com/govengers/builder/internal/model"
)

// MirrorStep is one of the two steps of an origin fetch (B111): the protected branches first,
// then the others, each listed, validated and published on its own, so that whoever may push
// only unprotected branches cannot hold back the protected ones.
type MirrorStep string

// The steps, in the order a fetch runs them.
const (
	MirrorStepProtected MirrorStep = "protected"
	MirrorStepOther     MirrorStep = "other"
)

// MirrorSelection is what a project's settings protect (B110): the default branch and the
// branches its patterns match.
type MirrorSelection struct {
	DefaultBranch string
	Patterns      []model.BranchPattern
}

// Protects says whether a branch belongs to the protected step.
func (s MirrorSelection) Protects(branch string) bool {
	return branch == s.DefaultBranch || slices.ContainsFunc(s.Patterns, func(pattern model.BranchPattern) bool {
		return pattern.Matches(branch)
	})
}

// takes says whether a branch belongs to step.
func (s MirrorSelection) takes(step MirrorStep, branch string) bool {
	return s.Protects(branch) == (step == MirrorStepProtected)
}

// listing is the ref prefixes the step's ls-refs asks for: the protected step only the default
// branch's name and the patterns' literal parts, the other step every branch.
func (s MirrorSelection) listing(step MirrorStep) []string {
	if step == MirrorStepOther {
		return []string{headRefPrefix}
	}
	prefixes := []string{headRefPrefix + s.DefaultBranch}
	for _, pattern := range s.Patterns {
		prefixes = append(prefixes, pattern.ListingPrefix())
	}
	slices.Sort(prefixes)
	return slices.Compact(prefixes)
}

const headRefPrefix = "refs/heads/"

// RefLister lists an origin's refs: a relay session (origin.Session).
type RefLister interface {
	ListRefs(ctx context.Context, prefixes []string, maximumRefs int) ([]origin.Ref, error)
}

// Compile-time proof that a relay session lists.
var _ RefLister = (*origin.Session)(nil)

// mirrorRepositories fetch a step into a scratch repository (git.Repositories).
type mirrorRepositories interface {
	FetchMirror(ctx context.Context, fetch git.MirrorFetch) (*git.MirrorFetched, error)
}

// MirrorFetcher runs the steps of an origin fetch.
type MirrorFetcher struct {
	repositories    mirrorRepositories
	maximumBranches int
}

// MirrorFetcherOptions are the dependencies of a MirrorFetcher.
type MirrorFetcherOptions struct {
	Repositories mirrorRepositories // required
	// MaximumBranches is ORIGIN_MAXIMUM_BRANCHES, model.MaximumOriginBranches when zero (B111).
	MaximumBranches int
}

// NewMirrorFetcher fails without the Repositories.
func NewMirrorFetcher(options *MirrorFetcherOptions) (*MirrorFetcher, error) {
	if options == nil || options.Repositories == nil || options.MaximumBranches < 0 {
		return nil, errors.New("mirror fetcher: Repositories is required, MaximumBranches not negative")
	}
	maximum := options.MaximumBranches
	if maximum == 0 {
		maximum = model.MaximumOriginBranches
	}
	return &MirrorFetcher{repositories: options.Repositories, maximumBranches: maximum}, nil
}

// MirrorStepRequest is one step of one fetch.
type MirrorStepRequest struct {
	Project   uuid.UUID
	FetchID   uuid.UUID
	Step      MirrorStep
	Selection MirrorSelection
	// Lister and URL are the fetch's relay session.
	Lister RefLister
	URL    string
	// Seeds are the mirror's heads of both steps, by branch.
	Seeds  map[string]string
	Limits model.FetchLimits
	// Listed, when set, is told the step's selection of each listing before the fetch: the
	// publication of the deletions the listing alone shows (B111).
	Listed func(ctx context.Context, listed map[string]string) error
}

// MirrorStepResult is a validated step: the branches the listing had for the step, and the
// scratch repository the caller imports from and removes.
type MirrorStepResult struct {
	Listed  map[string]string // branch -> commit, the step's selection of the listing
	Fetched *git.MirrorFetched
}

// Step lists the origin's branches through the relay, selects the step's names with the
// server's own matcher and fetches exactly those that exist (B111). A name gone between the
// listing and the fetch makes it list and fetch once more; a rejection without a pack (git's
// quick check sent nothing) is fetched once more with --refetch.
func (f *MirrorFetcher) Step(ctx context.Context, request MirrorStepRequest) (*MirrorStepResult, error) {
	for attempt := 1; ; attempt++ {
		result, err := f.listAndFetch(ctx, request)
		if errors.Is(err, model.ErrOriginRefGone) && attempt == 1 {
			continue
		}
		return result, err
	}
}

func (f *MirrorFetcher) listAndFetch(ctx context.Context, request MirrorStepRequest) (*MirrorStepResult, error) {
	listed, err := f.list(ctx, request)
	if err != nil {
		return nil, err
	}
	if request.Listed != nil {
		if err := request.Listed(ctx, listed); err != nil {
			return nil, err
		}
	}
	fetch := git.MirrorFetch{
		Project: request.Project, Name: fmt.Sprintf("%s-%s", request.FetchID, request.Step), URL: request.URL,
		Branches: slices.Sorted(maps.Keys(listed)), Seeds: request.Seeds, Limits: request.Limits,
	}
	fetched, err := f.repositories.FetchMirror(ctx, fetch)
	var rejected *model.FetchRejectedError
	if errors.As(err, &rejected) && rejected.WithoutPack {
		fetch.Name += "-refetch"
		fetch.Refetch = true
		fetched, err = f.repositories.FetchMirror(ctx, fetch)
	}
	if err != nil {
		return nil, fmt.Errorf("mirror: %s step: %w", request.Step, err)
	}
	return &MirrorStepResult{Listed: listed, Fetched: fetched}, nil
}

// list reads the step's branches from the origin and keeps those the step takes.
func (f *MirrorFetcher) list(ctx context.Context, request MirrorStepRequest) (map[string]string, error) {
	// One more than the bound, so that the count below can tell a step at its bound from one over it.
	refs, err := request.Lister.ListRefs(ctx, request.Selection.listing(request.Step), f.maximumBranches+1)
	if err != nil {
		return nil, fmt.Errorf("mirror: list the %s step: %w", request.Step, err)
	}
	listed := map[string]string{}
	for _, ref := range refs {
		branch, isBranch := strings.CutPrefix(ref.Name, headRefPrefix)
		if !isBranch || !request.Selection.takes(request.Step, branch) {
			continue
		}
		if !model.ValidBranchName(branch) {
			return nil, &model.FetchRejectedError{Check: model.RejectionNames, Detail: fmt.Sprintf("branch %q", model.OriginExcerpt(branch))}
		}
		listed[branch] = ref.ID
	}
	if len(listed) > f.maximumBranches {
		return nil, &model.FetchBoundedError{Limit: model.LimitCount, Detail: fmt.Sprintf("%d branches in the %s step", len(listed), request.Step)}
	}
	return listed, nil
}
