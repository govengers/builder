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

// mirrorSteps are the steps in the order a fetch runs them.
var mirrorSteps = []MirrorStep{MirrorStepProtected, MirrorStepOther}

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
	ListRefs(ctx context.Context, prefixes []string, keep func(name string) bool, maximumRefs int) ([]origin.Ref, error)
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
	// MaximumBranches is ORIGIN_MAXIMUM_BRANCHES (B116), model.MaximumOriginBranches when zero.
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
	// Seeds answers the mirror's heads of both steps, by branch: read after Listed's publication of
	// the deletions, so a seed those removed is never trusted to reach anything (B117: the
	// deletions take no hold of the objects). Nil reads none.
	Seeds  func(ctx context.Context) (map[string]string, error)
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
	var seeds map[string]string
	if request.Seeds != nil {
		if seeds, err = request.Seeds(ctx); err != nil {
			return nil, err
		}
	}
	fetch := git.MirrorFetch{
		Project: request.Project, Name: fmt.Sprintf("%s-%s", request.FetchID, request.Step), URL: request.URL,
		Branches: slices.Sorted(maps.Keys(listed)), Seeds: seeds, Limits: request.Limits,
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

// list reads the step's branches from the origin and keeps those the step takes: the listing
// itself selects, so names the step does not take never count against its bound (B111).
func (f *MirrorFetcher) list(ctx context.Context, request MirrorStepRequest) (map[string]string, error) {
	takes := func(name string) bool {
		branch, isBranch := strings.CutPrefix(name, headRefPrefix)
		return isBranch && request.Selection.takes(request.Step, branch)
	}
	refs, err := request.Lister.ListRefs(ctx, request.Selection.listing(request.Step), takes, f.maximumBranches)
	var tooMany *origin.TooManyRefsError
	if errors.As(err, &tooMany) {
		return nil, &model.FetchBoundedError{Limit: model.LimitCount, Detail: fmt.Sprintf("more than %d branches in the %s step", f.maximumBranches, request.Step)}
	}
	if err != nil {
		return nil, fmt.Errorf("mirror: list the %s step: %w", request.Step, err)
	}
	listed := make(map[string]string, len(refs))
	for _, ref := range refs {
		branch := strings.TrimPrefix(ref.Name, headRefPrefix)
		if !model.ValidBranchName(branch) {
			return nil, &model.FetchRejectedError{Check: model.RejectionNames, Detail: fmt.Sprintf("branch %q", model.OriginExcerpt(branch))}
		}
		listed[branch] = ref.ID
	}
	return listed, nil
}
