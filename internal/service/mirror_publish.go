package service

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
)

// publishingRepositories publish a validated step into the project's repository (git.Repositories).
type publishingRepositories interface {
	MirrorHeads(ctx context.Context, project uuid.UUID) (map[string]string, error)
	PublishMirror(ctx context.Context, project uuid.UUID, urlGeneration int64, updates []git.MirrorRefUpdate) error
	ImportMirror(ctx context.Context, project uuid.UUID, fetched *git.MirrorFetched) (bool, error)
	RepositoryBytes(project uuid.UUID) (int64, error)
	FirstParentForward(ctx context.Context, directory, old, new string) (bool, error)
	ResetMirror(ctx context.Context, project uuid.UUID, urlGeneration int64) error
}

// TrustWithdrawal is told which protected branches lose their trust before the refs move, the
// order B114 demands (removals before the change that causes them). W5b2's trust index is one;
// until then nothing needs telling.
type TrustWithdrawal interface {
	Withdraw(project uuid.UUID, branches []string)
}

// generationFence answers a project's origin generation now (B110), which a fetch must still have
// when it publishes.
type generationFence interface {
	OriginGeneration(ctx context.Context, project uuid.UUID) (int64, error)
}

// MirrorPublisher imports and publishes the steps of a fetch (B111), one project at a time.
type MirrorPublisher struct {
	repositories publishingRepositories
	fence        generationFence
	trust        TrustWithdrawal
	maximumBytes int64
	locks        sync.Map // uuid.UUID -> *sync.Mutex, the project's admission boundary (B114)
}

// MirrorPublisherOptions are the dependencies of a MirrorPublisher.
type MirrorPublisherOptions struct {
	Repositories publishingRepositories // required
	Fence        generationFence        // required
	Trust        TrustWithdrawal        // optional until W5b2
	// RepositoryMaximumBytes is ORIGIN_REPOSITORY_MAXIMUM_MEBIBYTES in bytes (B111).
	RepositoryMaximumBytes int64
}

// NewMirrorPublisher fails without its required dependencies.
func NewMirrorPublisher(options *MirrorPublisherOptions) (*MirrorPublisher, error) {
	if options == nil || options.Repositories == nil || options.Fence == nil || options.RepositoryMaximumBytes < 1 {
		return nil, errors.New("mirror publisher: Repositories, Fence and a positive RepositoryMaximumBytes are required")
	}
	return &MirrorPublisher{
		repositories: options.Repositories, fence: options.Fence, trust: options.Trust, maximumBytes: options.RepositoryMaximumBytes,
	}, nil
}

// MirrorPublication is what to publish of one step.
type MirrorPublication struct {
	Project          uuid.UUID
	Step             MirrorStep
	Selection        MirrorSelection
	OriginGeneration int64
	URLGeneration    int64
	// Listed is the step's selection of its listing; Fetched its validated scratch repository, nil
	// for the deletions the listing alone shows, published before the fetch.
	Listed  map[string]string
	Fetched *git.MirrorFetched
	Limits  model.FetchLimits
}

// MirrorPublished is what a publication changed.
type MirrorPublished struct {
	Deleted   []string
	Rewritten []string // protected branches moved otherwise than forward
	Created   []string
	Moved     []string
	Imported  bool
}

// lock is the project's admission boundary: publication, the index's changes and lookups.
func (p *MirrorPublisher) lock(project uuid.UUID) func() {
	held, _ := p.locks.LoadOrStore(project, &sync.Mutex{})
	mutex := held.(*sync.Mutex) //nolint:forcetypeassert // the map holds these only
	mutex.Lock()
	return mutex.Unlock
}

// Hold takes the project's admission boundary for a change of its origin (B110); release gives
// it back.
func (p *MirrorPublisher) Hold(project uuid.UUID) (release func()) {
	return p.lock(project)
}

// ResetMirror empties the project's mirror and marks it with the new URL generation; the caller
// holds the project's boundary (Hold).
func (p *MirrorPublisher) ResetMirror(ctx context.Context, project uuid.UUID, urlGeneration int64) error {
	return p.repositories.ResetMirror(ctx, project, urlGeneration)
}

// PublishDeletions publishes, before the step's fetch, the deletion of every mirror branch of the
// step that its listing lacks (B111): a protected branch gone from the origin leaves the mirror
// whatever the rest of the step does. It takes the checks of every publication.
func (p *MirrorPublisher) PublishDeletions(ctx context.Context, publication MirrorPublication) (*MirrorPublished, error) {
	publication.Fetched = nil
	return p.Publish(ctx, publication)
}

// Publish imports the step's pack within the repository's bound and publishes its refs in two
// transactions under the project's lock (B111): first the deletions, the rewrites of protected
// branches and the mirror refs that stand in a new name's way, then the creations and forward
// moves. It publishes only while ctx lives (the leader's) and only under the origin generation
// and the URL generation the fetch began with.
func (p *MirrorPublisher) Publish(ctx context.Context, publication MirrorPublication) (*MirrorPublished, error) {
	unlock := p.lock(publication.Project)
	defer unlock()
	if err := p.checkFence(ctx, publication); err != nil {
		return nil, err
	}
	heads, err := p.repositories.MirrorHeads(ctx, publication.Project)
	if err != nil {
		return nil, err
	}
	plan, err := p.plan(ctx, publication, heads)
	if err != nil {
		return nil, err
	}
	published := plan.published()
	if publication.Fetched != nil {
		if err := p.checkRoom(publication); err != nil {
			return nil, err
		}
		if published.Imported, err = p.repositories.ImportMirror(ctx, publication.Project, publication.Fetched); err != nil {
			return nil, err
		}
	}
	if p.trust != nil {
		if withdrawn := plan.withdrawn(publication.Selection); len(withdrawn) > 0 {
			p.trust.Withdraw(publication.Project, withdrawn)
		}
	}
	if err := p.repositories.PublishMirror(ctx, publication.Project, publication.URLGeneration, plan.first); err != nil {
		return nil, err
	}
	if err := p.repositories.PublishMirror(ctx, publication.Project, publication.URLGeneration, plan.second); err != nil {
		return nil, err
	}
	return published, nil
}

// checkFence: still leading, still the origin the fetch began with.
func (p *MirrorPublisher) checkFence(ctx context.Context, publication MirrorPublication) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("mirror: publish: %w", err)
	}
	generation, err := p.fence.OriginGeneration(ctx, publication.Project)
	if err != nil {
		return err
	}
	if generation != publication.OriginGeneration {
		return model.ErrMirrorGenerationMoved
	}
	return nil
}

// checkRoom: the repository's present pack bytes and the new pack stay within the bound, and the
// other step's leave the pack limit free for the protected one (B111).
func (p *MirrorPublisher) checkRoom(publication MirrorPublication) error {
	if publication.Fetched.Pack == "" {
		return nil
	}
	present, err := p.repositories.RepositoryBytes(publication.Project)
	if err != nil {
		return err
	}
	room := p.maximumBytes
	if publication.Step == MirrorStepOther {
		room -= publication.Limits.PackBytes
	}
	if present+publication.Fetched.PackBytes > room {
		return &model.FetchBoundedError{Limit: model.LimitRepository, Detail: fmt.Sprintf(
			"the repository holds %d bytes, the pack %d, the room for the %s step is %d", present, publication.Fetched.PackBytes, publication.Step, room)}
	}
	return nil
}

// publicationPlan is the two transactions of a step.
type publicationPlan struct {
	first, second []git.MirrorRefUpdate
	deleted       map[string]bool
}

// delete adds a deletion to the first transaction, once.
func (p *publicationPlan) delete(branch, old string) {
	if !p.deleted[branch] {
		p.first = append(p.first, git.MirrorRefUpdate{Branch: branch, Old: old})
		p.deleted[branch] = true
	}
}

// plan sorts the step's changes into the two transactions.
func (p *MirrorPublisher) plan(ctx context.Context, publication MirrorPublication, heads map[string]string) (*publicationPlan, error) {
	plan := &publicationPlan{deleted: map[string]bool{}}
	for _, branch := range slices.Sorted(maps.Keys(heads)) {
		if _, listed := publication.Listed[branch]; !listed && publication.Selection.takes(publication.Step, branch) {
			plan.delete(branch, heads[branch])
		}
	}
	if publication.Fetched == nil {
		return plan, nil
	}
	for _, branch := range slices.Sorted(maps.Keys(publication.Fetched.Heads)) {
		if err := p.planBranch(ctx, plan, publication, heads, branch); err != nil {
			return nil, err
		}
	}
	return plan, nil
}

// planBranch places one fetched branch: a creation with the second transaction (and what stands
// in its name's way with the first), a forward move with the second, a rewrite with the first.
func (p *MirrorPublisher) planBranch(ctx context.Context, plan *publicationPlan, publication MirrorPublication, heads map[string]string, branch string) error {
	old, head := heads[branch], publication.Fetched.Heads[branch]
	if old == head {
		return nil
	}
	if old == "" {
		plan.second = append(plan.second, git.MirrorRefUpdate{Branch: branch, New: head})
		for _, blocking := range blockingRefs(branch, heads) {
			plan.delete(blocking, heads[blocking]) // the origin holds the new name, so it cannot hold this one
		}
		return nil
	}
	forward, err := p.forward(ctx, publication, branch, old, head)
	if err != nil {
		return err
	}
	update := git.MirrorRefUpdate{Branch: branch, Old: old, New: head}
	if forward {
		plan.second = append(plan.second, update)
	} else {
		plan.first = append(plan.first, update)
	}
	return nil
}

// forward: only a protected branch's move needs B114's first-parent test; any other move is
// published with the creations.
func (p *MirrorPublisher) forward(ctx context.Context, publication MirrorPublication, branch, old, head string) (bool, error) {
	if !publication.Selection.Protects(branch) {
		return true, nil
	}
	return p.repositories.FirstParentForward(ctx, publication.Fetched.Directory, old, head)
}

// blockingRefs are the mirror branches whose name conflicts with a new branch's: a directory of
// its name (`release` for `release/1.0`) or a branch below it (`release/1.0` for `release`).
func blockingRefs(branch string, heads map[string]string) []string {
	var blocking []string
	for existing := range heads {
		if strings.HasPrefix(branch, existing+"/") || strings.HasPrefix(existing, branch+"/") {
			blocking = append(blocking, existing)
		}
	}
	slices.Sort(blocking)
	return blocking
}

// published summarises the plan.
func (p *publicationPlan) published() *MirrorPublished {
	published := &MirrorPublished{}
	for _, update := range p.first {
		if update.New == "" {
			published.Deleted = append(published.Deleted, update.Branch)
		} else {
			published.Rewritten = append(published.Rewritten, update.Branch)
		}
	}
	for _, update := range p.second {
		if update.Old == "" {
			published.Created = append(published.Created, update.Branch)
		} else {
			published.Moved = append(published.Moved, update.Branch)
		}
	}
	return published
}

// withdrawn are the protected branches the first transaction deletes or rewrites.
func (p *publicationPlan) withdrawn(selection MirrorSelection) []string {
	var branches []string
	for _, update := range p.first {
		if selection.Protects(update.Branch) {
			branches = append(branches, update.Branch)
		}
	}
	return branches
}
