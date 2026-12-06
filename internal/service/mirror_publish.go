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
	"github.com/govengers/builder/internal/model"
)

// publishingRepositories publish a validated step into the project's repository (git.Repositories).
type publishingRepositories interface {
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

// TrustWithdrawal is told which protected branches lose their trust before the refs move, the
// order B114 demands (removals before the change that causes them), each with the head it is moved
// from: the branch is not built again while the mirror still holds that head (a publication that
// failed after its removals keeps them, B114). W5b2's trust index is one. The publisher calls it
// under the project's lock: map operations only.
type TrustWithdrawal interface {
	Withdraw(project uuid.UUID, heads map[string]string)
}

// generationFence answers a project's origin generation now (B110), which a fetch must still have
// when it publishes: with a plain read, or with a shared row lock that waits for a change in
// flight (repository.ProjectRepository).
type generationFence interface {
	OriginGeneration(ctx context.Context, project uuid.UUID) (int64, error)
	SettledOriginGeneration(ctx context.Context, project uuid.UUID) (int64, error)
}

// MirrorPublisher imports and publishes the steps of a fetch (B111), one project at a time.
type MirrorPublisher struct {
	repositories   publishingRepositories
	fence          generationFence
	trust          TrustWithdrawal
	locks          *ProjectLocks
	consolidations Consolidations
	maximumBytes   int64
}

// MirrorPublisherOptions are the dependencies of a MirrorPublisher.
type MirrorPublisherOptions struct {
	Repositories publishingRepositories // required
	Fence        generationFence        // required
	Locks        *ProjectLocks          // required: the projects' admission boundaries, shared (B114)
	// Consolidations take an import's request to merge the repository's packs, as an accept's
	// (B75, B111). Required.
	Consolidations Consolidations
	Trust          TrustWithdrawal // optional until W5b2
	// RepositoryMaximumBytes is ORIGIN_REPOSITORY_MAXIMUM_MEBIBYTES in bytes (B111).
	RepositoryMaximumBytes int64
}

// NewMirrorPublisher fails without its required dependencies.
func NewMirrorPublisher(options *MirrorPublisherOptions) (*MirrorPublisher, error) {
	if options == nil || options.Repositories == nil || options.Fence == nil || options.Locks == nil || options.Consolidations == nil ||
		options.RepositoryMaximumBytes < 1 {
		return nil, errors.New("mirror publisher: Repositories, Fence, Locks, Consolidations and a positive RepositoryMaximumBytes are required")
	}
	return &MirrorPublisher{
		repositories: options.Repositories, fence: options.Fence, trust: options.Trust, locks: options.Locks,
		consolidations: options.Consolidations, maximumBytes: options.RepositoryMaximumBytes,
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

// MirrorPublished is what a publication changed: on an error, what it changed before it, so the
// status and the trust know (B111: a failed publication keeps the removals it made).
type MirrorPublished struct {
	Deleted   []string
	Rewritten []string // protected branches moved otherwise than forward
	Created   []string
	Moved     []string
	Imported  bool
	// ConsolidationFailure is a failed request to merge the repository's packs after the import;
	// the publication stands, the next import or accept asks again.
	ConsolidationFailure error
}

// ResetMirror empties the project's mirror and marks it with the new URL generation; the caller
// holds the project's lock (ProjectLocks). A reset takes no hold of the objects (B117): it deletes
// refs, and its marker is a blob the reset writes. That blob may exist already, old and
// unreachable (a reset to that generation that lost its commit), and a window whose repack read the
// refs before the reset may then delete it under the new refs/origin/generation; every later mark
// or publication writes it again first (git.Repositories.MarkMirror), so the mirror heals before
// anything reads it, and a collection meanwhile is refused as `dangling`.
func (p *MirrorPublisher) ResetMirror(ctx context.Context, project uuid.UUID, urlGeneration int64) error {
	return p.repositories.ResetMirror(ctx, project, urlGeneration)
}

// Mark makes sure the mirror is marked with the project's URL generation before a fetch (B111),
// under the project's lock: a mark that empties the mirror is a transaction of its refs, which
// runs under the lock as every one does (git.Repositories.MarkMirror).
func (p *MirrorPublisher) Mark(ctx context.Context, project uuid.UUID, urlGeneration int64) (bool, error) {
	unlock, err := p.locks.Lock(ctx, project)
	if err != nil {
		return false, err
	}
	defer unlock()
	return p.repositories.MarkMirror(ctx, project, urlGeneration)
}

// PublishDeletions publishes, before the step's fetch, the deletion of every mirror branch of the
// step that its listing lacks (B111): a protected branch gone from the origin leaves the mirror
// whatever the rest of the step does. It takes the checks of every publication.
func (p *MirrorPublisher) PublishDeletions(ctx context.Context, publication MirrorPublication) (*MirrorPublished, error) {
	publication.Fetched = nil
	return p.Publish(ctx, publication)
}

// Publish imports the step's pack within the repository's bound and publishes its refs in two
// transactions (B111): first the deletions, the rewrites of protected branches and the mirror refs
// that stand in a new name's way, then the creations and forward moves. It publishes only while
// ctx lives (the leader's), only under the origin generation the fetch began with (checked first),
// and only under its URL generation (verified inside each transaction).
//
// The plan (the mirror's heads, the first-parent walks) is made without a lock or a hold; a step
// with nothing to import or publish ends there. A step with a fetch then holds the repository's
// objects (B117's hold 3) from the presence check of a refetch's pack through both transactions:
// no collection window reads the refs in between. The project's lock (B114) is taken last, inside
// the hold, around the withdrawal of trust and the two transactions only; their old values fail a
// plan that went stale meanwhile. An import's request for a consolidation, a database write, comes
// after the hold: a hold covers git work only.
func (p *MirrorPublisher) Publish(ctx context.Context, publication MirrorPublication) (*MirrorPublished, error) {
	fence, err := p.checkFence(ctx, publication)
	if err != nil {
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
	published := &MirrorPublished{}
	if plan.empty() && (publication.Fetched == nil || publication.Fetched.Pack == "") {
		// Unchanged: no hold and no wait for a window. Its locking read still settles an unknown
		// note, under the lock for a moment, so a quiet origin's polls do not each read with a lock.
		if fence.Settled {
			unlock, err := p.locks.Lock(ctx, publication.Project)
			if err != nil {
				return published, err
			}
			err = p.locks.CheckGeneration(publication.Project, fence, publication.OriginGeneration)
			unlock()
			return published, err
		}
		return published, nil
	}
	if err := p.publish(ctx, publication, plan, fence, published); err != nil {
		return published, err
	}
	if published.Imported {
		published.ConsolidationFailure = p.consolidateIfNeeded(ctx, publication.Project)
	}
	return published, nil
}

// publish holds the objects for a step with a fetch, imports its pack and publishes the plan under
// the project's lock.
func (p *MirrorPublisher) publish(ctx context.Context, publication MirrorPublication, plan *publicationPlan, fence FenceRead, published *MirrorPublished) error {
	if publication.Fetched != nil {
		held, release, err := p.repositories.Hold(ctx, publication.Project, model.HoldFetch)
		if err != nil {
			return err
		}
		defer release()
		ctx = held
		if err := p.importPack(ctx, publication, published); err != nil {
			return err
		}
	}
	unlock, err := p.locks.Lock(ctx, publication.Project)
	if err != nil {
		return fmt.Errorf("mirror: publish: %w", err)
	}
	defer unlock()
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("mirror: publish: %w", err)
	}
	// A change of the default branch or the patterns that committed while this waited moved the
	// origin generation without touching the refs' verify: its selection is no longer this one's.
	if err := p.locks.CheckGeneration(publication.Project, fence, publication.OriginGeneration); err != nil {
		return err
	}
	if p.trust != nil {
		if withdrawn := plan.withdrawn(publication.Selection); len(withdrawn) > 0 {
			p.trust.Withdraw(publication.Project, withdrawn)
		}
	}
	if err := p.repositories.PublishMirror(ctx, publication.Project, publication.URLGeneration, plan.first); err != nil {
		return err
	}
	plan.publishedFirst(published)
	if err := p.repositories.PublishMirror(ctx, publication.Project, publication.URLGeneration, plan.second); err != nil {
		return err
	}
	plan.publishedSecond(published)
	return nil
}

// importPack decides whether the step's pack is to be linked, checks the repository's room for a
// pack that is, and links it.
func (p *MirrorPublisher) importPack(ctx context.Context, publication MirrorPublication, published *MirrorPublished) error {
	needed, err := p.repositories.MirrorPackNeeded(ctx, publication.Project, publication.Fetched)
	if err != nil || !needed {
		return err
	}
	if err := p.checkRoom(publication); err != nil {
		return err
	}
	if err := p.repositories.ImportMirror(publication.Project, publication.Fetched); err != nil {
		return err
	}
	published.Imported = true
	return nil
}

// consolidateIfNeeded asks for the repository's packs to be merged past consolidationPacks, as an
// accept does (B75, B111); its failure leaves the publication standing.
func (p *MirrorPublisher) consolidateIfNeeded(ctx context.Context, project uuid.UUID) error {
	packs, err := p.repositories.PackCount(project)
	if err != nil || packs <= consolidationPacks {
		return err
	}
	return p.consolidations.RequestConsolidation(ctx, project)
}

// checkFence: still leading, still the origin the fetch began with. The project's generation note
// is observed before the row is read; while it says a change's outcome is unknown, the row is read
// with a lock, which waits for the change's transaction to end (ProjectLocks.CheckGeneration).
func (p *MirrorPublisher) checkFence(ctx context.Context, publication MirrorPublication) (FenceRead, error) {
	if err := ctx.Err(); err != nil {
		return FenceRead{}, fmt.Errorf("mirror: publish: %w", err)
	}
	read := FenceRead{}
	var unknown bool
	read.Observed, unknown = p.locks.Observe(publication.Project)
	var err error
	if unknown {
		read.Generation, err = p.fence.SettledOriginGeneration(ctx, publication.Project)
		read.Settled = true
	} else {
		read.Generation, err = p.fence.OriginGeneration(ctx, publication.Project)
	}
	if err != nil {
		return FenceRead{}, err
	}
	if read.Generation != publication.OriginGeneration {
		return FenceRead{}, model.ErrMirrorGenerationMoved
	}
	return read, nil
}

// checkRoom: the repository's present pack bytes and the new pack stay within the bound, and the
// other step's leave the pack limit free for the protected one (B111).
func (p *MirrorPublisher) checkRoom(publication MirrorPublication) error {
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
	return p.repositories.FirstParentForward(ctx, publication.Fetched.Directory, old, head, publication.Limits)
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

// empty: the step changes no ref.
func (p *publicationPlan) empty() bool {
	return len(p.first) == 0 && len(p.second) == 0
}

// publishedFirst adds the first transaction's changes to what was published.
func (p *publicationPlan) publishedFirst(published *MirrorPublished) {
	for _, update := range p.first {
		if update.New == "" {
			published.Deleted = append(published.Deleted, update.Branch)
		} else {
			published.Rewritten = append(published.Rewritten, update.Branch)
		}
	}
}

// publishedSecond adds the second transaction's changes to what was published.
func (p *publicationPlan) publishedSecond(published *MirrorPublished) {
	for _, update := range p.second {
		if update.Old == "" {
			published.Created = append(published.Created, update.Branch)
		} else {
			published.Moved = append(published.Moved, update.Branch)
		}
	}
}

// withdrawn are the protected branches the first transaction deletes or rewrites.
func (p *publicationPlan) withdrawn(selection MirrorSelection) map[string]string {
	heads := map[string]string{}
	for _, update := range p.first {
		if selection.Protects(update.Branch) {
			heads[update.Branch] = update.Old
		}
	}
	return heads
}
