package service

import (
	"cmp"
	"maps"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
)

// trustIndex is B114's index: per project, which protected branches mark a tree, each with its
// newest commit of that tree. It is the leader's, in memory. Its changes are map operations only and
// run under the project's lock (ProjectLocks), the admission boundary every publication, every
// change of the origin and every lookup takes; its own mutex guards the map of projects alone.
type trustIndex struct {
	perBranch  int // TRUST_MAXIMUM_COMMITS_PER_BRANCH
	perProject int // TRUST_MAXIMUM_COMMITS

	mutex    sync.Mutex
	projects map[uuid.UUID]*projectTrust
	// withdrawals are the heads protected branches were withdrawn from, per project and branch: a
	// branch is not built while the mirror still shows that head (B114), whatever the index holds
	// of the project, through a drop and a period's end; a successful protected step or the
	// branch's install at another head lifts it, the project's forgetting drops it. The branch's
	// own forgetting keeps it: a published deletion is a successful step, which lifts it, and a
	// branch that left the patterns and returns reads snapshot until the next successful step.
	withdrawals map[uuid.UUID]map[string]string
}

// projectTrust is one project's marks.
type projectTrust struct {
	// generation is the project's origin generation the index was built for (B110): a lookup is
	// answered from the index only for that generation.
	generation int64
	// epoch is raised by every drop of the project's index, so a walk begun before it is discarded.
	epoch         uint64
	defaultBranch string
	// pending are the protected branches still to be built: complete when none are left.
	pending  map[string]bool
	branches map[string]*branchMarks
	// trees maps a tree to the branches marking it, each with its newest commit of the tree.
	trees map[string]map[string]*treeMark
	// total is written under the project's lock and read by the metric's scrape without it.
	total atomic.Int64
}

// branchMarks are one protected branch's marks, newest first (walk order).
type branchMarks struct {
	head    string
	marks   []git.TrustMark
	version uint64 // raised by every move of the branch and every removal of its marks
}

// treeMark is a branch's newest commit of a tree and how many of its marks have the tree.
type treeMark struct {
	commit string
	count  int
}

// newTrustIndex makes an empty index with B114's caps.
func newTrustIndex(perBranch, perProject int) *trustIndex {
	return &trustIndex{perBranch: perBranch, perProject: perProject, projects: map[uuid.UUID]*projectTrust{}, withdrawals: map[uuid.UUID]map[string]string{}}
}

// TrustAnswer is a lookup's answer (B114): clean with the commit and branch that justify it
// (trustCommit, trustBranch), or snapshot.
type TrustAnswer struct {
	Trust  model.Trust
	Commit string
	Branch string
}

var snapshotAnswer = TrustAnswer{Trust: model.TrustSnapshot}

// lookup answers a tree's trust in the project at the origin generation the caller read (B114):
// clean when a protected branch marks it, in a complete index of that generation; snapshot
// otherwise. trustBranch is the default branch when it marks the tree, else the first by name. The
// caller holds the project's lock.
func (i *trustIndex) lookup(project uuid.UUID, generation int64, tree string) TrustAnswer {
	trust := i.project(project)
	if trust == nil || trust.generation != generation || len(trust.pending) > 0 {
		return snapshotAnswer
	}
	marking := trust.trees[tree]
	if len(marking) == 0 {
		return snapshotAnswer
	}
	branch := trust.defaultBranch
	if _, marks := marking[branch]; !marks {
		branch = slices.Sorted(maps.Keys(marking))[0]
	}
	return TrustAnswer{Trust: model.TrustClean, Commit: marking[branch].commit, Branch: branch}
}

// lookupCurrent answers a tree's trust at the generation the project's index was built for: every
// change of the generation drops the index in its own step (B114), so a complete index is the
// project's current one. The caller holds the project's lock.
func (i *trustIndex) lookupCurrent(project uuid.UUID, tree string) TrustAnswer {
	trust := i.project(project)
	if trust == nil || trust.generation < 0 {
		return snapshotAnswer
	}
	return i.lookup(project, trust.generation, tree)
}

// begin starts the project's index afresh for an origin generation and its protected branches, the
// default branch among them: incomplete until each is built. It drops what the index held.
func (i *trustIndex) begin(project uuid.UUID, generation int64, defaultBranch string, branches []string) uint64 {
	i.mutex.Lock()
	defer i.mutex.Unlock()
	epoch := uint64(1)
	if former, found := i.projects[project]; found {
		epoch = former.epoch + 1
	}
	trust := &projectTrust{
		generation: generation, epoch: epoch, defaultBranch: defaultBranch, pending: map[string]bool{},
		branches: map[string]*branchMarks{}, trees: map[string]map[string]*treeMark{},
	}
	for _, branch := range branches {
		trust.pending[branch] = true
		trust.branches[branch] = &branchMarks{}
	}
	i.projects[project] = trust
	return epoch
}

// track brings the project's tracked branches in line with the mirror's protected heads and answers
// the branches whose installed head is not the mirror's, to be walked: at another origin
// generation (or none yet) the index begins afresh; a protected head not yet tracked is added, one
// no longer there forgotten. The caller holds the project's lock.
func (i *trustIndex) track(project uuid.UUID, generation int64, defaultBranch string, heads map[string]string) []string {
	trust := i.project(project)
	if trust == nil || trust.generation != generation || trust.defaultBranch != defaultBranch {
		i.begin(project, generation, defaultBranch, slices.Collect(maps.Keys(heads)))
		trust = i.project(project)
	}
	for branch := range trust.branches {
		if _, protected := heads[branch]; !protected {
			i.forget(project, branch)
		}
	}
	var stale []string
	for branch, head := range heads {
		marks, tracked := trust.branches[branch]
		if !tracked {
			marks = &branchMarks{}
			trust.branches[branch] = marks
			trust.pending[branch] = true
		}
		if head == i.withdrawnFrom(project, branch) {
			delete(trust.pending, branch) // still the head it was withdrawn from: the index answers without it
			continue
		}
		if marks.head != head {
			stale = append(stale, branch)
		}
	}
	slices.Sort(stale)
	return stale
}

// withdrawnFrom answers the head the branch was withdrawn from, empty when it is not withdrawn.
func (i *trustIndex) withdrawnFrom(project uuid.UUID, branch string) string {
	i.mutex.Lock()
	defer i.mutex.Unlock()
	return i.withdrawals[project][branch]
}

// lift ends the project's withdrawals: a successful protected step (published or unchanged, B112,
// B114) shows the origin's heads, which may be the withdrawn ones again (a force push undone).
func (i *trustIndex) lift(project uuid.UUID) {
	i.mutex.Lock()
	defer i.mutex.Unlock()
	delete(i.withdrawals, project)
}

// forgetProject drops a project that is gone or no longer mirrored, its withdrawals with it.
func (i *trustIndex) forgetProject(project uuid.UUID) {
	i.drop(project)
	i.lift(project)
}

// drop forgets the project's index (B114: a change of the origin generation drops it in the
// change's own step); every walk begun before is discarded.
func (i *trustIndex) drop(project uuid.UUID) {
	i.mutex.Lock()
	defer i.mutex.Unlock()
	if trust, found := i.projects[project]; found {
		i.projects[project] = &projectTrust{epoch: trust.epoch + 1, generation: -1, pending: map[string]bool{"": true}}
	}
}

// walkStart is what a walk records before it runs outside the lock: the project's epoch and the
// branch's version, which its install must still find.
type walkStart struct {
	epoch   uint64
	version uint64
	head    string
	// withdrawnFrom is the head the branch was withdrawn from, not to be built from again.
	withdrawnFrom string
}

// start answers the walk's record for a branch, false for a branch the index does not hold.
func (i *trustIndex) start(project uuid.UUID, branch string) (walkStart, bool) {
	trust := i.project(project)
	if trust == nil {
		return walkStart{}, false
	}
	marks, found := trust.branches[branch]
	if !found {
		return walkStart{}, false
	}
	return walkStart{epoch: trust.epoch, version: marks.version, head: marks.head, withdrawnFrom: i.withdrawnFrom(project, branch)}, true
}

// withdraw drops the branches' marks before the change that causes it (B114: a move that is not
// forward, a deletion, a forced delivery) and raises their versions. Each is built again from its
// new head, never from the head it is moved from (heads; the installed one when not given, the
// newest withdrawal standing): while the mirror holds that head, the branch stays without marks,
// whatever the index holds of the project. The caller holds the project's lock.
func (i *trustIndex) withdraw(project uuid.UUID, heads map[string]string) {
	trust := i.project(project)
	for branch, from := range heads {
		var marks *branchMarks
		if trust != nil {
			marks = trust.branches[branch]
		}
		if marks != nil {
			from = cmp.Or(from, marks.head)
			trust.remove(branch, len(marks.marks))
			marks.head, marks.version = "", marks.version+1
			trust.pending[branch] = true
		}
		if from != "" {
			i.recordWithdrawal(project, branch, from)
		}
	}
}

func (i *trustIndex) recordWithdrawal(project uuid.UUID, branch, head string) {
	i.mutex.Lock()
	defer i.mutex.Unlock()
	if i.withdrawals[project] == nil {
		i.withdrawals[project] = map[string]string{}
	}
	i.withdrawals[project][branch] = head
}

// install takes a branch's build, walked from head outside the lock (B114): only when the project's
// epoch and the branch's version are still the walk's, else it is discarded (false) and walked
// again. The caller holds the project's lock.
func (i *trustIndex) install(project uuid.UUID, branch string, walk walkStart, head string, marks []git.TrustMark) bool {
	trust, branchMarks := i.current(project, branch, walk)
	if trust == nil {
		return false
	}
	trust.remove(branch, len(branchMarks.marks))
	branchMarks.head = head
	i.mutex.Lock()
	delete(i.withdrawals[project], branch) // built at another head: the withdrawal is through
	i.mutex.Unlock()
	trust.prepend(branch, marks)
	i.evict(trust, branch)
	delete(trust.pending, branch)
	return true
}

// add takes a fast-forward's additions, newest first, walked from the branch's former head to its
// new one (B114). The caller holds the project's lock.
func (i *trustIndex) add(project uuid.UUID, branch string, walk walkStart, head string, marks []git.TrustMark) bool {
	trust, branchMarks := i.current(project, branch, walk)
	if trust == nil || branchMarks.head != walk.head {
		return false
	}
	branchMarks.head = head
	trust.prepend(branch, marks)
	i.evict(trust, branch)
	return true
}

// forget removes a branch that is no longer a protected head of the mirror (deleted on the origin,
// or no longer matched): its marks go and the index does not wait for it. The caller holds the
// project's lock.
func (i *trustIndex) forget(project uuid.UUID, branch string) {
	trust := i.project(project)
	if trust == nil {
		return
	}
	if marks, found := trust.branches[branch]; found {
		trust.remove(branch, len(marks.marks))
		delete(trust.branches, branch)
		delete(trust.pending, branch)
	}
}

// clear forgets every project: the end of a leading period (a standby answers no lookup).
func (i *trustIndex) clear() {
	i.mutex.Lock()
	defer i.mutex.Unlock()
	for project, trust := range i.projects {
		i.projects[project] = &projectTrust{epoch: trust.epoch + 1, generation: -1, pending: map[string]bool{"": true}}
	}
}

// current answers the project and branch when the walk's record still holds.
func (i *trustIndex) current(project uuid.UUID, branch string, walk walkStart) (*projectTrust, *branchMarks) {
	trust := i.project(project)
	if trust == nil || trust.epoch != walk.epoch {
		return nil, nil
	}
	marks, found := trust.branches[branch]
	if !found || marks.version != walk.version {
		return nil, nil
	}
	return trust, marks
}

// complete says whether the project's index answers lookups at its generation.
func (i *trustIndex) complete(project uuid.UUID) bool {
	trust := i.project(project)
	return trust != nil && len(trust.pending) == 0
}

// commits answers how many marks the index holds over all projects.
func (i *trustIndex) commits() int {
	i.mutex.Lock()
	defer i.mutex.Unlock()
	total := 0
	for _, trust := range i.projects {
		total += int(trust.total.Load())
	}
	return total
}

func (i *trustIndex) project(project uuid.UUID) *projectTrust {
	i.mutex.Lock()
	defer i.mutex.Unlock()
	return i.projects[project]
}

// evict keeps the caps after the branch's additions (B114): beyond the branch's own cap its
// oldest marks go; beyond the project's cap the oldest marks of the other protected branches go
// first, oldest first across them, never the default branch's for another branch's additions; the
// branch's own oldest go last.
func (i *trustIndex) evict(trust *projectTrust, branch string) {
	if over := len(trust.branches[branch].marks) - i.perBranch; over > 0 {
		trust.remove(branch, over)
	}
	for trust.total.Load() > int64(i.perProject) {
		oldest := ""
		var oldestTime int64
		for other, marks := range trust.branches {
			if other == branch || other == trust.defaultBranch && branch != trust.defaultBranch || len(marks.marks) == 0 {
				continue
			}
			tail := marks.marks[len(marks.marks)-1].Committed
			if oldest == "" || tail < oldestTime || tail == oldestTime && other < oldest {
				oldest, oldestTime = other, tail
			}
		}
		if oldest == "" {
			oldest = branch
		}
		trust.remove(oldest, 1)
	}
}

// prepend puts a branch's newer marks before its others.
func (t *projectTrust) prepend(branch string, marks []git.TrustMark) {
	branchMarks := t.branches[branch]
	branchMarks.marks = append(slices.Clone(marks), branchMarks.marks...)
	for index := len(marks) - 1; index >= 0; index-- { // oldest first, so the newest commit wins
		mark := marks[index]
		marking := t.trees[mark.Tree]
		if marking == nil {
			marking = map[string]*treeMark{}
			t.trees[mark.Tree] = marking
		}
		if counted, found := marking[branch]; found {
			counted.commit, counted.count = mark.Commit, counted.count+1
		} else {
			marking[branch] = &treeMark{commit: mark.Commit, count: 1}
		}
	}
	t.total.Add(int64(len(marks)))
}

// remove drops a branch's count oldest marks.
func (t *projectTrust) remove(branch string, count int) {
	branchMarks := t.branches[branch]
	count = min(count, len(branchMarks.marks))
	kept := len(branchMarks.marks) - count
	for _, mark := range branchMarks.marks[kept:] {
		marking := t.trees[mark.Tree]
		counted := marking[branch]
		if counted.count--; counted.count == 0 {
			delete(marking, branch)
			if len(marking) == 0 {
				delete(t.trees, mark.Tree)
			}
		}
	}
	branchMarks.marks = branchMarks.marks[:kept:kept]
	t.total.Add(-int64(count))
}
