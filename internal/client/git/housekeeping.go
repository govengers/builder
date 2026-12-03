package git

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/process"
)

// collectionLock is the file in a project's repository that one collection holds at a time,
// across processes (flock); its time of change is when the repository was collected last.
const collectionLock = "builder-gc.lock"

// pruneDateLayout is a date git's --prune reads exactly.
const pruneDateLayout = "2006-01-02 15:04:05 -0700"

// Projects answers the projects that have a repository under <data>/git, the one collected
// longest ago first, so a pass that stops at its limit is continued by the next one with the
// repositories it did not reach. Entries that are no repository of a project id are left out.
func (r *Repositories) Projects() ([]uuid.UUID, error) {
	entries, err := os.ReadDir(r.repositories)
	if err != nil {
		return nil, fmt.Errorf("git: list %s: %w", r.repositories, err)
	}
	type collected struct {
		project uuid.UUID
		last    time.Time
	}
	var found []collected
	for _, entry := range entries {
		name, isRepository := strings.CutSuffix(entry.Name(), ".git")
		project, err := uuid.Parse(name)
		if !isRepository || err != nil || !entry.IsDir() || project.String() != name {
			continue
		}
		var last time.Time
		if information, err := os.Stat(filepath.Join(r.Path(project), collectionLock)); err == nil {
			last = information.ModTime()
		}
		found = append(found, collected{project: project, last: last})
	}
	slices.SortStableFunc(found, func(left, right collected) int { return left.last.Compare(right.last) })
	projects := make([]uuid.UUID, 0, len(found))
	for _, entry := range found {
		projects = append(projects, entry.project)
	}
	return projects, nil
}

// RunRefs answers the runs that have a ref refs/accepted/<run id>, refs/runs/<run id> or
// refs/pins/<run id> in the project's repository; the base refs are not asked for (B68:
// housekeeping never removes them).
func (r *Repositories) RunRefs(ctx context.Context, project uuid.UUID) ([]uuid.UUID, error) {
	output, err := r.git(ctx, r.Path(project), gitCall{arguments: []string{"for-each-ref", "--format=%(refname)", acceptedRefs, runRefs, pinRefs}})
	if err != nil {
		return nil, err
	}
	var runs []uuid.UUID
	for _, ref := range strings.Fields(string(output)) {
		name := ref[strings.LastIndexByte(ref, '/')+1:]
		if run, err := uuid.Parse(name); err == nil && run.String() == name && !slices.Contains(runs, run) {
			runs = append(runs, run)
		}
	}
	return runs, nil
}

// DeleteRunRefs deletes refs/accepted/<run id>, refs/runs/<run id> and refs/pins/<run id> of
// every run in one transaction; a ref that is gone already is no error. The base refs stay (B68,
// B75).
func (r *Repositories) DeleteRunRefs(ctx context.Context, project uuid.UUID, runs []uuid.UUID) error {
	if len(runs) == 0 {
		return nil
	}
	var commands strings.Builder
	commands.WriteString("start\n")
	for _, run := range runs {
		fmt.Fprintf(&commands, "delete %s%s\ndelete %s%s\ndelete %s%s\n", acceptedRefs, run, runRefs, run, pinRefs, run)
	}
	commands.WriteString("prepare\ncommit\n")
	return r.updateRefsWithoutWaiting(ctx, project, commands.String())
}

// ExpireRetired deletes the retired base refs of the project retired before, and answers how
// many (B75).
func (r *Repositories) ExpireRetired(ctx context.Context, project uuid.UUID, before time.Time) (int, error) {
	output, err := r.git(ctx, r.Path(project), gitCall{arguments: []string{"for-each-ref", "--format=%(refname)", retiredRefs}})
	if err != nil {
		return 0, err
	}
	var commands strings.Builder
	commands.WriteString("start\n")
	expired := 0
	for _, ref := range strings.Fields(string(output)) {
		seconds, _, _ := strings.Cut(strings.TrimPrefix(ref, retiredRefs), "/")
		retiredAt, err := strconv.ParseInt(seconds, 10, 64)
		if err == nil && time.Unix(retiredAt, 0).Before(before) {
			fmt.Fprintf(&commands, "delete %s\n", ref)
			expired++
		}
	}
	if expired == 0 {
		return 0, nil
	}
	commands.WriteString("prepare\ncommit\n")
	return expired, r.updateRefsWithoutWaiting(ctx, project, commands.String())
}

// updateRefsWithoutWaiting runs a ref transaction of housekeeping that never waits for
// packed-refs.lock: intake may hold it, and housekeeping gives way (B75); the next pass tries
// again.
func (r *Repositories) updateRefsWithoutWaiting(ctx context.Context, project uuid.UUID, commands string) error {
	defer r.writingRefs(project)()
	_, err := r.git(ctx, r.Path(project), gitCall{
		configuration: []string{"core.packedRefsTimeout=0"}, arguments: []string{"update-ref", "--stdin"}, stdin: strings.NewReader(commands),
	})
	return err
}

// Pin holds the commit of a run with ref in the project's repository with refs/pins/<run id>,
// until housekeeping releases it with the run's other refs (B69, B75); model.ErrCommitNotFound
// when the repository lacks it. No collection starts while the pin is written. One that runs
// meanwhile is stopped first, its processes gone, unless a ref of the kinds housekeeping keeps
// through a collection already names the commit: a running collection deleted its refs before it
// started, so such a ref outlives it, and the commit with it. The pin is written, then the commit
// is checked once more, so a commit that passes the check is held.
func (r *Repositories) Pin(ctx context.Context, project, run uuid.UUID, commit string) error {
	if err := r.Ensure(ctx, project); err != nil {
		return err
	}
	// From here no collection starts; one that runs started, its ref deletions done, before.
	stopRunning, resume := r.collections.holdOff(project)
	defer resume()
	held, err := r.held(ctx, project, commit)
	if err != nil {
		return err
	}
	if !held {
		stopRunning()
	}
	defer r.writingRefs(project)()
	path := r.Path(project)
	if _, err := r.git(ctx, path, gitCall{arguments: []string{"update-ref", pinRefs + run.String(), commit + "^{commit}"}}); err != nil {
		if process.ExitCode(err) > 0 {
			return fmt.Errorf("pin %s: %w", commit, model.ErrCommitNotFound)
		}
		return err
	}
	if _, err := r.git(ctx, path, gitCall{arguments: []string{"cat-file", "-e", commit + "^{commit}"}}); err != nil {
		_, deleteError := r.git(ctx, path, gitCall{arguments: []string{"update-ref", "-d", pinRefs + run.String()}})
		return errors.Join(fmt.Errorf("pin %s: %w", commit, model.ErrCommitNotFound), deleteError)
	}
	return nil
}

// held says whether a ref of the project's repository names the commit itself: an accepted,
// base, retired base or pin ref.
func (r *Repositories) held(ctx context.Context, project uuid.UUID, commit string) (bool, error) {
	output, err := r.git(ctx, r.Path(project), gitCall{arguments: []string{
		"for-each-ref", "--count=1", "--format=%(refname)", "--points-at=" + commit, acceptedRefs, baseRefs, retiredRefs, pinRefs,
	}})
	if err != nil {
		if process.ExitCode(err) > 0 {
			return false, nil // not an object of this repository: the pin finds that out
		}
		return false, err
	}
	return strings.TrimSpace(string(output)) != "", nil
}

// Collect packs the project's repository and prunes the objects no ref reaches that are older
// than expire (git gc --prune=<expire>, B75), packs its refs in a step of its own, and answers
// by how many bytes the repository shrank. The grace before expire keeps every object a push in
// flight or a workspace's fetch may still need. gc runs in a process group of its own, which is
// killed whole and gone before the collection ends. One collection runs per repository at a
// time, across processes: a repository whose lock another holds answers model.ErrConflict at
// once, it is never waited for; so does one a pin is being written in, and a pin stops a
// collection that runs (Pin).
func (r *Repositories) Collect(ctx context.Context, project uuid.UUID, expire time.Time) (int64, error) {
	var freed int64
	err := r.exclusively(ctx, project, func(ctx context.Context, path string) error {
		r.removeStaleRefLock(project)
		before, err := treeBytes(ctx, path)
		if err != nil {
			return err
		}
		_, err = r.git(ctx, path, gitCall{
			// No detaching, no gc of its own afterwards, no ref packing: pack-refs holds
			// packed-refs.lock, which an accept needs; reflogs are off in a bare repository.
			configuration: []string{"gc.autoDetach=false", "gc.auto=0", "gc.packRefs=false"},
			arguments:     []string{"gc", "--quiet", "--prune=" + expire.UTC().Format(pruneDateLayout)}, ownGroup: true,
		})
		if err != nil {
			return err
		}
		r.packRefs(ctx, project)
		now := time.Now()
		if err := os.Chtimes(filepath.Join(path, collectionLock), now, now); err != nil {
			return fmt.Errorf("git: record the collection of %s: %w", project, err)
		}
		after, err := treeBytes(ctx, path)
		freed = max(0, before-after)
		return err
	})
	return freed, err
}

// exclusively runs work on the project's repository as its one collection: none other runs in
// this process (a pin stops it, and none starts while a pin is written) nor in another (an
// flock of collectionLock); model.ErrConflict at once when the repository is busy, never a wait.
// work's processes are gone before the lock is released.
func (r *Repositories) exclusively(ctx context.Context, project uuid.UUID, work func(ctx context.Context, path string) error) error {
	running, finish, err := r.collections.begin(ctx, project)
	if err != nil {
		return err
	}
	defer finish()
	path := r.Path(project)
	lock, err := os.OpenFile(filepath.Join(path, collectionLock), os.O_RDWR|os.O_CREATE, 0o640) //nolint:gosec // G304: the path is builder's own
	if err != nil {
		return fmt.Errorf("git: open the collection lock of %s: %w", project, err)
	}
	defer func() { _ = lock.Close() }() // the lock is released before, explicitly
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return fmt.Errorf("git: another collection of %s runs: %w", project, model.ErrConflict)
		}
		return fmt.Errorf("git: lock the collection of %s: %w", project, err)
	}
	// An explicit unlock, not the close alone: a process forked meanwhile holds a copy of the
	// descriptor until it executes its program, and the lock would live on with that copy.
	defer func() { _ = syscall.Flock(int(lock.Fd()), syscall.LOCK_UN) }() // a closed descriptor's lock is gone anyway
	err = work(running, path)
	if err != nil && running.Err() != nil && ctx.Err() == nil {
		return fmt.Errorf("git: a pin stopped the collection of %s: %w", project, errors.Join(model.ErrConflict, model.ErrInterrupted))
	}
	return err
}

// packRefs packs the refs without waiting for packed-refs.lock: intake may hold it, and
// housekeeping gives way; a pack that did not happen is tried by the next collection. A pack the
// end of ctx killed may leave packed-refs.lock behind, which is removed once no ref writer runs.
func (r *Repositories) packRefs(ctx context.Context, project uuid.UUID) {
	done := r.writingRefs(project)
	_, err := r.git(ctx, r.Path(project), gitCall{
		configuration: []string{"core.packedRefsTimeout=0"}, arguments: []string{"pack-refs", "--all", "--prune"}, ownGroup: true,
	})
	done()
	if err != nil && ctx.Err() != nil {
		r.removeStaleRefLock(project)
	}
}

// writingRefs registers a git process of the project that may take packed-refs.lock, until the
// returned function is called. Writers never wait for each other here: git's own locks order
// them.
func (r *Repositories) writingRefs(project uuid.UUID) func() {
	writers := r.refWritersOf(project)
	writers.RLock()
	return writers.RUnlock
}

func (r *Repositories) refWritersOf(project uuid.UUID) *sync.RWMutex {
	writers, _ := r.refWriters.LoadOrStore(project, &sync.RWMutex{})
	return writers.(*sync.RWMutex) //nolint:forcetypeassert // the map holds these mutexes only
}

// staleRefLockAge is how old a packed-refs.lock must be before housekeeping takes it for stale:
// a git process holds it for milliseconds, and a git process of a server that crashed, which
// this server's registry does not know, has ended long before (B75).
const staleRefLockAge = 10 * time.Minute

// removeStaleRefLock removes a packed-refs.lock that a git process killed with its group left
// behind, so ref deletions do not fail on it for good (B75). It does so only when no git process
// of this server that may hold the lock runs (the one server of the data directory is the only
// writer of its repositories) and the lock is older than staleRefLockAge. Otherwise the lock may
// be held, and the next collection looks again.
func (r *Repositories) removeStaleRefLock(project uuid.UUID) {
	writers := r.refWritersOf(project)
	if !writers.TryLock() {
		return
	}
	defer writers.Unlock()
	lock := filepath.Join(r.Path(project), "packed-refs.lock")
	if information, err := os.Lstat(lock); err == nil && time.Since(information.ModTime()) > staleRefLockAge {
		_ = os.Remove(lock) // gone meanwhile: nothing to remove
	}
}

// BrokenRefs answers the base, retired base and pin refs of the project whose objects are missing:
// a repack that read the objects' times before an accept wrote a base it already held drops it
// (B75), and a repository with such a ref cannot be collected.
func (r *Repositories) BrokenRefs(ctx context.Context, project uuid.UUID) ([]model.BrokenRef, error) {
	path := r.Path(project)
	output, err := r.git(ctx, path, gitCall{arguments: []string{"for-each-ref", "--format=%(objectname) %(refname)", baseRefs, retiredRefs, pinRefs}})
	if err != nil {
		return nil, err
	}
	refs := map[string][]string{}
	var objects strings.Builder
	for line := range strings.Lines(string(output)) {
		object, ref, _ := strings.Cut(strings.TrimSpace(line), " ")
		if object == "" {
			continue
		}
		refs[object] = append(refs[object], ref)
		objects.WriteString(object + "\n")
	}
	if len(refs) == 0 {
		return nil, nil
	}
	checked, err := r.git(ctx, path, gitCall{arguments: []string{"cat-file", "--batch-check=%(objectname) %(objecttype)"}, stdin: strings.NewReader(objects.String())})
	if err != nil {
		return nil, err
	}
	var broken []model.BrokenRef
	for line := range strings.Lines(string(checked)) {
		object, verdict, _ := strings.Cut(strings.TrimSpace(line), " ")
		if verdict != "missing" {
			continue
		}
		for _, ref := range refs[object] {
			name := ref[strings.LastIndexByte(ref, '/')+1:]
			run, err := uuid.Parse(name)
			if err != nil {
				run = uuid.Nil
			}
			broken = append(broken, model.BrokenRef{Name: ref, Object: object, Run: run, Base: !strings.HasPrefix(ref, pinRefs)})
		}
	}
	return broken, nil
}

// RewriteBase writes P(T) of tree again for a broken base ref: P(T) is the tree's alone (B67),
// so the same bytes give the same id. model.ErrNotFound when the tree is gone or its P(T) is not
// the ref's object.
func (r *Repositories) RewriteBase(ctx context.Context, project uuid.UUID, broken model.BrokenRef, tree string) error {
	path := r.Path(project)
	if _, err := r.git(ctx, path, gitCall{arguments: []string{"cat-file", "-e", tree + "^{tree}"}}); err != nil {
		return fmt.Errorf("rewrite %s: the tree %s: %w", broken.Name, tree, model.ErrNotFound)
	}
	written, err := r.writeBase(ctx, path, tree)
	if err != nil {
		return err
	}
	if written != broken.Object {
		return fmt.Errorf("rewrite %s: the tree's P(T) is %s, not %s: %w", broken.Name, written, broken.Object, model.ErrNotFound)
	}
	return nil
}

// DropRef deletes a broken ref that cannot be mended, so the repository can be collected.
func (r *Repositories) DropRef(ctx context.Context, project uuid.UUID, broken model.BrokenRef) error {
	return r.updateRefsWithoutWaiting(ctx, project, "start\ndelete "+broken.Name+"\nprepare\ncommit\n")
}

// PackCount answers how many packs the project's repository holds: every push lands as one
// (receive.unpackLimit=1, B75).
func (r *Repositories) PackCount(project uuid.UUID) (int, error) {
	packs, err := filepath.Glob(filepath.Join(r.Path(project), "objects", "pack", "*.pack"))
	if err != nil {
		return 0, fmt.Errorf("git: count the packs of %s: %w", project, err)
	}
	return len(packs), nil
}

// Consolidate merges the project's packs geometrically (git repack -d --geometric=2), without
// pruning anything, under the same rules as a collection: one at a time per repository across
// processes, in a process group of its own, stopped by a pin; model.ErrConflict when the
// repository is busy (B75).
func (r *Repositories) Consolidate(ctx context.Context, project uuid.UUID) error {
	return r.exclusively(ctx, project, func(ctx context.Context, path string) error {
		_, err := r.git(ctx, path, gitCall{arguments: []string{"repack", "-d", "-q", "--geometric=2"}, ownGroup: true})
		return err
	})
}

// collections are the collections and the pins of every project's repository in this process.
type collections struct {
	mutex    sync.Mutex
	projects map[uuid.UUID]*collection
}

// collection is one project's: the pins being written and the collection that runs, if any.
type collection struct {
	pins    int
	stop    context.CancelFunc
	stopped chan struct{} // closed when the collection that runs ended
}

func (c *collections) of(project uuid.UUID) *collection {
	current, found := c.projects[project]
	if !found {
		current = &collection{}
		c.projects[project] = current
	}
	return current
}

// begin starts a collection of the project unless one runs or a pin is being written; finish
// ends it.
func (c *collections) begin(ctx context.Context, project uuid.UUID) (context.Context, func(), error) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	current := c.of(project)
	if current.pins > 0 || current.stop != nil {
		return nil, nil, fmt.Errorf("git: the repository of %s is busy: %w", project, model.ErrConflict)
	}
	collecting, stop := context.WithCancel(ctx)
	current.stop, current.stopped = stop, make(chan struct{})
	return collecting, func() {
		stop()
		c.mutex.Lock()
		defer c.mutex.Unlock()
		close(current.stopped)
		current.stop, current.stopped = nil, nil
		c.release(project, current)
	}, nil
}

// holdOff holds off every new collection of the project until resume; stopRunning stops the
// one that ran when holdOff was called and waits until it ended.
func (c *collections) holdOff(project uuid.UUID) (stopRunning, resume func()) {
	c.mutex.Lock()
	current := c.of(project)
	current.pins++
	stop, stopped := current.stop, current.stopped
	c.mutex.Unlock()
	stopRunning = func() {
		if stop != nil {
			stop()
			<-stopped
		}
	}
	return stopRunning, func() {
		c.mutex.Lock()
		defer c.mutex.Unlock()
		current.pins--
		c.release(project, current)
	}
}

// release forgets a project with neither pin nor collection; the caller holds the mutex.
func (c *collections) release(project uuid.UUID, current *collection) {
	if current.pins == 0 && current.stop == nil {
		delete(c.projects, project)
	}
}

// treeBytes adds up the sizes of the files under path without following a link; it stops when
// ctx ends.
func treeBytes(ctx context.Context, path string) (int64, error) {
	var total int64
	err := filepath.WalkDir(path, func(_ string, entry fs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil // removed while it was walked: a repack replaces its packs
			}
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.Type().IsRegular() {
			if information, err := entry.Info(); err == nil {
				total += information.Size()
			}
		}
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("git: measure %s: %w", path, err)
	}
	return total, nil
}
