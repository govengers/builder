package git

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
)

// The window of B117.
const (
	// collectedStamp is the file a window touches when it ran to its end: its time orders the
	// repositories of a pass, the oldest first.
	collectedStamp = "builder-collected"
	// collectionGrace is the age below which no object goes: the time of its loose file, its pack
	// or its cruft entry.
	collectionGrace = "2.hours.ago"
)

// Collect runs one window of the project's repository (B117): B75's consolidation lock without
// waiting, the gate exclusive (new holds wait), the lock exclusive within the drain, then, under
// the exclusive lock so nothing changes the repository between its measure and its use, the refs
// checked and the room admitted, then the leftovers of any age, a cruft repack and a prune with
// the grace, in a process group of its own that gets the three exclusive descriptors and is killed and
// drained at the window's bound or the end of ctx. The leftovers of a group that did not finish go
// again before gate and lock open. All of it ends by the end the window notes for a push it turns
// away (WindowEnd); a window that no longer fits before it is not reached.
func (r *Repositories) Collect(ctx context.Context, project uuid.UUID, options model.CollectOptions) model.Collection {
	path := r.Path(project)
	if _, err := os.Stat(filepath.Join(path, "objects", "info", "alternates")); err == nil {
		return model.Collection{Result: model.CollectionFailed, Reason: errors.New("the repository borrows objects (objects/info/alternates); it is not collected")}
	}
	consolidation, err := openLockFile(filepath.Join(path, consolidationLock))
	if err != nil {
		return model.Collection{Result: model.CollectionFailed, Reason: err}
	}
	defer closeLock(consolidation)
	if err := takeLock(ctx, consolidation, syscall.LOCK_EX, false); err != nil {
		return failedOrBusy(err, "a consolidation runs")
	}
	// The window's end at the latest, which a push it turns away is promised (B117): its drain,
	// its bound from the pack bytes its files hold now, the checks before it and the measure
	// after it. Everything that holds the gate or the lock ends by it.
	packBytes, err := r.PackBytes(project)
	if err != nil {
		return model.Collection{Result: model.CollectionFailed, Reason: err}
	}
	end, forget := r.noteWindow(project, options.Drain+options.Bound(packBytes)+checkCommands*r.checkWait+measureTimeout)
	defer forget()
	exclusiveContext, cancel := context.WithDeadline(ctx, end)
	defer cancel()
	closed, drained, err := r.closeRepository(exclusiveContext, path, options.Drain)
	if err != nil {
		return failedOrBusy(err, "work in flight past the drain")
	}
	defer closeLock(closed.gate)
	defer closeLock(closed.lock)
	closed.consolidation, closed.end = consolidation, end
	collection := model.Collection{Drain: drained}
	r.collectClosed(ctx, project, options, closed, &collection)
	if collection.Result == model.CollectionCollected && r.publisher != nil {
		r.publisher.ProjectCollected(project)
	}
	return collection
}

// collectClosed is the window once its repository is closed, by closed.end, the end it promised:
// the refs checked, the measure, the admission, which gives the repository back as not reached
// when the window's bound from that measure and the measure after it no longer fit before the
// end, then the collection and the measure after it. A window of its own (options.MayMoveEnd)
// moves the end later once instead, from that measure (B117). The checks before the window hold
// the repository exclusive: each command bounded on its own (checkTimeout).
func (r *Repositories) collectClosed(outer context.Context, project uuid.UUID, options model.CollectOptions, closed exclusive, collection *model.Collection) {
	path := r.Path(project)
	ctx, cancelEnd := context.WithDeadline(outer, closed.end)
	defer cancelEnd()
	var err error
	if err := r.checkRefs(ctx, path); err != nil {
		collection.Result, collection.Reason = model.CollectionDangling, err
		if !errors.Is(err, errDangling) {
			collection.Result = model.CollectionFailed
		}
		return
	}
	measuring, cancel := context.WithTimeout(ctx, r.checkWait)
	defer cancel()
	if collection.Before, err = r.countObjects(measuring, path); err != nil {
		collection.Result, collection.Reason = model.CollectionFailed, err
		return
	}
	bound := options.Bound(collection.Before.PackBytes)
	if time.Until(closed.end) < bound+measureTimeout {
		if !options.MayMoveEnd {
			collection.Result = model.CollectionNotReached
			collection.Reason = fmt.Errorf("%w: a window of %s and its measure no longer end by %s", model.ErrNoTime, bound, closed.end.UTC().Format(time.RFC3339))
			return
		}
		// Only ever later: a push refused before retries at the old end, is refused again with
		// this one, later than its attempt's start, and waits again.
		moved, _ := r.noteWindow(project, bound+measureTimeout)
		cancelEnd()
		ctx, cancelEnd = context.WithDeadline(outer, moved)
		defer cancelEnd()
	}
	release, err := options.Admit(ctx, collection.Before.PackBytes, collection.Before.Objects)
	if err != nil {
		collection.Result, collection.Reason = admissionResult(err), err
		return
	}
	defer release()
	began := time.Now()
	collection.Result, collection.Reason = r.collect(ctx, path, bound, closed)
	collection.Window = time.Since(began)
	release() // the repack's room is free again; the measure needs none
	collection.After, collection.AfterError = r.measureAfter(ctx, path)
}

// admissionResult is the result of a window its admission refused: not reached when it no longer
// fits, no room, or failed.
func admissionResult(err error) model.CollectionResult {
	switch {
	case errors.Is(err, model.ErrNoTime):
		return model.CollectionNotReached
	case errors.Is(err, model.ErrNoRoom):
		return model.CollectionNoRoom
	default:
		return model.CollectionFailed
	}
}

// checkTimeout bounds each command of the checks before a window (the refs' listing, their
// check, the measure), and measureTimeout the measure after it: all hold the repository
// exclusive.
const (
	checkTimeout   = 10 * time.Second
	checkCommands  = 3 // for-each-ref, cat-file and count-objects
	measureTimeout = 10 * time.Second
)

// measureAfter measures the repository after its window, within measureTimeout and only while the
// window's context lives: a window whose context ended (its fence, a stop) gives the repository
// back at once, unmeasured. An unmeasured repository answers why.
func (r *Repositories) measureAfter(ctx context.Context, path string) (model.ObjectCounts, error) {
	if err := ctx.Err(); err != nil {
		return model.ObjectCounts{}, fmt.Errorf("not measured after the window, its context ended: %w", err)
	}
	measuring, cancel := context.WithTimeout(ctx, measureTimeout)
	defer cancel()
	after, err := r.countObjects(measuring, path)
	if err != nil {
		return model.ObjectCounts{}, fmt.Errorf("the measure after the window: %w", err)
	}
	return after, nil
}

// failedOrBusy is a window that could not start: busy when a lock was held, failed otherwise.
func failedOrBusy(err error, busy string) model.Collection {
	if errors.Is(err, model.ErrObjectsCollected) || errors.Is(err, context.DeadlineExceeded) {
		return model.Collection{Result: model.CollectionBusy, Reason: fmt.Errorf("%s: %w", busy, err)}
	}
	return model.Collection{Result: model.CollectionFailed, Reason: err}
}

// closeLock gives a lock back and closes its file: unlocked first, since a process forked
// meanwhile holds a copy of the descriptor until it executes its program.
func closeLock(file *os.File) {
	_ = syscall.Flock(int(file.Fd()), syscall.LOCK_UN)
	_ = file.Close()
}

// exclusive are a repository's gate and lock, held exclusive by a window, B75's consolidation lock
// it holds besides, and the end it promised.
type exclusive struct {
	gate, lock, consolidation *os.File
	end                       time.Time
}

// closeRepository takes the gate and then the lock exclusive, the lock within drain; it answers
// both files and how long the drain took.
func (r *Repositories) closeRepository(ctx context.Context, path string, drain time.Duration) (exclusive, time.Duration, error) {
	began := time.Now()
	draining, cancel := context.WithTimeout(ctx, drain)
	defer cancel()
	gate, err := openLockFile(filepath.Join(path, collectionGate))
	if err != nil {
		return exclusive{}, 0, err
	}
	if err := waitForLock(draining, gate, syscall.LOCK_EX); err != nil {
		closeLock(gate)
		return exclusive{}, 0, err
	}
	lock, err := openLockFile(filepath.Join(path, collectionLock))
	if err != nil {
		closeLock(gate)
		return exclusive{}, 0, err
	}
	if err := waitForLock(draining, lock, syscall.LOCK_EX); err != nil {
		closeLock(lock)
		closeLock(gate)
		return exclusive{}, 0, err
	}
	return exclusive{gate: gate, lock: lock}, time.Since(began), nil
}

// errDangling is a ref that names an object the repository lacks: a repack and a prune would fail
// on it forever (B117).
var errDangling = errors.New("a ref names a missing object")

// checkRefs checks that every ref names an object the repository holds, each command within
// checkTimeout.
func (r *Repositories) checkRefs(ctx context.Context, path string) error {
	listing, cancel := context.WithTimeout(ctx, r.checkWait)
	defer cancel()
	var objects strings.Builder
	names := map[string]string{}
	err := r.lines(listing, path, gitCall{arguments: []string{"for-each-ref", "--format=%(objectname) %(refname)"}}, func(line []byte) error {
		if object, name, found := strings.Cut(string(line), " "); found {
			objects.WriteString(object + "\n")
			names[object] = name
		}
		return nil
	})
	if err != nil {
		return err
	}
	if objects.Len() == 0 {
		return nil
	}
	checking, cancelCheck := context.WithTimeout(ctx, r.checkWait)
	defer cancelCheck()
	return r.lines(checking, path, gitCall{arguments: []string{"cat-file", "--batch-check=%(objectname)"}, stdin: strings.NewReader(objects.String())}, func(line []byte) error {
		if object, missing := strings.CutSuffix(string(line), " missing"); missing {
			return fmt.Errorf("%w: %s names %s", errDangling, names[object], object)
		}
		return nil
	})
}

// countObjects reads the repository's objects with `git count-objects -v`.
func (r *Repositories) countObjects(ctx context.Context, path string) (model.ObjectCounts, error) {
	output, err := r.git(ctx, path, gitCall{arguments: []string{"count-objects", "-v"}})
	if err != nil {
		return model.ObjectCounts{}, err
	}
	values := map[string]int64{}
	scanner := bufio.NewScanner(bytes.NewReader(output))
	for scanner.Scan() {
		if name, value, found := strings.Cut(scanner.Text(), ": "); found {
			values[name], _ = strconv.ParseInt(value, 10, 64)
		}
	}
	return model.ObjectCounts{PackBytes: values["size-pack"] * 1024, Packs: values["packs"], Objects: values["count"] + values["in-pack"]}, nil
}

// collect is the window's work in its process group, within bound. The group inherits the gate,
// the lock and B75's consolidation lock, so a server that dies mid-window leaves the repository
// exclusive and unconsolidated until the group ended.
func (r *Repositories) collect(ctx context.Context, path string, bound time.Duration, closed exclusive) (model.CollectionResult, error) {
	working, cancel := context.WithTimeout(ctx, bound)
	defer cancel()
	finished := false
	defer func() {
		if !finished {
			_ = removeLeftovers(ctx, path) // a group that did not finish left its temporaries
		}
	}()
	if err := removeLeftovers(ctx, path); err != nil {
		return model.CollectionFailed, err
	}
	held := []*os.File{closed.gate, closed.lock, closed.consolidation}
	steps := []gitCall{
		{
			configuration: []string{"pack.threads=1", "pack.windowMemory=256m"},
			arguments:     []string{"repack", "-d", "-q", "--cruft", "--cruft-expiration=" + collectionGrace}, ownGroup: true, extraFiles: held,
		},
		{arguments: []string{"prune", "--expire=" + collectionGrace}, ownGroup: true, extraFiles: held},
	}
	for _, step := range steps {
		if _, err := r.git(working, path, step); err != nil {
			if errors.Is(working.Err(), context.DeadlineExceeded) && ctx.Err() == nil {
				return model.CollectionTimedOut, fmt.Errorf("the window ran into its bound of %s: %w", bound, err)
			}
			return model.CollectionFailed, err
		}
	}
	finished = true
	now := time.Now()
	stamp := filepath.Join(path, collectedStamp)
	if err := os.Chtimes(stamp, now, now); errors.Is(err, os.ErrNotExist) {
		err = os.WriteFile(stamp, nil, 0o644) //nolint:gosec // G306: a stamp, readable like git's own files
		if err != nil {
			return model.CollectionFailed, err
		}
	} else if err != nil {
		return model.CollectionFailed, err
	}
	return model.CollectionCollected, nil
}

// removeLeftovers removes what a receive or a pack write that died left, whatever its age: no hold
// and no repack is alive in a window (B117). A `.keep` goes only when receive-pack wrote it. It
// stops when ctx ends, the end the window promised (what stays goes with the next window), and
// reads no file that could block it: a `.keep` that is no regular file stays.
func removeLeftovers(ctx context.Context, path string) error {
	return leftoverRemover{open: openDirectory}.remove(ctx, path)
}

// leftoverRemover removes a repository's leftovers, opening each directory it reads with open
// (openDirectory; a test's own opener for a file system that reorders a directory).
type leftoverRemover struct {
	open func(path string) (directoryReader, error)
}

func (l leftoverRemover) remove(ctx context.Context, path string) error {
	objects := filepath.Join(path, "objects")
	quarantines, err := filepath.Glob(filepath.Join(objects, "tmp_objdir-incoming-*"))
	if err != nil {
		return err
	}
	temporaries := []string{}
	for _, pattern := range []string{"tmp_*", ".tmp-*"} {
		found, err := filepath.Glob(filepath.Join(objects, "pack", pattern))
		if err != nil {
			return err
		}
		temporaries = append(temporaries, found...)
	}
	orphans, err := orphanPacks(filepath.Join(objects, "pack"), time.Now().Add(-leftoverPackGrace))
	if err != nil {
		return err
	}
	temporaries = append(temporaries, orphans...)
	keeps, err := filepath.Glob(filepath.Join(objects, "pack", "*.keep"))
	if err != nil {
		return err
	}
	for _, keep := range keeps {
		if err := ctx.Err(); err != nil {
			return err
		}
		if writtenByReceivePack(keep) {
			temporaries = append(temporaries, keep)
		}
	}
	var failures []error
	for _, entry := range append(quarantines, temporaries...) {
		if err := l.removeTree(ctx, entry); err != nil {
			if ctx.Err() != nil {
				return errors.Join(append(failures, err)...)
			}
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
}

// leftoverPackGrace is the age past which a pack without its index is a leftover: a mirror's
// import that died between the pack's link and its index's (B111), never one being written, which
// takes far less than B117's grace.
const leftoverPackGrace = 2 * time.Hour

// orphanPacks are the packs without their index older than before, with their reverse indexes: git
// sees a pack by its index, so nothing else removes them.
func orphanPacks(directory string, before time.Time) ([]string, error) {
	packs, err := filepath.Glob(filepath.Join(directory, "pack-*.pack"))
	if err != nil {
		return nil, err
	}
	var orphans []string
	for _, pack := range packs {
		base := strings.TrimSuffix(pack, ".pack")
		if _, err := os.Stat(base + ".idx"); !errors.Is(err, fs.ErrNotExist) {
			continue
		}
		information, err := os.Lstat(pack)
		if err != nil || !information.Mode().IsRegular() || information.ModTime().After(before) {
			continue
		}
		orphans = append(orphans, pack)
		if _, err := os.Lstat(base + ".rev"); err == nil {
			orphans = append(orphans, base+".rev")
		}
	}
	return orphans, nil
}

// removeTree removes path and everything below it, checking ctx before each entry: a quarantine
// of many files stops at the end the window promised, what is left goes with the next window.
func (l leftoverRemover) removeTree(ctx context.Context, path string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if info.IsDir() {
		if err := l.removeEntries(ctx, path); err != nil {
			return err
		}
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

// removeBatch is how many entries of a directory removeEntries reads at a time: a whole listing
// of a large quarantine is a read no context can cut (tens of milliseconds for 30 000 files, many
// times that on a loaded host).
const removeBatch = 256

// directoryReader is an open directory as removeEntries reads it.
type directoryReader interface {
	ReadDir(count int) ([]os.DirEntry, error)
	Close() error
}

// openDirectory opens a directory for removeEntries.
func openDirectory(path string) (directoryReader, error) {
	return os.Open(path) //nolint:gosec // G304: a leftover of the repository's own object directory
}

// removeEntries removes everything below the directory path, its entries read a batch at a time.
// The directory is opened again for every batch, as os.RemoveAll does: a file system may reorder
// a directory whose entries are removed, so reading on with the same descriptor can skip some,
// and the directory's own removal would then fail as not empty (golang/go#20841).
func (l leftoverRemover) removeEntries(ctx context.Context, path string) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		entries, err := l.readBatch(path)
		if err != nil {
			return err
		}
		if len(entries) == 0 {
			return nil
		}
		for _, entry := range entries {
			if err := l.removeTree(ctx, filepath.Join(path, entry.Name())); err != nil {
				return err
			}
		}
	}
}

// readBatch reads up to removeBatch entries of the directory path from its start, none at its end.
func (l leftoverRemover) readBatch(path string) ([]os.DirEntry, error) {
	directory, err := l.open(path)
	if err != nil {
		return nil, err
	}
	entries, err := directory.ReadDir(removeBatch)
	closeError := directory.Close()
	if errors.Is(err, io.EOF) {
		err = nil
	}
	return entries, errors.Join(err, closeError)
}

// writtenByReceivePack says whether the `.keep` at path is receive-pack's: a regular file whose
// content begins with "receive-pack ", read without blocking.
func writtenByReceivePack(path string) bool {
	info, err := os.Lstat(path) //nolint:gosec // G703: a .keep of the pack directory
	if err != nil || !info.Mode().IsRegular() {
		return false
	}
	file, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0) //nolint:gosec // G304: the repository's own pack directory
	if err != nil {
		return false
	}
	defer func() { _ = file.Close() }()
	prefix := []byte("receive-pack ")
	content := make([]byte, len(prefix))
	read, err := io.ReadFull(file, content)
	return err == nil && read == len(prefix) && bytes.Equal(content, prefix)
}

// PackBytes answers the bytes of the project's packs from their files, the measure a pass plans
// its windows by (B117).
func (r *Repositories) PackBytes(project uuid.UUID) (int64, error) {
	packs, err := filepath.Glob(filepath.Join(r.Path(project), "objects", "pack", "*.pack"))
	if err != nil {
		return 0, err
	}
	var total int64
	for _, pack := range packs {
		info, err := os.Stat(pack)
		if err != nil {
			continue // gone with a consolidation meanwhile
		}
		total += info.Size()
	}
	return total, nil
}

// CollectedAt answers when the project's repository's last window ran to its end, the zero time
// when none did.
func (r *Repositories) CollectedAt(project uuid.UUID) time.Time {
	info, err := os.Stat(filepath.Join(r.Path(project), collectedStamp))
	if err != nil {
		return time.Time{}
	}
	return info.ModTime()
}

// noteWindow notes the end of the project's window, within from now, for WindowEnd until the
// returned function forgets it, and answers it. Whole seconds, rounded up: a push's refusal names the end in a
// header of whole seconds (B117).
func (r *Repositories) noteWindow(project uuid.UUID, within time.Duration) (time.Time, func()) {
	end := time.Now().Add(within).Truncate(time.Second).Add(time.Second)
	r.windows.Store(project, end)
	return end, func() { r.windows.Delete(project) }
}

// UncollectedSince answers since when the project's repository waits for a window that runs to its
// end: its last one's end, or, for one never collected, when it got its collection gate (Ensure,
// or its first hold). From the files, so a restart keeps it (B117's alert); the zero time when
// neither exists.
func (r *Repositories) UncollectedSince(project uuid.UUID) time.Time {
	if collected := r.CollectedAt(project); !collected.IsZero() {
		return collected
	}
	info, err := os.Stat(filepath.Join(r.Path(project), collectionGate))
	if err != nil {
		return time.Time{}
	}
	return info.ModTime()
}
