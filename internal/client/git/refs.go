package git

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
)

// packedRefsLock is the lock git takes, at the repository's root, for every ref transaction that
// deletes a ref, whether a packed-refs file exists or not. A git killed while it holds it leaves
// it behind, and every later deletion in the repository then fails after git's wait for it (B75).
const packedRefsLock = "packed-refs.lock"

// configLock is the lock git takes to write the repository's configuration (hideMirror). The
// server writes it under the refs lock too, so it is stale, and removed, as the ref locks are.
const configLock = "config.lock"

// refsLock is the file at a project repository's root whose flock fences the server's ref
// writers from the removal of stale ref locks (B75). Every git of the server that writes
// the repository's refs runs while the server holds it shared and inherits that descriptor, so a
// git that outlives its call, or its server, still holds it; a removal holds it exclusive. While
// the removal holds it, no git of the server can hold a ref lock: one found then is stale.
const refsLock = "builder-refs.lock"

// ErrRefsBusy is a removal of stale ref locks that did not get the repository's refs
// lock: a git of the server that writes refs, or one that outlived its server, holds it.
var ErrRefsBusy = errors.New("git: a git that writes the repository's refs is alive")

// recoveryWait bounds a failed ref write's wait for the repository's refs lock (gitWritingRefs,
// recoverPush). The exclusive lock is polled and has no place in a queue: pushes back to back, or
// one slow upload (receive-pack holds the shared lock for all of it), can keep a recovery out for
// as long as they last. The write then fails with ErrRefsBusy beside git's error, and its caller
// tries again; that is safe (nothing removed under a live writer) and heals at the next attempt
// that gets the lock.
const recoveryWait = 10 * time.Second

// StaleRefLocks are the lock files a removal took away: how many, and the age of the oldest by
// its modification time, for the report only.
type StaleRefLocks struct {
	Files  int
	Oldest time.Duration
}

// RemoveStaleRefLocks removes, while it holds the repository's refs lock exclusive (refsLock),
// every lock a killed ref transaction or configuration write leaves: packed-refs.lock and
// config.lock at the repository's root and every *.lock below refs/. While the exclusive lock is held, no git of the server, and none that
// outlived one, holds any of them, whatever their age. within bounds the wait for the refs lock;
// zero takes it only if it is free at once. A busy lock is ErrRefsBusy. within bounds that wait
// only, not the walk after it, which took under 40 ms for 20,000 loose refs.
func (r *Repositories) RemoveStaleRefLocks(ctx context.Context, project uuid.UUID, within time.Duration) (StaleRefLocks, error) {
	return removeStaleRefLocks(ctx, r.Path(project), within)
}

func removeStaleRefLocks(ctx context.Context, repository string, within time.Duration) (StaleRefLocks, error) {
	exclusive, err := lockRefs(ctx, repository, syscall.LOCK_EX, within)
	if err != nil {
		return StaleRefLocks{}, err
	}
	defer closeRefsLock(exclusive)
	root, err := os.OpenRoot(repository)
	if err != nil {
		return StaleRefLocks{}, fmt.Errorf("git: open %s: %w", repository, err)
	}
	defer func() { _ = root.Close() }() // read and removals done
	var removed StaleRefLocks
	now := time.Now()
	// Every name is inspected with Lstat and removed itself: a link goes, never its target, and
	// os.Root keeps every path inside the repository.
	remove := func(name string) error {
		information, err := root.Lstat(name)
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("git: inspect %s: %w", name, err)
		}
		if err := root.Remove(name); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("git: remove %s in %s: %w", name, repository, err)
		}
		removed.Files++
		removed.Oldest = max(removed.Oldest, now.Sub(information.ModTime()))
		return nil
	}
	failures := []error{remove(packedRefsLock), remove(configLock)}
	// WalkDir follows a link at its starting path: refs/ itself must be a directory, not a link,
	// or nothing below it is touched.
	if information, err := root.Lstat("refs"); err == nil && !information.IsDir() {
		return removed, errors.Join(append(failures, fmt.Errorf("git: %s/refs is no directory (%s); no lock below it removed", repository, information.Mode().Type()))...)
	}
	err = fs.WalkDir(root.FS(), "refs", func(name string, entry fs.DirEntry, err error) error {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		if !entry.IsDir() && strings.HasSuffix(entry.Name(), ".lock") {
			failures = append(failures, remove(name))
		}
		return nil
	})
	return removed, errors.Join(append(failures, err)...)
}

// lockRefs takes the repository's refs lock as how says: within zero takes it once, else waits
// at most within (and while ctx lives); a lock held elsewhere is ErrRefsBusy.
func lockRefs(ctx context.Context, repository string, how int, within time.Duration) (*os.File, error) {
	file, err := openLockFile(filepath.Join(repository, refsLock))
	if err != nil {
		return nil, err
	}
	if within == 0 {
		err = syscall.Flock(int(file.Fd()), how|syscall.LOCK_NB)
	} else {
		waiting, cancel := context.WithTimeout(ctx, within)
		err = waitForLock(waiting, file, how)
		cancel()
	}
	switch {
	case err == nil:
		return file, nil
	case errors.Is(err, syscall.EWOULDBLOCK), errors.Is(err, errLockHeld) && ctx.Err() == nil:
		err = fmt.Errorf("%w: %s", ErrRefsBusy, repository)
	}
	_ = file.Close()
	return nil, err
}

// closeRefsLock lets the refs lock go: unlocked before the close, since a process forked meanwhile
// holds a copy of the descriptor until it executes its program.
func closeRefsLock(file *os.File) {
	_ = syscall.Flock(int(file.Fd()), syscall.LOCK_UN)
	_ = file.Close()
}

// gitWritingRefs runs a git that writes the refs of call.refs while the server holds the
// repository's refs lock shared and git inherits it. A write that fails on a lock that exists
// (git's "File exists" for packed-refs.lock or a ref's lock) is recovered once: the shared lock is
// let go first (never upgraded in place), the stale locks are removed under the exclusive one,
// bounded by recoveryWait, and the write runs again, when its input can be read again (a write
// whose input cannot is not run again). The removal is on the unit of work's wide event.
func (r *Repositories) gitWritingRefs(ctx context.Context, directory string, call gitCall) ([]byte, error) {
	output, err := r.gitSharingRefs(ctx, directory, call)
	if err == nil || ctx.Err() != nil || !lockedOut(err) {
		return output, err
	}
	input, rewindable := call.stdin.(io.Seeker)
	if call.stdin != nil && !rewindable {
		return output, err
	}
	removeError := r.recoverRefLocks(ctx, call.refs)
	if removeError != nil {
		return output, errors.Join(err, removeError)
	}
	if input != nil {
		if _, seekError := input.Seek(0, io.SeekStart); seekError != nil {
			return output, errors.Join(err, seekError)
		}
	}
	return r.gitSharingRefs(ctx, directory, call)
}

// gitSharingRefs runs the git while the server holds the repository's refs lock shared, waiting
// for it while ctx lives (a removal holds it exclusive for a moment only), and hands the
// descriptor to git: a git that outlives this call keeps it until it exits. A ref writer is ended
// with SIGTERM when ctx ends, never killed mid-transaction: git then removes its own lock files,
// and only a kill of git itself leaves stale ones (B75).
func (r *Repositories) gitSharingRefs(ctx context.Context, directory string, call gitCall) ([]byte, error) {
	shared, err := openLockFile(filepath.Join(call.refs, refsLock))
	if err != nil {
		return nil, err
	}
	// Closed, never unlocked: the lock belongs to the open file, which git inherits, so an unlock
	// here would take it from a git that outlives this call.
	defer func() { _ = shared.Close() }()
	if err := waitForLock(ctx, shared, syscall.LOCK_SH); err != nil {
		return nil, fmt.Errorf("git: share the refs lock of %s: %w", call.refs, err)
	}
	call.extraFiles = append(call.extraFiles, shared)
	call.interrupt = true
	return r.run(ctx, directory, call)
}

// lockedOut says whether a ref write failed on a lock that exists: git's "File exists" for a lock
// it could not create (C locale, isolatedEnvironment), packed-refs.lock's and config.lock's
// included. A write that failed for a reason of its own beside another writer's live lock is no
// lock failure.
func lockedOut(err error) bool {
	text := err.Error()
	return strings.Contains(text, ".lock': File exists") || // a ref's and packed-refs
		strings.Contains(text, "could not lock config file") && strings.Contains(text, ": File exists")
}

// recoverRefLocks removes the stale ref locks of the repository under its refs lock held
// exclusive, waiting at most r.recoveryWait, and adds what it removed to the unit of work's wide
// event: a unit of work may recover more than once (a discard is three writes).
func (r *Repositories) recoverRefLocks(ctx context.Context, repository string) error {
	removed, err := removeStaleRefLocks(ctx, repository, r.recoveryWait)
	recordRefLockRecovery(ctx, repository, removed, err)
	return err
}

// recordRefLockRecovery counts one removal of stale locks on the unit of work's event, per
// repository (B75): a pass of the housekeeping may recover in more than one. What hangs on the
// event is never changed, only replaced: it may be written, or counted into by another goroutine
// of the unit of work, at the same time.
func recordRefLockRecovery(ctx context.Context, repository string, removed StaleRefLocks, err error) {
	we := wideevent.FromContext(ctx)
	name, seconds := filepath.Base(repository), int(removed.Oldest.Seconds())
	recordingRecovery.Lock() // two recoveries of one event must not lose each other's count
	defer recordingRecovery.Unlock()
	var recoveries []map[string]any
	for _, field := range we.Fields() {
		if held, isList := field.Value.([]map[string]any); isList && field.Key == refLockRecoveries {
			recoveries = slices.Clone(held)
		}
	}
	index := slices.IndexFunc(recoveries, func(entry map[string]any) bool { return entry["repository"] == name })
	if index < 0 {
		index = len(recoveries)
		recoveries = append(recoveries, map[string]any{"repository": name, "attempts": 0, "files": 0, "oldest_seconds": 0})
	}
	entry := maps.Clone(recoveries[index])
	recoveries[index] = entry
	attempts, _ := entry["attempts"].(int)
	files, _ := entry["files"].(int)
	oldest, _ := entry["oldest_seconds"].(int)
	entry["attempts"], entry["files"], entry["oldest_seconds"] = attempts+1, files+removed.Files, max(oldest, seconds)
	we.Set(refLockRecoveries, recoveries)
	if err != nil {
		we.Err("git.ref_lock_recovery_error", err)
	}
}

var recordingRecovery sync.Mutex

// refLockRecoveries is the event's field of the recoveries, one entry a repository.
const refLockRecoveries = "git.ref_lock_recovery"
