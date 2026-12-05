package git

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
)

// packedRefsLock is the lock git takes, at the repository's root, for every ref transaction that
// deletes a ref, whether a packed-refs file exists or not. A git killed while it holds it leaves
// it behind, and every later deletion in the repository then fails after git's wait for it (B75).
const packedRefsLock = "packed-refs.lock"

// refsLock is the file at a project repository's root whose flock fences the server's ref
// writers from the removal of a stale packed-refs.lock (B75). Every git of the server that writes
// the repository's refs runs while the server holds it shared and inherits that descriptor, so a
// git that outlives its call, or its server, still holds it; a removal holds it exclusive. While
// the removal holds it, no git of the server can hold packed-refs.lock: one found then is stale.
const refsLock = "builder-refs.lock"

// ErrRefsBusy is a removal of a stale packed-refs.lock that did not get the repository's refs
// lock: a git of the server that writes refs, or one that outlived its server, holds it.
var ErrRefsBusy = errors.New("git: a git that writes the repository's refs is alive")

// recoveryWait bounds a failed ref write's wait for the repository's refs lock (gitWritingRefs).
const recoveryWait = 10 * time.Second

// RemoveStalePackedRefsLock removes the packed-refs.lock at the root of the project's repository
// while it holds the repository's refs lock exclusive (refsLock), and answers whether it went and
// its age by its modification time, for the report only. within bounds the wait for the refs
// lock; zero takes it only if it is free at once. A busy lock is ErrRefsBusy, no lock is no error.
func (r *Repositories) RemoveStalePackedRefsLock(ctx context.Context, project uuid.UUID, within time.Duration) (time.Duration, bool, error) {
	return removeStalePackedRefsLock(ctx, r.Path(project), within)
}

func removeStalePackedRefsLock(ctx context.Context, repository string, within time.Duration) (time.Duration, bool, error) {
	exclusive, err := lockRefs(ctx, repository, syscall.LOCK_EX, within)
	if err != nil {
		return 0, false, err
	}
	defer closeRefsLock(exclusive)
	path := filepath.Join(repository, packedRefsLock)
	information, err := os.Lstat(path)
	if errors.Is(err, fs.ErrNotExist) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("git: inspect %s: %w", path, err)
	}
	// A link of that name goes itself, never its target; no other lock is touched.
	if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return 0, false, fmt.Errorf("git: remove %s: %w", path, err)
	}
	return time.Since(information.ModTime()), true, nil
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
// repository's refs lock shared and git inherits it. A write that fails while a packed-refs.lock
// exists is recovered once: the shared lock is let go first (never upgraded in place), the stale
// lock is removed under the exclusive one, bounded by recoveryWait, and the write runs again,
// when its input can be read again. The removal is on the unit of work's wide event.
func (r *Repositories) gitWritingRefs(ctx context.Context, directory string, call gitCall) ([]byte, error) {
	output, err := r.gitSharingRefs(ctx, directory, call)
	if err == nil || ctx.Err() != nil || !exists(filepath.Join(call.refs, packedRefsLock)) {
		return output, err
	}
	input, rewindable := call.stdin.(io.Seeker)
	if call.stdin != nil && !rewindable {
		return output, err
	}
	age, removed, removeError := removeStalePackedRefsLock(ctx, call.refs, recoveryWait)
	if removeError != nil {
		return output, errors.Join(err, removeError)
	}
	if removed {
		wideevent.FromContext(ctx).String("git.stale_ref_lock.repository", filepath.Base(call.refs)).
			Int64("git.stale_ref_lock.age_seconds", int64(age.Seconds()))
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
// descriptor to git: a git that outlives this call keeps it until it exits.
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
	return r.run(ctx, directory, call)
}

// exists says whether path names an entry, a link included.
func exists(path string) bool {
	_, err := os.Lstat(path)
	return err == nil
}
