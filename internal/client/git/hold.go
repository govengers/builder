package git

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/builder/internal/model"
)

// The files of a repository's object collection (B117): a collection holds both exclusive; every
// hold takes the gate shared, then the lock shared, then lets the gate go, so a collection that
// closed the gate is not starved by holds that keep coming (flock has no writer preference).
const (
	collectionGate = "builder-collection.gate"
	collectionLock = "builder-collection.lock"
)

// The backoff of a lock's wait: flock(2) cannot be ended by a context, so a wait is LOCK_NB
// attempts, each after checking the context (B117).
const (
	lockWaitFirst = 100 * time.Millisecond
	lockWaitCap   = 2 * time.Second
)

// holdKey carries a hold in a context: the git processes of the operation that took it inherit
// its lock (gitCall), and a second hold of the same repository in the same operation is the same
// hold, never one inside another (B117).
type holdKey struct{}

// hold is a shared hold of one repository's objects (B117).
type hold struct {
	project uuid.UUID
	lock    *os.File
}

// holding answers the hold ctx carries for project, nil for none.
func holding(ctx context.Context, project uuid.UUID) *hold {
	held, _ := ctx.Value(holdKey{}).(*hold)
	if held == nil || held.project != project {
		return nil
	}
	return held
}

// ErrHeldElsewhere is a hold asked for while the operation holds another repository: an operation
// takes one hold at a time (B117).
var ErrHeldElsewhere = errors.New("git: the operation holds another repository's objects")

// Hold takes a shared hold of the project's objects for git work (B117): it waits while a
// collection holds the gate, then for the lock, each by attempts that end with ctx. It answers the
// context the operation's git work runs on, which hands the lock to every git process started on
// it, and the release, which the caller calls once that work ended: the lock then lives on only
// in a git process that outlived its call. A context that holds the project already gets its own
// hold back and a release that does nothing.
func (r *Repositories) Hold(ctx context.Context, project uuid.UUID) (context.Context, func(), error) {
	return r.hold(ctx, project, true)
}

// TryHold is Hold without a wait: model.ErrObjectsCollected when a collection holds the gate or
// the lock, so a caller that holds something others need (a count's slot) gives it back first.
func (r *Repositories) TryHold(ctx context.Context, project uuid.UUID) (context.Context, func(), error) {
	return r.hold(ctx, project, false)
}

// hold is Hold, waiting when wait is set.
func (r *Repositories) hold(ctx context.Context, project uuid.UUID, wait bool) (context.Context, func(), error) {
	if holding(ctx, project) != nil {
		return ctx, func() {}, nil
	}
	if _, held := ctx.Value(holdKey{}).(*hold); held {
		return nil, nil, ErrHeldElsewhere
	}
	path := r.Path(project)
	gate, err := openLockFile(filepath.Join(path, collectionGate))
	if err != nil {
		return nil, nil, err
	}
	// The gate is let go once the lock is taken: unlocked before the close, since a process forked
	// meanwhile holds a copy of the descriptor until it executes its program.
	defer func() {
		_ = syscall.Flock(int(gate.Fd()), syscall.LOCK_UN)
		_ = gate.Close()
	}()
	if err := takeLock(ctx, gate, syscall.LOCK_SH, wait); err != nil {
		return nil, nil, fmt.Errorf("git: hold the objects of %s: the gate: %w", project, err)
	}
	lock, err := openLockFile(filepath.Join(path, collectionLock))
	if err != nil {
		return nil, nil, err
	}
	if err := takeLock(ctx, lock, syscall.LOCK_SH, wait); err != nil {
		_ = lock.Close()
		return nil, nil, fmt.Errorf("git: hold the objects of %s: the lock: %w", project, err)
	}
	held := &hold{project: project, lock: lock}
	// The close releases this descriptor; a git process that inherited it keeps the lock until it
	// exits (B75's rule for the consolidation lock).
	return context.WithValue(ctx, holdKey{}, held), func() { _ = lock.Close() }, nil
}

// openLockFile opens one of a repository's lock files, creating it for a repository from before
// W17b.
func openLockFile(path string) (*os.File, error) {
	// 0644 as git's own files: the agent opens it read-only through its read-only mount, whatever
	// its uid (B117).
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644) //nolint:gosec // G302, G304: the path is builder's own and readable by the agent on purpose
	if err != nil {
		return nil, fmt.Errorf("git: open %s: %w", path, err)
	}
	return file, nil
}

// takeLock takes flock how on file: waiting (waitForLock), or once, model.ErrObjectsCollected
// when it is held.
func takeLock(ctx context.Context, file *os.File, how int, wait bool) error {
	if wait {
		return waitForLock(ctx, file, how)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	err := syscall.Flock(int(file.Fd()), how|syscall.LOCK_NB)
	if errors.Is(err, syscall.EWOULDBLOCK) {
		return model.ErrObjectsCollected
	}
	return err
}

// waitForLock takes flock how on file, trying again with backoff until ctx ends.
func waitForLock(ctx context.Context, file *os.File, how int) error {
	wait := lockWaitFirst
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := syscall.Flock(int(file.Fd()), how|syscall.LOCK_NB)
		if err == nil {
			return nil
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) {
			return err
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		wait = min(2*wait, lockWaitCap)
	}
}

// heldFiles are the files a git process of ctx inherits: the lock of its operation's hold.
func heldFiles(ctx context.Context) []*os.File {
	if held, _ := ctx.Value(holdKey{}).(*hold); held != nil {
		return []*os.File{held.lock}
	}
	return nil
}
