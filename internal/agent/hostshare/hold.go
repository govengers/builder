package hostshare

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"time"
)

// The server's files of a repository's object collection (B117), which the server creates with
// the repository; the agent opens them read-only through its read-only mount.
const (
	collectionGate = "builder-collection.gate"
	collectionLock = "builder-collection.lock"
)

// The backoff of a lock's wait, as the server's own (B117): flock cannot be ended by a context, so
// a wait is LOCK_NB attempts that check the context in between.
const (
	lockWaitFirst = 100 * time.Millisecond
	lockWaitCap   = 2 * time.Second
)

// ErrHeld marks a fetch whose wait for the server's hold ended while a collection held it: the
// project's repository was under maintenance (B117).
var ErrHeld = errors.New("hostshare: the server's repository was under maintenance")

// takeHold takes the server's hold for an agent's fetch (B117 (6)): the gate shared, then the lock
// shared, then the gate let go, so a collection that closed the gate is not starved by fetches that
// keep coming. It answers the lock's file, which the caller hands to the fetch's process and then
// closes: the hold lives as long as that process.
func takeHold(ctx context.Context, repository string) (*os.File, error) {
	gate, err := openLockFile(filepath.Join(repository, collectionGate))
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = syscall.Flock(int(gate.Fd()), syscall.LOCK_UN) // before the close: a process forked meanwhile holds no gate
		_ = gate.Close()
	}()
	if err := waitForLock(ctx, gate, syscall.LOCK_SH); err != nil {
		return nil, fmt.Errorf("hostshare: hold the objects of %s: the gate: %w", repository, err)
	}
	lock, err := openLockFile(filepath.Join(repository, collectionLock))
	if err != nil {
		return nil, err
	}
	if err := waitForLock(ctx, lock, syscall.LOCK_SH); err != nil {
		_ = lock.Close()
		return nil, fmt.Errorf("hostshare: hold the objects of %s: the lock: %w", repository, err)
	}
	return lock, nil
}

// openLockFile opens one of the server's lock files read-only: the mount is read-only, and a
// shared flock on a read-only descriptor conflicts with the server's across the mount (B117).
func openLockFile(path string) (*os.File, error) {
	file, err := os.Open(path) //nolint:gosec // G304: the server's own lock file of the repository
	if err != nil {
		return nil, fmt.Errorf("hostshare: open %s: %w", path, err)
	}
	return file, nil
}

// waitForLock takes flock how on file, trying again with backoff until ctx ends; a wait that ends
// while another holds the lock says so besides ctx's error.
func waitForLock(ctx context.Context, file *os.File, how int) error {
	wait := lockWaitFirst
	held := func(err error) error { return err }
	for {
		if err := ctx.Err(); err != nil {
			return held(err)
		}
		err := syscall.Flock(int(file.Fd()), how|syscall.LOCK_NB)
		if err == nil {
			return nil
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) {
			return err
		}
		held = func(err error) error { return fmt.Errorf("%w: %w", ErrHeld, err) }
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return held(ctx.Err())
		case <-timer.C:
		}
		wait = min(2*wait, lockWaitCap)
	}
}

// storeLock is the file of a store's ownership: Fetch and Unpin take it exclusively before they
// touch the store, and a fetch's supervisor and every process of its git group inherit it, so it
// stays held until the last process of that fetch exits. A turn that holds it knows no git process
// of an earlier fetch, of this agent or of one before it, still writes the store.
const storeLock = "builder-store.lock"

// takeStore takes the store's ownership, waiting with backoff until ctx ends while an earlier
// fetch's processes live.
func takeStore(ctx context.Context, store string) (*os.File, error) {
	file, err := os.OpenFile(filepath.Join(store, storeLock), os.O_RDWR|os.O_CREATE, 0o600) //nolint:gosec // G304: the store's own lock file
	if err != nil {
		return nil, fmt.Errorf("hostshare: open the store's lock: %w", err)
	}
	if err := waitForLock(ctx, file, syscall.LOCK_EX); err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("hostshare: own the store %s: %w", store, err)
	}
	return file, nil
}
