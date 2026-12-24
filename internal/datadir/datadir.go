// Package datadir holds what a builder process keeps in its data directory to know itself: the
// lock that admits one process per directory and the ids written once into it (the server's
// installation, B81; the agent's instance, B82).
package datadir

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/google/uuid"
)

// Held is a lock Lock took; Unlock is its only release.
type Held struct {
	file *os.File
}

// Lock takes an exclusive lock on the file name in directory, which it creates with the
// directory, held until its Unlock releases it or the process ends. A second process waits
// for it, a standby: waiting is told once, before the wait, so an operator and the tests see the
// standby at once; the first one's end, not a timer, lets it go on (B1). The wait ends when ctx
// ends; its flock then stays blocked on the open file until the lock is free or the process
// exits, which follows.
func Lock(ctx context.Context, directory, name string, waiting func(path string)) (*Held, error) {
	if err := os.MkdirAll(directory, 0o750); err != nil {
		return nil, fmt.Errorf("create %s: %w", directory, err)
	}
	path := filepath.Join(directory, name)
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o640) //nolint:gosec // G304: the process's own data directory
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", path, err)
	}
	err = syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	if errors.Is(err, syscall.EWOULDBLOCK) {
		waiting(path)
		err = waitForLock(ctx, file)
		if ctx.Err() != nil {
			// the wait's flock may still use the file: it stays open until the process ends
			return nil, fmt.Errorf("lock %s: %w", path, ctx.Err())
		}
	}
	if err != nil {
		_ = file.Close() // the lock is the error to report
		return nil, fmt.Errorf("lock %s: %w", path, err)
	}
	return &Held{file: file}, nil
}

// Unlock releases the lock and closes its file. The lock belongs to the open file, not to this
// descriptor: a child forked meanwhile holds a copy of the descriptor until it execs (Go opens
// every file close-on-exec, but the fork comes first), and a close alone would leave the lock
// held through that copy. The explicit unlock releases it at once for every copy.
func (h *Held) Unlock() error {
	unlockError := syscall.Flock(int(h.file.Fd()), syscall.LOCK_UN)
	return errors.Join(unlockError, h.file.Close())
}

// waitForLock waits for the lock another process holds, or for ctx's end.
func waitForLock(ctx context.Context, file *os.File) error {
	locked := make(chan error, 1)
	descriptor := int(file.Fd())
	go func() {
		defer func() {
			if recovered := recover(); recovered != nil {
				locked <- fmt.Errorf("the lock's wait panicked: %v", recovered)
			}
		}()
		locked <- syscall.Flock(descriptor, syscall.LOCK_EX)
	}()
	select {
	case err := <-locked:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// ID answers the UUID kept in the file name in directory, published once: at the first call it
// is written to a temporary file, synced, and linked into place, which never replaces an id
// already there, so a crash leaves either no id or a whole one, and every spelling of the
// directory's path and every later start read the same id. An empty or broken file (from a copy,
// a hand edit) is replaced with a new id, and replaced is told first: nothing may carry an id
// that never was. The caller holds the directory's lock (Lock), so no other process reads it
// meanwhile.
func ID(directory, name string, replaced func(path string)) (uuid.UUID, error) {
	return Keep(directory, name, uuid.New(), replaced)
}

// Lookup answers the UUID kept in the file name in directory, uuid.Nil while there is none; a file
// that holds none is an error, and stays as it is.
func Lookup(directory, name string) (uuid.UUID, error) {
	content, err := os.ReadFile(filepath.Join(directory, name)) //nolint:gosec // G304: the process's own data directory
	if errors.Is(err, fs.ErrNotExist) {
		return uuid.Nil, nil
	}
	if err != nil {
		return uuid.Nil, fmt.Errorf("read %s: %w", name, err)
	}
	id, err := uuid.Parse(strings.TrimSpace(string(content)))
	if err != nil {
		return uuid.Nil, fmt.Errorf("%s holds no id, restore it or remove it: %w", name, err)
	}
	return id, nil
}

// Keep is ID whose first call publishes id instead of one of its own.
func Keep(directory, name string, id uuid.UUID, replaced func(path string)) (uuid.UUID, error) {
	path := filepath.Join(directory, name)
	content, err := os.ReadFile(path) //nolint:gosec // G304: the process's own data directory
	if err == nil {
		if id, parseError := uuid.Parse(strings.TrimSpace(string(content))); parseError == nil {
			return id, nil
		}
		replaced(path)
		if err := os.Remove(path); err != nil {
			return uuid.Nil, fmt.Errorf("replace %s: %w", path, err)
		}
	} else if !errors.Is(err, fs.ErrNotExist) {
		return uuid.Nil, fmt.Errorf("read %s: %w", path, err)
	}
	staged := path + ".new"
	if err := writeSynced(staged, []byte(id.String()+"\n")); err != nil {
		return uuid.Nil, fmt.Errorf("write %s: %w", staged, err)
	}
	defer func() { _ = os.Remove(staged) }() // the link holds the id now, or the call fails
	if err := os.Link(staged, path); err != nil {
		return uuid.Nil, fmt.Errorf("publish %s: %w", path, err)
	}
	if err := SyncDirectory(directory); err != nil {
		return uuid.Nil, fmt.Errorf("sync %s: %w", directory, err)
	}
	return id, nil
}

func writeSynced(path string, content []byte) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o640) //nolint:gosec // G304: the process's own data directory
	if err != nil {
		return err
	}
	_, err = file.Write(content)
	return errors.Join(err, file.Sync(), file.Close())
}

// SyncDirectory makes the entries of the directory durable: a file renamed into it, or a directory
// made in it, survives a power loss.
func SyncDirectory(path string) error {
	directory, err := os.Open(path) //nolint:gosec // G304: the process's own data directory
	if err != nil {
		return err
	}
	return errors.Join(directory.Sync(), directory.Close())
}
