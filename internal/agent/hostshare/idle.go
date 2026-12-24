package hostshare

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
)

// lastUseFile is a file of a store whose time says when a caller's pin last began to read it. The
// store's directory says nothing of it: git's locks and the agent's own upkeep change its time.
const lastUseFile = "last-use"

// markUse marks the store as used now. A mark that fails only makes the store look older to a
// cleanup, which leaves a store that is read alone whatever its mark says.
func (s *Store) markUse(ctx context.Context, directory string) {
	path := filepath.Join(directory, lastUseFile)
	now := time.Now()
	err := os.Chtimes(path, now, now)
	if errors.Is(err, os.ErrNotExist) {
		err = os.WriteFile(path, nil, 0o600)
	}
	if err != nil {
		wideevent.FromContext(ctx).Err("store.mark_error", err)
	}
}

// lastUse is the newest mark of the project's generations. A store no caller read since it is
// marked has its directory's time.
func (s *Store) lastUse(project uuid.UUID, numbers []int) time.Time {
	var last time.Time
	for _, number := range numbers {
		directory := s.generation(project, number)
		information, err := os.Stat(filepath.Join(directory, lastUseFile))
		if err != nil {
			information, err = os.Stat(directory)
		}
		if err == nil && information.ModTime().After(last) {
			last = information.ModTime()
		}
	}
	return last
}

// readsAny says whether a caller's pin reads any store of the project.
func (s *Store) readsAny(project uuid.UUID) bool {
	s.readersMutex.Lock()
	defer s.readersMutex.Unlock()
	for read := range s.readers {
		if read.project == project {
			return true
		}
	}
	return false
}

// IdleStore are all generations of a project's store while no caller's pin reads any: what an agent
// may do without on a full disk (B172). The next fetch fills a new one.
type IdleStore struct {
	store   *Store
	project uuid.UUID
	used    time.Time
}

// Idle implements Objects. It answers the stores of the projects it could list; it waits for none.
func (s *Store) Idle() ([]*IdleStore, error) {
	found, err := s.generations()
	if err != nil {
		return nil, err
	}
	var idle []*IdleStore
	for project, numbers := range found {
		if !s.readsAny(project) {
			idle = append(idle, &IdleStore{store: s, project: project, used: s.lastUse(project, numbers)})
		}
	}
	return idle, nil
}

// Used is when a caller's pin last began to read the store.
func (i *IdleStore) Used() time.Time { return i.used }

// Bytes is 0: the listing does not measure the store.
func (*IdleStore) Bytes() int64 { return 0 }

// idleWait is how long Remove waits for the project's turn and a store's ownership: whoever has one
// is using the store.
const idleWait = time.Second

// Remove removes the store, holding the project's turn, so no fetch pins meanwhile; false where one
// fetches now or a pin read the store since the listing. Without a caller's pin every ref but the
// base is a released one that no fetch has deleted yet: the store goes with them.
func (i *IdleStore) Remove(ctx context.Context) (bool, error) {
	waiting, cancel := context.WithTimeout(ctx, idleWait)
	defer cancel()
	release, err := i.store.admit(waiting, i.project)
	if err != nil {
		return false, ctx.Err() // the project is fetching
	}
	defer release()
	aside, err := i.setAside(waiting)
	whole := err == nil && len(aside) > 0
	if errors.Is(err, context.DeadlineExceeded) {
		err = ctx.Err() // a git of a cut fetch still ends: what it may write stays for a later pass
	}
	failures := []error{err}
	for _, directory := range aside {
		failures = append(failures, i.store.removeStore(ctx, directory))
	}
	err = errors.Join(failures...)
	return whole && err == nil, err
}

// setAside takes the project's generations out of their names, each under its ownership, so no git
// writes it meanwhile, and answers where they are now; none where a pin reads or read one since the
// listing. The newest is the last, since a fetch may go on with it.
func (i *IdleStore) setAside(ctx context.Context) (aside []string, err error) {
	i.store.retiring.Lock()
	defer i.store.retiring.Unlock()
	found, err := i.store.generations()
	if err != nil {
		return nil, err
	}
	numbers := found[i.project]
	if i.store.readsAny(i.project) || i.store.lastUse(i.project, numbers).After(i.used) {
		return nil, nil
	}
	for _, number := range numbers {
		directory := i.store.generation(i.project, number)
		owned, err := takeStore(ctx, directory)
		if err != nil {
			return aside, err
		}
		moved, err := i.store.setAside(directory)
		_ = owned.Close()
		if err != nil {
			return aside, err
		}
		aside = append(aside, moved)
	}
	return aside, nil
}

// RemoveReplaced implements Objects.
func (s *Store) RemoveReplaced(ctx context.Context) error { return s.removeReplaced(ctx) }

// IdleBinary is a test binary no execution holds.
type IdleBinary struct {
	binaries *Binaries
	hash     string
	used     time.Time
	bytes    int64
}

// Idle lists the binaries nothing holds: what an agent may do without on a full disk (B172).
func (b *Binaries) Idle() []*IdleBinary {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	var idle []*IdleBinary
	for hash, kept := range b.kept {
		if kept.holders == 0 {
			idle = append(idle, &IdleBinary{binaries: b, hash: hash, used: kept.used, bytes: kept.size})
		}
	}
	return idle
}

// Used is when an execution last took the binary, or it was given.
func (i *IdleBinary) Used() time.Time { return i.used }

// Bytes is the binary's size.
func (i *IdleBinary) Bytes() int64 { return i.bytes }

// Remove removes the binary; false where something took it since the listing.
func (i *IdleBinary) Remove(context.Context) (bool, error) {
	i.binaries.mutex.Lock()
	defer i.binaries.mutex.Unlock()
	kept := i.binaries.kept[i.hash]
	if kept == nil || kept.holders > 0 || !kept.used.Equal(i.used) {
		return false, nil
	}
	err := i.binaries.remove(i.hash)
	return err == nil, err
}
