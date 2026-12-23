package hostshare

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
)

// A store gains a pack per fetch and keeps what no pin names, and nothing repacks or prunes it: one
// that outgrew its bounds is replaced by an empty one, under the same turn and ownership as a fetch,
// so it needs no exclusivity of its own (B146).

// storeBounds are what a store may grow to: the greater of bytes and wholes times its largest pack
// (a whole fetch's), and packs.
type storeBounds struct {
	bytes  int64
	wholes int64
	packs  int
}

var defaultStoreBounds = storeBounds{bytes: 1 << 30, wholes: 20, packs: 200}

// replacedPrefix starts the name of a store that was replaced and is being removed.
const replacedPrefix = ".replaced-"

// outgrown says whether the project's store passed a bound.
func (s *Store) outgrown(project uuid.UUID) bool {
	s.accountsMutex.Lock()
	defer s.accountsMutex.Unlock()
	current, found := s.accounts[project]
	return found && (current.packs > s.bounds.packs || current.bytes > max(s.bounds.bytes, s.bounds.wholes*current.largestPack))
}

// makeRoom replaces a store that outgrew its bounds and that no caller reads, before a fetch of
// missing: it answers what to fetch then, all the commits after a replacement.
func (s *Store) makeRoom(ctx context.Context, project uuid.UUID, pins pinSet, commits, missing []string) ([]string, error) {
	if !s.outgrown(project) || pins.anyOfACaller() {
		return missing, nil
	}
	return commits, s.replace(ctx, project, commits[0])
}

// replace moves the project's store out of its name, removes it and makes an empty one in the
// object format of commit. The caller holds the store's turn and found no pin of a caller, so
// nothing reads it. A removal that fails or never happens (the agent's end) leaves the old store
// under its other name, which the next start removes (removeReplaced).
func (s *Store) replace(ctx context.Context, project uuid.UUID, commit string) error {
	owned, err := s.ownStore(ctx, project) // no process of an earlier fetch still writes it
	if err != nil {
		return err
	}
	defer func() { _ = owned.Close() }()
	store := s.GitDirectory(project)
	aside := filepath.Join(filepath.Dir(store), replacedPrefix+uuid.NewString())
	if err := os.Rename(store, aside); err != nil {
		return fmt.Errorf("hostshare: replace the store of %s: %w", project, err)
	}
	size := s.forget(project)
	we := wideevent.FromContext(ctx)
	we.Int64("store.replaced_bytes", size.bytes).Int("store.replaced_packs", size.packs)
	if err := os.RemoveAll(aside); err != nil {
		we.Err("store.remove_error", err)
	}
	return s.ensureStore(ctx, project, commit)
}

// forget takes the project's store out of the totals and answers its size.
func (s *Store) forget(project uuid.UUID) account {
	s.accountsMutex.Lock()
	defer s.accountsMutex.Unlock()
	current, found := s.accounts[project]
	if !found {
		return account{}
	}
	delete(s.accounts, project)
	s.bytes.Sub(float64(current.bytes))
	s.packs.Sub(float64(current.packs))
	return *current
}

// removeReplaced removes the replaced stores a removal did not finish.
func (s *Store) removeReplaced() error {
	aside, err := filepath.Glob(filepath.Join(filepath.Dir(s.GitDirectory(uuid.Nil)), replacedPrefix+"*"))
	if err != nil {
		return err
	}
	var failures []error
	for _, directory := range aside {
		failures = append(failures, os.RemoveAll(directory))
	}
	if err := errors.Join(failures...); err != nil {
		return fmt.Errorf("hostshare: remove the replaced stores: %w", err)
	}
	return nil
}
