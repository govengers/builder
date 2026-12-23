package hostshare

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
)

// A store gains a pack per fetch and keeps what no pin names, and nothing repacks or prunes it: one
// that outgrew its bounds, or lacks objects, is replaced by an empty one, under the same turn and
// ownership as a fetch, so it needs no exclusivity of its own (B146).

// storeBounds are what a store may grow to: the greater of bytes and wholes times its first pack,
// and packs.
type storeBounds struct {
	bytes  int64
	wholes int64
	packs  int
}

var defaultStoreBounds = storeBounds{bytes: 1 << 30, wholes: 20, packs: 200}

// replacedPrefix starts the name of a store that was replaced and is being removed.
const replacedPrefix = ".replaced-"

// wholeFile is where a store keeps, across restarts, the bytes of the pack of its first fetch,
// which found it empty and so fetched whole. Written once per store.
const wholeFile = "builder-whole"

// brokenFile marks a store that lacks objects while callers' pins read it: the next fetch that
// finds none replaces it.
const brokenFile = "builder-broken"

// ErrStoreDamaged is a store that cannot serve a commit and that other callers read, so it cannot
// be replaced now.
var ErrStoreDamaged = errors.New("hostshare: the store is damaged and other runs read it")

// outgrown says whether the project's store passed a bound. A store with packs and no record of its
// first one (an older agent's, or a record that could not be written) has none to measure by, and
// counts as outgrown.
func (s *Store) outgrown(project uuid.UUID) bool {
	whole := s.recordedWhole(project)
	s.accountsMutex.Lock()
	defer s.accountsMutex.Unlock()
	current, found := s.accounts[project]
	return found && (current.packs > s.bounds.packs || whole == 0 && current.packs > 0 || current.bytes > max(s.bounds.bytes, s.bounds.wholes*whole))
}

// recordedWhole is the recorded size, 0 without a readable one.
func (s *Store) recordedWhole(project uuid.UUID) int64 {
	content, err := os.ReadFile(filepath.Join(s.GitDirectory(project), wholeFile))
	if err != nil {
		return 0
	}
	size, err := strconv.ParseInt(string(content), 10, 64)
	if err != nil {
		return 0
	}
	return size
}

// packFiles are the paths of the store's packs.
func (s *Store) packFiles(project uuid.UUID) ([]string, error) {
	return entriesNamed(filepath.Join(s.GitDirectory(project), "objects", "pack"), "", ".pack")
}

// recordWhole records the size of the store's packs, those of its first fetch.
func (s *Store) recordWhole(project uuid.UUID) error {
	packs, err := s.packFiles(project)
	if err != nil {
		return err
	}
	var size int64
	for _, pack := range packs {
		information, err := os.Stat(pack)
		if err != nil {
			return err
		}
		size += information.Size()
	}
	if size == 0 {
		return nil // the fetch left no pack
	}
	return os.WriteFile(filepath.Join(s.GitDirectory(project), wholeFile), []byte(strconv.FormatInt(size, 10)), 0o600)
}

// broken says whether the store is marked as lacking objects.
func (s *Store) broken(project uuid.UUID) bool {
	_, err := os.Stat(filepath.Join(s.GitDirectory(project), brokenFile))
	return err == nil
}

// markBroken marks the store; without the mark the next checkout that misses an object repairs it.
func (s *Store) markBroken(ctx context.Context, project uuid.UUID) {
	if err := os.WriteFile(filepath.Join(s.GitDirectory(project), brokenFile), nil, 0o600); err != nil {
		wideevent.FromContext(ctx).Err("store.mark_error", err)
	}
}

// refetch replaces the store, fetches the commits whole into the empty one and pins them. The caller
// holds the store's turn and found nothing else reading it.
func (s *Store) refetch(ctx context.Context, project uuid.UUID, pin string, commits []string) error {
	if err := s.replace(ctx, project, commits[0]); err != nil {
		return err
	}
	if err := s.fetchPack(ctx, project, pin, commits); err != nil {
		return err
	}
	return s.pinLocally(ctx, project, pin, commits, commits)
}

// complete says whether the store holds the commit with every tree and blob of it.
func (s *Store) complete(ctx context.Context, project uuid.UUID, commit string) bool {
	listing, err := s.git(ctx, s.GitDirectory(project), "rev-list", "--objects", "--missing=print", "--no-walk", commit)
	// A missing tree or blob is listed as ?<id>; a missing commit fails the listing.
	return err == nil && !bytes.Contains(listing, []byte("\n?"))
}

// Repair implements Objects (B146): a store that lacks an object of the commit is replaced and the
// commit fetched again under pin. It answers false for a complete store, and ErrStoreDamaged, the
// store marked, while a pin of another caller reads it.
func (s *Store) Repair(ctx context.Context, project uuid.UUID, pin, commit string) (bool, error) {
	if err := checkCallersPin(pin, []string{commit}); err != nil {
		return false, err
	}
	release, err := s.admit(ctx, project)
	if err != nil {
		return false, fmt.Errorf("hostshare: wait for a fetch of %s: %w", project, err)
	}
	defer release()
	complete := s.complete(ctx, project, commit)
	if complete || ctx.Err() != nil {
		return false, ctx.Err()
	}
	s.markBroken(ctx, project)
	pins, err := s.pins(ctx, s.GitDirectory(project))
	if err != nil {
		return false, err
	}
	if pins.anyOfACallerBut(pin) {
		return false, ErrStoreDamaged
	}
	defer s.measure(ctx, project)
	if err := s.refetch(ctx, project, pin, []string{commit}); err != nil {
		return false, fmt.Errorf("hostshare: repair the store of %s: %w", project, err)
	}
	return true, nil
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
	aside, err := entriesNamed(filepath.Dir(s.GitDirectory(uuid.Nil)), replacedPrefix, "")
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
