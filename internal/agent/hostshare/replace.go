package hostshare

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"

	"github.com/google/uuid"
)

// A store gains a pack per fetch and keeps what no pin names, and nothing repacks or prunes it: one
// that outgrew its bounds, or cannot be read, hands the project over to an empty one, under the same
// turn and ownership as a fetch, so it needs no exclusivity of its own (B146).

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

// outgrown says whether the store passed a bound. A store with packs and no record of its
// first one (an older agent's, or a record that could not be written) has none to measure by, and
// counts as outgrown.
func (s *Store) outgrown(directory string) bool {
	whole := s.recordedWhole(directory)
	s.accountsMutex.Lock()
	defer s.accountsMutex.Unlock()
	current, found := s.accounts[directory]
	return found && (current.packs > s.bounds.packs || whole == 0 && current.packs > 0 || current.bytes > max(s.bounds.bytes, s.bounds.wholes*whole))
}

// recordedWhole is the recorded size, 0 without a readable one.
func (s *Store) recordedWhole(directory string) int64 {
	content, err := os.ReadFile(filepath.Join(directory, wholeFile)) //nolint:gosec // G304: the store's own file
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
func packFiles(directory string) ([]string, error) {
	return entriesNamed(filepath.Join(directory, "objects", "pack"), "", ".pack")
}

// recordWhole records the size of the store's packs, those of its first fetch.
func recordWhole(directory string) error {
	packs, err := packFiles(directory)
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
	return os.WriteFile(filepath.Join(directory, wholeFile), []byte(strconv.FormatInt(size, 10)), 0o600)
}

// Repair implements Objects (B146): the store the pin reads is left for a new one and the commit
// fetched again under pin, whoever else reads it, without looking for what is broken in it. A
// newer store than the pin's has already taken its place and is fetched into.
func (s *Store) Repair(ctx context.Context, project uuid.UUID, pin, commit string) error {
	if err := checkCallersPin(pin, []string{commit}); err != nil {
		return err
	}
	release, err := s.admit(ctx, project)
	if err != nil {
		return fmt.Errorf("hostshare: wait for a fetch of %s: %w", project, err)
	}
	defer release()
	damaged, err := s.Source(ctx, project, pin)
	if err != nil {
		return err
	}
	newest, _, err := s.current(project)
	if err == nil && damaged == newest {
		_, err = s.handOver(ctx, project, commit, brokenStore)
	}
	if err == nil {
		_, err = s.bring(ctx, project, pin, []string{commit})
	}
	if err != nil {
		return fmt.Errorf("hostshare: repair the store of %s: %w", project, err)
	}
	return nil
}

// moveAccount keeps a store's size counted under its new name.
func (s *Store) moveAccount(directory, aside string) {
	s.accountsMutex.Lock()
	defer s.accountsMutex.Unlock()
	if current, found := s.accounts[directory]; found {
		delete(s.accounts, directory)
		s.accounts[aside] = current
	}
}

// forget takes a removed store out of the totals and answers its size.
func (s *Store) forget(directory string) account {
	s.accountsMutex.Lock()
	defer s.accountsMutex.Unlock()
	current, found := s.accounts[directory]
	if !found {
		return account{}
	}
	delete(s.accounts, directory)
	s.bytes.Sub(float64(current.bytes))
	s.packs.Sub(float64(current.packs))
	return *current
}
