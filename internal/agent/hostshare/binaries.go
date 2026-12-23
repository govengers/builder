package hostshare

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sync"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
)

// DefaultBinariesBytes is what an agent's host keeps of test binaries (B143).
const DefaultBinariesBytes = 10 << 30

// sha256Pattern is a binary's name in the directory.
var sha256Pattern = regexp.MustCompile(`^[0-9a-f]{64}$`)

// Binaries are the units' test binaries on the agent's host (B143): each kept once, under its
// sha256, in a bounded directory. The build that made one gives it to the server, and a unit whose
// binary the host lacks brings it from there, once however many units ask. It is a cache: past its
// bound, what was used longest ago and nothing holds goes. What executions hold stays, so they may
// take it past the bound by one binary each until they let it go.
type Binaries struct {
	directory string
	files     Files
	maximum   int64
	turns     *turns

	mutex sync.Mutex
	kept  map[string]*keptBinary
	bytes int64
	// beforeKeeping is a test's seam (export_test.go): it runs before a file is counted.
	beforeKeeping func()
}

// keptBinary is one file of the directory: holders are the executions that run it, checked says
// that this process has seen its bytes have its name's hash.
type keptBinary struct {
	size    int64
	used    time.Time
	holders int
	checked bool
}

// BinariesOptions configure NewBinaries; Directory and Files are required.
type BinariesOptions struct {
	Directory string
	Files     Files
	// MaximumBytes is DefaultBinariesBytes when 0.
	MaximumBytes int64
}

// NewBinaries checks the options. Load reads what the directory holds.
func NewBinaries(options *BinariesOptions) (*Binaries, error) {
	if options == nil || !filepath.IsAbs(options.Directory) || options.Files == nil || options.MaximumBytes < 0 {
		return nil, errors.New("hostshare: the binaries need an absolute Directory and Files")
	}
	maximum := options.MaximumBytes
	if maximum == 0 {
		maximum = DefaultBinariesBytes
	}
	return &Binaries{directory: options.Directory, files: options.Files, maximum: maximum, turns: newTurns(), kept: map[string]*keptBinary{}, beforeKeeping: func() {}}, nil
}

// Load reads the binaries an earlier agent left and removes anything else, a cut transfer's file
// among it. Only the agent that holds the data directory's lock may call it (B82).
func (b *Binaries) Load() error {
	if err := os.MkdirAll(b.directory, 0o750); err != nil {
		return fmt.Errorf("hostshare: the binaries' directory: %w", err)
	}
	entries, err := os.ReadDir(b.directory)
	if err != nil {
		return fmt.Errorf("hostshare: read the binaries: %w", err)
	}
	b.mutex.Lock()
	defer b.mutex.Unlock()
	for _, entry := range entries {
		information, err := entry.Info()
		if err != nil {
			return fmt.Errorf("hostshare: read the binaries: %w", err)
		}
		if !information.Mode().IsRegular() || !sha256Pattern.MatchString(entry.Name()) {
			if err := os.RemoveAll(filepath.Join(b.directory, entry.Name())); err != nil {
				return fmt.Errorf("hostshare: clear the binaries' directory: %w", err)
			}
			continue
		}
		b.kept[entry.Name()] = &keptBinary{size: information.Size(), used: information.ModTime()}
		b.bytes += information.Size()
	}
	if err := b.evict(); err != nil {
		return fmt.Errorf("hostshare: bound the binaries: %w", err)
	}
	return nil
}

// Give puts the file at path on the server for the build's assignment under name, keeps it for the
// host's own units and answers its sha256. A file the host cannot keep is the server's to give back.
func (b *Binaries) Give(ctx context.Context, assignment uuid.UUID, name, path string) (string, error) {
	hash, err := b.files.Put(ctx, assignment, name, path, true)
	if err != nil {
		return "", err
	}
	release, err := b.turns.admit(ctx, hash)
	if err != nil {
		return "", err
	}
	defer release()
	if err := b.replace(path, hash); err != nil {
		wideevent.FromContext(ctx).Err("binaries.keep_error", err)
		return hash, nil
	}
	if err := b.add(ctx, hash, true); err != nil {
		wideevent.FromContext(ctx).Err("binaries.keep_error", err)
	}
	return hash, nil
}

// replace puts the file at path in the directory under hash, over whatever had the name: an earlier
// process's file may be torn, and this one's bytes were just read. The caller holds the hash's turn.
func (b *Binaries) replace(path, hash string) error {
	linked := filepath.Join(b.directory, ".give-"+hash)
	if err := removeIfThere(linked); err != nil {
		return err
	}
	if err := os.Link(path, linked); err != nil {
		return err
	}
	// a rename onto the same file leaves both names
	return errors.Join(os.Rename(linked, b.path(hash)), removeIfThere(linked))
}

// removeIfThere removes the file at path; none is no error.
func removeIfThere(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

// Take answers the path of the binary of hash for the assignment, from the server when the host
// lacks it or its file no longer has the hash. It stays until the answered release.
func (b *Binaries) Take(ctx context.Context, assignment uuid.UUID, hash string) (string, func(), error) {
	if !sha256Pattern.MatchString(hash) {
		return "", nil, fmt.Errorf("hostshare: %q is no sha256", hash)
	}
	release, err := b.turns.admit(ctx, hash)
	if err != nil {
		return "", nil, err
	}
	defer release()
	path := b.path(hash)
	if !b.hold(hash) {
		if err := b.files.Get(ctx, assignment, hash, path, true); err != nil {
			return "", nil, err
		}
		// readable and executable by the sandbox's user, written by nobody (B123)
		if err := os.Chmod(path, 0o555); err != nil { //nolint:gosec // G302: see above
			return "", nil, err
		}
		if err := b.add(ctx, hash, false); err != nil {
			return "", nil, err
		}
		wideevent.FromContext(ctx).Bool("binaries.fetched", true)
	}
	var once sync.Once
	return path, func() { once.Do(func() { b.letGo(hash) }) }, nil
}

// hold takes the kept binary of hash for one more execution, false when the host has none whose
// bytes have the hash. The caller holds the hash's turn.
func (b *Binaries) hold(hash string) bool {
	b.mutex.Lock()
	kept := b.kept[hash]
	if kept == nil {
		b.mutex.Unlock()
		return false
	}
	kept.holders++
	kept.used = time.Now()
	checked := kept.checked
	b.mutex.Unlock()
	// a file an earlier process wrote may be torn by the host's end: read it once
	if !checked {
		found, _, err := hashFile(b.path(hash))
		if err != nil || found != hash {
			b.drop(hash)
			return false // fetched over it, should its removal have failed
		}
	}
	now := time.Now()
	_ = os.Chtimes(b.path(hash), now, now) // the order of eviction after a restart, no more
	b.mutex.Lock()
	defer b.mutex.Unlock()
	kept.checked = true
	return true
}

// add counts the file of hash, held by the caller unless it was given. The file is looked at under
// the mutex, which its removal needs, so none that was removed is counted.
func (b *Binaries) add(ctx context.Context, hash string, given bool) error {
	b.beforeKeeping()
	b.mutex.Lock()
	defer b.mutex.Unlock()
	information, err := os.Stat(b.path(hash))
	if err != nil {
		return err
	}
	kept := b.kept[hash]
	if kept == nil {
		kept = &keptBinary{}
		b.kept[hash] = kept
	}
	b.bytes += information.Size() - kept.size
	kept.size, kept.used, kept.checked = information.Size(), time.Now(), true
	if !given {
		kept.holders++
	}
	if err := b.evict(); err != nil {
		wideevent.FromContext(ctx).Err("binaries.evict_error", err)
	}
	return nil
}

func (b *Binaries) letGo(hash string) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	if kept := b.kept[hash]; kept != nil {
		kept.holders--
		_ = b.evict() // what stays is still counted: the next binary's event reports it
	}
}

// drop gives up the binary of hash, whose file is not what its name says, and the caller's hold.
func (b *Binaries) drop(hash string) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	b.kept[hash].holders--
	_ = b.remove(hash)
}

// evict removes what was used longest ago and nothing holds until the rest is within the bound,
// and answers the removals that failed. The caller holds the mutex.
func (b *Binaries) evict() error {
	var failures []error
	failed := map[string]bool{}
	for b.bytes > b.maximum {
		oldest := ""
		for hash, kept := range b.kept {
			if kept.holders == 0 && !failed[hash] && (oldest == "" || kept.used.Before(b.kept[oldest].used)) {
				oldest = hash
			}
		}
		if oldest == "" {
			break // all of it is running, or would not go
		}
		if err := b.remove(oldest); err != nil {
			failures = append(failures, err)
			failed[oldest] = true
		}
	}
	return errors.Join(failures...)
}

// remove takes the binary of hash from the host and the count; one that stays is still counted.
// The caller holds the mutex.
func (b *Binaries) remove(hash string) error {
	if err := removeIfThere(b.path(hash)); err != nil {
		return err
	}
	b.bytes -= b.kept[hash].size
	delete(b.kept, hash)
	return nil
}

func (b *Binaries) path(hash string) string { return filepath.Join(b.directory, hash) }
