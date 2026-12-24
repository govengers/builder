package execute

// Whether the caches survived the agent's last stop (B177). A power cut can leave a file of a
// cache empty under its right name, and neither Go's module cache nor bun's checks its files.

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/google/uuid"
)

// cachesMarkFile, in the agent's directory, holds one line: the boot number of the host that
// used the caches last, a space, and markInUse or markSaved. An operator who ran `sync` may
// write it by hand (docs/deployment.md).
const cachesMarkFile = "caches-used"

// The states of cachesMarkFile.
const (
	markInUse = "in use"
	markSaved = "saved"
)

// CachesStart is what UseCaches decided of the caches an earlier process left.
type CachesStart struct {
	Kept   bool
	Reason string
	// Removed is how many entries of the caches were moved aside for their removal.
	Removed int
	// Unwritten, set where the mark could not be written at once, is why, with what of the removal
	// that followed failed: all the caches went, and the second write succeeded.
	Unwritten error
}

// cachesUse is what UseCaches holds for SaveCaches.
type cachesUse struct {
	boot string
	// written are the file systems the caches lie on, opened before any sandbox wrote: a syncfs
	// answers a writeback that failed since.
	written []*os.File
}

// UseCaches keeps the caches when the mark says that they were saved, or that the host has not
// started again since they were used, and else moves all of them aside (RemoveLeftCaches removes
// them). Then it marks them in use, durably. The agent calls it once no sandbox of an earlier
// process is left and before it makes one; after an error no sandbox may be made. A mark that
// cannot be written, as on a full disk, has all the caches removed before it is written again:
// nothing else frees the disk while the agent has not started. ctx ends that removal.
func (e *Executor) UseCaches(ctx context.Context) (CachesStart, error) {
	boot, bootError := e.options.bootID()
	agent := filepath.Join(e.options.DataDirectory, "agent")
	start := judgeCaches(filepath.Join(agent, cachesMarkFile), boot, bootError)
	for _, directory := range []string{agent, e.cachesDirectory()} {
		if err := os.MkdirAll(directory, 0o750); err != nil {
			return start, fmt.Errorf("create %s: %w", directory, err)
		}
	}
	if !start.Kept {
		var err error
		if start.Removed, err = e.setCachesAside(); err != nil {
			return start, fmt.Errorf("set the caches aside: %w", err)
		}
	}
	if bootError != nil { // no mark can say anything: every start removes the caches
		return start, e.removeCachesMark()
	}
	use := &cachesUse{boot: boot}
	// the agent's directory and not the data directory: in a container only the former and the
	// caches are sure to be mounted, and the data directory is then the container's own
	for _, directory := range []string{agent, e.cachesDirectory()} {
		opened, err := os.Open(directory) //nolint:gosec // G304: the agent's own directory
		if err != nil {
			return start, err
		}
		use.written = append(use.written, opened)
	}
	inUse := []byte(boot + " " + markInUse + "\n")
	if err := writeFileDurably(agent, cachesMarkFile, inUse); err != nil {
		// Nothing else removes meanwhile and would have this removal pass an entry over: the
		// disk's keeper and the agent's own removal wait for the start to be done, and the
		// periodic sweeps begin an interval after it began.
		removed, asideError := e.setCachesAside()
		removalError := errors.Join(asideError, e.RemoveLeftCaches(ctx))
		start = CachesStart{
			Reason: "the mark could not be written: " + err.Error(), Removed: start.Removed + removed,
			Unwritten: errors.Join(err, removalError),
		}
		// What could not be removed may stay beside what freed enough: the write decides. An
		// entry that was not moved aside is one the mark's judgement had kept.
		if err := writeFileDurably(agent, cachesMarkFile, inUse); err != nil {
			return start, errors.Join(err, removalError)
		}
	}
	e.cachesUse = use
	return start, nil
}

// removeCachesMark removes the mark durably; none is no error.
func (e *Executor) removeCachesMark() error {
	agent := filepath.Join(e.options.DataDirectory, "agent")
	if err := os.Remove(filepath.Join(agent, cachesMarkFile)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("remove the mark of the caches: %w", err)
	}
	return syncDirectory(agent)
}

// judgeCaches reads the mark. Every doubt removes.
func judgeCaches(path, boot string, bootError error) CachesStart {
	if bootError != nil {
		return CachesStart{Reason: "no boot number: " + bootError.Error()}
	}
	content, err := os.ReadFile(path) //nolint:gosec // G304: the agent's own directory
	if errors.Is(err, fs.ErrNotExist) {
		return CachesStart{Reason: "no mark"}
	}
	if err != nil {
		return CachesStart{Reason: "unreadable mark: " + err.Error()}
	}
	line, whole := strings.CutSuffix(string(content), "\n")
	marked, state, _ := strings.Cut(line, " ")
	switch _, err := uuid.Parse(marked); {
	case !whole || err != nil || (state != markInUse && state != markSaved):
		return CachesStart{Reason: "malformed mark"}
	case state == markSaved:
		return CachesStart{Kept: true, Reason: "saved at the last stop"}
	case marked == boot:
		return CachesStart{Kept: true, Reason: "the host has not started again"}
	}
	return CachesStart{Reason: "the host started again without a clean stop"}
}

// setCachesAside moves every entry of the caches aside and makes that durable.
func (e *Executor) setCachesAside() (int, error) {
	directory := e.cachesDirectory()
	entries, err := os.ReadDir(directory)
	if err != nil {
		return 0, err
	}
	moved := 0
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), removingPrefix) {
			continue
		}
		if err := os.Rename(filepath.Join(directory, entry.Name()), asidePath(directory, entry.Name())); err != nil {
			return moved, err
		}
		moved++
	}
	return moved, syncDirectory(directory)
}

// SaveCaches writes what the sandboxes left in the caches to the drive and marks the caches
// saved. It does neither while a sandbox is left. A write that fails removes the mark, so that
// the next start empties the caches; one that outlasts ctx leaves it "in use". The agent's stop
// calls it, after its last sandbox.
func (e *Executor) SaveCaches(ctx context.Context) error {
	use := e.cachesUse
	if use == nil {
		return errors.New("the caches were not marked in use")
	}
	e.mutex.Lock()
	left := len(e.held)
	e.mutex.Unlock()
	if left > 0 {
		return fmt.Errorf("%d sandboxes are left", left)
	}
	synced := make(chan error, 1)
	go func() { // a syncfs cannot be cut: past ctx it goes on alone and marks nothing
		defer func() {
			if recovered := recover(); recovered != nil {
				synced <- fmt.Errorf("panic: %v", recovered)
			}
		}()
		var failures []error
		for _, written := range use.written {
			failures = append(failures, e.options.syncFilesystem(written))
		}
		failed := errors.Join(failures...)
		if failed != nil {
			// The kernel says a failed write-back once: without this, the agent started again on
			// this boot would keep the caches, and its next stop would mark them saved. Also when
			// the answer comes after ctx ended.
			failed = errors.Join(failed, e.removeCachesMark())
		}
		synced <- failed
	}()
	select {
	case err := <-synced:
		if err != nil {
			return fmt.Errorf("write the caches to the drive: %w", err)
		}
	case <-ctx.Done():
		return fmt.Errorf("write the caches to the drive: %w", ctx.Err())
	}
	return writeFileDurably(filepath.Join(e.options.DataDirectory, "agent"), cachesMarkFile, []byte(use.boot+" "+markSaved+"\n"))
}

// hostBootID is the number Linux gives each start of its kernel, the host's also inside a
// container.
func hostBootID() (string, error) {
	content, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return "", err
	}
	id, err := uuid.Parse(strings.TrimSpace(string(content)))
	if err != nil {
		return "", err
	}
	return id.String(), nil
}
