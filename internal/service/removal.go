package service

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"strconv"
	"strings"

	"github.com/google/uuid"
)

// errNotADirectory is an entry housekeeping expected to be a directory the server wrote: a link
// or a file in its place is never followed (B75).
var errNotADirectory = errors.New("not a directory")

// errReplaced is a directory that was swapped for another entry between its inspection and its
// opening, or between its emptying and its removal.
var errReplaced = errors.New("replaced while it was removed")

// readBatch is how many entries one read of a directory takes: a directory of any size is read
// in bounded steps, the context checked between them.
const readBatch = 256

// trashDirectory is the directory of the data directory into which housekeeping moves what it
// removes: only the server writes there, and nothing mounts it.
const trashDirectory = "trash"

// remover removes entries below directory handles (os.Root) that no link leads out of (B75): a
// workspace is what a sandbox wrote. An entry decided on is moved into the trash directory of the
// data directory (data) by one rename on the same file system, its inode checked there against
// the one inspected, and only then emptied and unlinked there, through handles: whatever takes its
// name meanwhile is never what goes. A link is removed itself, never followed, and a directory is
// used only when the opened one is the one inspected. beforeOpen is a test's seam between the
// inspection and the opening of a directory, beforeMove one before the move into the trash.
type remover struct {
	data       *os.Root
	trash      *os.Root
	beforeOpen func(name string)
	beforeMove func(path string)
}

// errNoTrash is a removal before the remover has its data directory's handles (within).
var errNoTrash = errors.New("the remover has no trash directory")

// within answers the remover of one pass: data is the data directory's handle, and its trash
// directory is created when missing and opened.
func (m remover) within(data *os.Root) (remover, error) {
	if err := data.MkdirAll(trashDirectory, 0o750); err != nil {
		return remover{}, fmt.Errorf("create the trash directory: %w", err)
	}
	trash, _, err := m.openDirectory(data, trashDirectory, false)
	if err != nil {
		return remover{}, err
	}
	m.data, m.trash = data, trash
	return m, nil
}

// close closes the trash directory's handle.
func (m remover) close() error {
	if m.trash == nil {
		return nil
	}
	return m.trash.Close()
}

// discard removes the entry at path, relative to the data directory, which was inspected as
// inspected. It is moved into the trash under a pending name that carries the inspected identity
// (device and inode) and that no pass empties as such; there its identity is checked, and only an
// entry that matches is promoted to a removable name and removed. One that does not match is
// quarantined (B75): nothing is ever moved back over a name another entry may hold by then. It
// answers the bytes of the regular files the entry held; a missing entry holds none.
func (m remover) discard(ctx context.Context, path string, inspected fs.FileInfo) (int64, error) {
	return m.discardThen(ctx, path, inspected, func() {})
}

// discardThen is discard, calling moved once the entry left its path for the trash, before the
// trash is emptied of it: whoever waits for the path may have it from then on.
func (m remover) discardThen(ctx context.Context, path string, inspected fs.FileInfo, moved func()) (int64, error) {
	if m.trash == nil {
		return 0, errNoTrash
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	pending, err := pendingName(inspected)
	if err != nil {
		return 0, err
	}
	if m.beforeMove != nil {
		m.beforeMove(path)
	}
	if err := m.data.Rename(path, trashDirectory+"/"+pending); err != nil {
		return 0, ignoreMissing(err)
	}
	moved()
	return m.settle(ctx, pending)
}

// settle checks the identity of a pending entry of the trash against the one in its name: a match
// is promoted and removed, anything else quarantined, and errReplaced answered.
func (m remover) settle(ctx context.Context, pending string) (int64, error) {
	staged, parsed := parsePending(pending)
	moved, err := m.trash.Lstat(pending)
	if err != nil {
		return 0, ignoreMissing(err)
	}
	movedDevice, movedInode, known := identity(moved)
	id := staged.id
	if !parsed {
		id = uuid.New()
	}
	if !parsed || !known || movedDevice != staged.device || movedInode != staged.inode {
		quarantine := id.String() + quarantineSuffix
		return 0, errors.Join(fmt.Errorf("%s: %w; quarantined as %s", pending, errReplaced, quarantine), m.trash.Rename(pending, quarantine))
	}
	if err := m.trash.Rename(pending, id.String()); err != nil {
		return 0, fmt.Errorf("promote %s: %w", pending, err)
	}
	return m.remove(ctx, m.trash, id.String())
}

// The names of the trash: <uuid> is removable, pending-<uuid>-<device>-<inode> waits for its
// identity check, <uuid>.replaced is quarantined and never removed by a pass.
const (
	pendingPrefix    = "pending-"
	quarantineSuffix = ".replaced"
)

func pendingName(inspected fs.FileInfo) (string, error) {
	device, inode, known := identity(inspected)
	if !known {
		return "", errors.New("the file system gives no device and inode to check a removal against")
	}
	return fmt.Sprintf("%s%s-%d-%d", pendingPrefix, uuid.NewString(), device, inode), nil
}

// pendingEntry is what the name of a pending entry of the trash says.
type pendingEntry struct {
	id     uuid.UUID
	device uint64
	inode  uint64
}

func parsePending(name string) (pendingEntry, bool) {
	rest, isPending := strings.CutPrefix(name, pendingPrefix)
	if !isPending || len(rest) < 37 {
		return pendingEntry{}, false
	}
	id, err := uuid.Parse(rest[:36])
	if err != nil || rest[36] != '-' {
		return pendingEntry{}, false
	}
	deviceText, inodeText, found := strings.Cut(rest[37:], "-")
	device, deviceError := strconv.ParseUint(deviceText, 10, 64)
	inode, inodeError := strconv.ParseUint(inodeText, 10, 64)
	return pendingEntry{id: id, device: device, inode: inode}, found && deviceError == nil && inodeError == nil
}

// emptyTrash finishes what a pass that stopped left in the trash, a bounded batch of names at a
// time: a removable entry goes, a pending one is settled by the identity in its name, a
// quarantined one stays. It answers the bytes it freed and the entries in quarantine.
func (m remover) emptyTrash(ctx context.Context) (int64, int, error) {
	if m.trash == nil {
		return 0, 0, errNoTrash
	}
	names, err := allNames(ctx, m.trash)
	if err != nil {
		return 0, 0, err
	}
	var total int64
	quarantined := 0
	var failures []error
	for _, name := range names {
		var size int64
		switch {
		case strings.HasSuffix(name, quarantineSuffix):
			quarantined++
			continue
		case strings.HasPrefix(name, pendingPrefix):
			size, err = m.settle(ctx, name)
			if errors.Is(err, errReplaced) {
				quarantined++
			}
		default:
			if id, parseError := uuid.Parse(name); parseError != nil || id.String() != name {
				continue // not a name a removal gives
			}
			size, err = m.remove(ctx, m.trash, name)
		}
		total += size
		failures = append(failures, err)
		if ctx.Err() != nil {
			break
		}
	}
	return total, quarantined, errors.Join(failures...)
}

// allNames reads every name of directory, a bounded batch at a time; it stops when ctx ends.
func allNames(ctx context.Context, directory *os.Root) ([]string, error) {
	listing, err := directory.Open(".")
	if err != nil {
		return nil, fmt.Errorf("list %s: %w", directory.Name(), err)
	}
	defer func() { _ = listing.Close() }() // a directory handle
	var names []string
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		batch, err := listing.Readdirnames(readBatch)
		names = append(names, batch...)
		if errors.Is(err, io.EOF) || len(batch) == 0 {
			return names, nil
		}
		if err != nil {
			return nil, fmt.Errorf("list %s: %w", directory.Name(), err)
		}
	}
}

// openDirectory opens the directory name of parent as a handle of its own: a link or a file in
// its place is errNotADirectory, a directory swapped meanwhile errReplaced. With restore, a
// directory its owner cannot read, write or enter (a sandbox may leave one with mode 000) gets
// the owner's permissions back first, through the parent's handle; the inode is checked to be the
// inspected one before it is opened. os.Root has no chmod that refuses a link, so a link swapped in
// at that instant has its target, which lies inside the data directory, made accessible to the
// server's own user, and the swap is then refused: no file leaves the server's reach, none is
// removed.
func (m remover) openDirectory(parent *os.Root, name string, restore bool) (*os.Root, fs.FileInfo, error) {
	inspected, err := parent.Lstat(name)
	if err != nil {
		return nil, nil, err
	}
	if !inspected.IsDir() {
		return nil, inspected, fmt.Errorf("%s: %w", name, errNotADirectory)
	}
	if restore && inspected.Mode().Perm()&0o700 != 0o700 {
		if inspected, err = restorePermissions(parent, name, inspected); err != nil {
			return nil, nil, err
		}
	}
	if m.beforeOpen != nil {
		m.beforeOpen(name)
	}
	directory, err := parent.OpenRoot(name)
	if err != nil {
		return nil, inspected, fmt.Errorf("open %s: %w", name, err)
	}
	opened, err := directory.Stat(".")
	if err != nil || !os.SameFile(inspected, opened) {
		return nil, inspected, errors.Join(fmt.Errorf("%s: %w", name, errReplaced), err, directory.Close())
	}
	return directory, inspected, nil
}

// restorePermissions gives the owner of the directory name of parent read, write and entry, and
// answers it inspected anew; errReplaced when the entry is no longer the inspected directory.
func restorePermissions(parent *os.Root, name string, inspected fs.FileInfo) (fs.FileInfo, error) {
	if err := parent.Chmod(name, inspected.Mode().Perm()|0o700); err != nil {
		return nil, fmt.Errorf("make %s accessible: %w", name, err)
	}
	again, err := parent.Lstat(name)
	if err != nil || !again.IsDir() || !os.SameFile(inspected, again) {
		return nil, errors.Join(fmt.Errorf("%s: %w", name, errReplaced), err)
	}
	return again, nil
}

// remove removes the entry name of parent, a directory with everything in it, and answers the
// bytes of the regular files it held. A missing entry holds none. It stops between two entries
// when ctx ends; what is left is removed by the next pass. It serves for what lies in the trash,
// which only the server writes.
func (m remover) remove(ctx context.Context, parent *os.Root, name string) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	directory, inspected, err := m.openDirectory(parent, name, true)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return 0, nil
	case errors.Is(err, errNotADirectory):
		return regularSize(inspected), ignoreMissing(parent.Remove(name))
	case err != nil:
		return 0, err
	}
	size, err := m.removeContents(ctx, directory)
	if err = errors.Join(err, directory.Close()); err != nil {
		return size, err
	}
	return size, ignoreMissing(parent.Remove(name))
}

// removeContents removes every entry of directory, a bounded batch of names at a time; the
// directory is read anew after each batch, so entries removed meanwhile never confuse the read.
func (m remover) removeContents(ctx context.Context, directory *os.Root) (int64, error) {
	var total int64
	for {
		names, err := readNames(directory)
		if err != nil || len(names) == 0 {
			return total, err
		}
		for _, entry := range names {
			size, err := m.remove(ctx, directory, entry)
			total += size
			if err != nil {
				return total, err
			}
		}
	}
}

// readNames reads at most readBatch names of directory.
func readNames(directory *os.Root) ([]string, error) {
	listing, err := directory.Open(".")
	if err != nil {
		return nil, fmt.Errorf("list %s: %w", directory.Name(), err)
	}
	names, err := listing.Readdirnames(readBatch)
	if errors.Is(err, io.EOF) {
		err = nil
	}
	if err = errors.Join(err, listing.Close()); err != nil {
		return nil, fmt.Errorf("list %s: %w", directory.Name(), err)
	}
	return names, nil
}

// size adds up the regular files below the directory name of parent, links not followed, a
// bounded batch of entries at a time; it stops when ctx ends. A missing entry, and a directory the
// server cannot open, hold none: measuring changes nothing.
func (m remover) size(ctx context.Context, parent *os.Root, name string) (int64, error) {
	directory, inspected, err := m.openDirectory(parent, name, false)
	switch {
	case errors.Is(err, fs.ErrNotExist), errors.Is(err, fs.ErrPermission):
		return 0, nil
	case errors.Is(err, errNotADirectory):
		return regularSize(inspected), nil
	case err != nil:
		return 0, err
	}
	defer func() { _ = directory.Close() }() // a directory handle
	listing, err := directory.Open(".")
	if err != nil {
		return 0, ignorePermission(err)
	}
	defer func() { _ = listing.Close() }() // a directory handle
	var total int64
	for {
		if err := ctx.Err(); err != nil {
			return total, err
		}
		names, err := listing.Readdirnames(readBatch)
		for _, entry := range names {
			information, statError := directory.Lstat(entry)
			switch {
			case statError != nil:
				continue // gone meanwhile
			case information.IsDir():
				nested, err := m.size(ctx, directory, entry)
				total += nested
				if err != nil {
					return total, err
				}
			default:
				total += regularSize(information)
			}
		}
		if errors.Is(err, io.EOF) || len(names) == 0 {
			return total, nil
		}
		if err != nil {
			return total, fmt.Errorf("measure %s: %w", name, err)
		}
	}
}

func regularSize(information fs.FileInfo) int64 {
	if information.Mode().IsRegular() {
		return information.Size()
	}
	return 0
}

func ignoreMissing(err error) error {
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	return err
}

func ignorePermission(err error) error {
	if errors.Is(err, fs.ErrPermission) {
		return nil
	}
	return err
}
