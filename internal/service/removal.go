package service

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"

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
// inspected: it is moved into the trash under a new name, checked to be the inspected entry, and
// removed there. An entry that is not the inspected one is moved back, or kept in the trash under
// a name no pass empties, and errReplaced answered. It answers the bytes of the regular files the
// entry held; a missing entry holds none.
func (m remover) discard(ctx context.Context, path string, inspected fs.FileInfo) (int64, error) {
	if m.trash == nil {
		return 0, errNoTrash
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if m.beforeMove != nil {
		m.beforeMove(path)
	}
	name := uuid.NewString()
	if err := m.data.Rename(path, trashDirectory+"/"+name); err != nil {
		return 0, ignoreMissing(err)
	}
	moved, err := m.trash.Lstat(name)
	if err != nil || !os.SameFile(inspected, moved) {
		if backError := m.data.Rename(trashDirectory+"/"+name, path); backError != nil {
			backError = m.trash.Rename(name, name+keptSuffix)
			err = errors.Join(err, backError)
		}
		return 0, errors.Join(fmt.Errorf("%s: %w", path, errReplaced), err)
	}
	return m.remove(ctx, m.trash, name)
}

// keptSuffix marks an entry of the trash that a removal moved there although it was not the one
// decided on, and could not move back: no pass removes it.
const keptSuffix = ".replaced"

// emptyTrash removes what a pass that stopped left in the trash, a bounded batch of names at a
// time; only the names a removal gives are touched.
func (m remover) emptyTrash(ctx context.Context) (int64, error) {
	if m.trash == nil {
		return 0, errNoTrash
	}
	ids, err := directoryIDs(ctx, m.trash)
	if err != nil {
		return 0, err
	}
	var total int64
	for _, id := range ids {
		size, err := m.remove(ctx, m.trash, id.String())
		total += size
		if err != nil {
			return total, err
		}
	}
	return total, nil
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
