package service

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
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

// remover removes entries below a directory handle (os.Root) that no link leads out of (B75): a
// workspace is what a sandbox wrote. Nothing is named by a path string: every step works on the
// handle of the directory above it, a link is removed itself, never followed, and a directory is
// used only when the opened one is the one inspected. beforeOpen is a test's seam between the
// inspection and the opening of a directory.
type remover struct {
	beforeOpen func(name string)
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
// when ctx ends; what is left is removed by the next pass.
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
	size, err := m.removeOpened(ctx, parent, name, directory, inspected)
	return size, errors.Join(err, directory.Close())
}

// removeOpened empties directory, the opened entry name of parent as it was inspected, and then
// removes name, after checking that name is still that directory: what was decided on is what
// goes. The caller closes directory.
func (m remover) removeOpened(ctx context.Context, parent *os.Root, name string, directory *os.Root, inspected fs.FileInfo) (int64, error) {
	size, err := m.removeContents(ctx, directory)
	if err != nil {
		return size, err
	}
	current, err := parent.Lstat(name)
	if errors.Is(err, fs.ErrNotExist) {
		return size, nil
	}
	if err != nil || !os.SameFile(inspected, current) {
		return size, errors.Join(fmt.Errorf("%s: %w", name, errReplaced), err)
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
