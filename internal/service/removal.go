package service

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
)

// errNotADirectory is an entry housekeeping expected to be a directory the server wrote: a link
// or a file in its place is never followed (B75).
var errNotADirectory = errors.New("not a directory")

// errReplaced is a directory that was swapped for another entry between its inspection and its
// opening.
var errReplaced = errors.New("replaced while it was opened")

// remover removes entries below a directory handle (os.Root) that no link leads out of (B75): a
// workspace is what a sandbox wrote. Nothing is named by a path string: every step works on the
// handle of the directory above it, a link is removed itself, never followed, and a directory is
// opened only when the opened one is the one inspected. beforeOpen is a test's seam between the
// inspection and the opening of a directory.
type remover struct {
	beforeOpen func(name string)
}

// openDirectory opens the directory name of parent as a handle of its own: a link or a file in
// its place is errNotADirectory, a directory swapped meanwhile errReplaced.
func (m remover) openDirectory(parent *os.Root, name string) (*os.Root, fs.FileInfo, error) {
	inspected, err := parent.Lstat(name)
	if err != nil {
		return nil, nil, err
	}
	if !inspected.IsDir() {
		return nil, inspected, fmt.Errorf("%s: %w", name, errNotADirectory)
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

// remove removes the entry name of parent, a directory with everything in it, and answers the
// bytes of the regular files it held. A missing entry holds none. It stops between two entries
// when ctx ends; what is left is removed by the next pass. A directory is made writable through
// its own handle first: Go's module cache leaves read-only ones.
func (m remover) remove(ctx context.Context, parent *os.Root, name string) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	directory, inspected, err := m.openDirectory(parent, name)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return 0, nil
	case errors.Is(err, errNotADirectory):
		return regularSize(inspected), ignoreMissing(parent.Remove(name))
	case err != nil:
		return 0, err
	}
	size, err := m.removeContents(ctx, directory, inspected.Mode().Perm())
	if err = errors.Join(err, directory.Close()); err != nil {
		return size, err
	}
	return size, ignoreMissing(parent.Remove(name))
}

// removeContents removes every entry of directory.
func (m remover) removeContents(ctx context.Context, directory *os.Root, mode fs.FileMode) (int64, error) {
	if err := directory.Chmod(".", mode|0o700); err != nil {
		return 0, fmt.Errorf("make %s writable: %w", directory.Name(), err)
	}
	listing, err := directory.Open(".")
	if err != nil {
		return 0, fmt.Errorf("list %s: %w", directory.Name(), err)
	}
	names, err := listing.Readdirnames(-1)
	if err = errors.Join(err, listing.Close()); err != nil {
		return 0, fmt.Errorf("list %s: %w", directory.Name(), err)
	}
	var total int64
	for _, entry := range names {
		size, err := m.remove(ctx, directory, entry)
		total += size
		if err != nil {
			return total, err
		}
	}
	return total, nil
}

// size adds up the regular files below the entry name of parent, links not followed; it stops
// when ctx ends. A missing entry holds none.
func size(ctx context.Context, parent *os.Root, name string) (int64, error) {
	var total int64
	err := fs.WalkDir(parent.FS(), name, func(_ string, entry fs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.Type().IsRegular() {
			if information, err := entry.Info(); err == nil {
				total += information.Size()
			}
		}
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("measure %s: %w", name, err)
	}
	return total, nil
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
