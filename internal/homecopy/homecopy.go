// Package homecopy fills a sandbox's home with the files its image has there (design B178). The
// image is not trusted: no link is followed, nothing but a regular file is opened, and no set-uid,
// set-gid or sticky bit is carried over.
package homecopy

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"syscall"
)

// MaximumDepth is how deep a home's directories may nest: no tool's tree comes near it, and each
// level holds two open directories while it is filled.
const MaximumDepth = 100

// The most a sandbox copies (B178): far above what a toolchain keeps in a home (a baked
// PostgreSQL is under 200 MiB), under the 10 GiB a pod's own layer allows, and small enough to be
// copied within a container's start.
const (
	MaximumBytes   int64 = 2 << 30
	MaximumEntries       = 200_000
)

// ExitTooLarge is the exit status of the copy's process for ErrTooLarge: an image's doing, the
// same on every host, unlike any other failure.
const ExitTooLarge = 3

// ErrTooLarge is a home above the bounds.
var ErrTooLarge = errors.New("the image's home is larger than a sandbox copies")

// Bounds are the most a copy takes: the files' bytes and the entries of every kind. Its directories
// nest MaximumDepth deep at most.
type Bounds struct {
	Bytes   int64
	Entries int
}

// listBatch bounds the entries of a directory listed at once.
const listBatch = 1024

// Copy fills the empty directory with what home holds: directories, regular files with their
// permission bits and modification times, and links as links. It returns the paths it left out:
// pipes, sockets and devices, and what this process may not read, which the sandbox's user could
// not read either. A home that does not exist leaves the directory empty.
func Copy(ctx context.Context, home, directory string, bounds Bounds) (skipped []string, err error) {
	info, err := os.Lstat(home)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if errors.Is(err, fs.ErrPermission) { // the sandbox's user could not read it either
		return []string{"."}, nil
	}
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("the image's home %s is no directory (%s)", home, info.Mode().Type())
	}
	source, err := os.OpenRoot(home)
	if errors.Is(err, fs.ErrPermission) { // an image whose home is closed to the user ran before
		return []string{"."}, nil
	}
	if err != nil {
		return nil, err
	}
	defer func() { _ = source.Close() }() // a directory handle
	target, err := os.OpenRoot(directory)
	if err != nil {
		return nil, err
	}
	defer func() { _ = target.Close() }() // a directory handle
	copying := &copying{left: bounds}
	if err := copying.directory(ctx, level{source: source, target: target}); err != nil {
		return copying.skipped, err
	}
	return copying.skipped, nil
}

// copying is one Copy: what the bounds still allow and what was left out.
type copying struct {
	left    Bounds
	skipped []string
}

// level is one directory of the home and its copy. Each has handles of its own, so that a name is
// looked up in its directory alone: through one handle of the home every look would walk the whole
// path again, which costs the square of the depth.
type level struct {
	source, target *os.Root
	path           string // below the home, "" for the home itself
	depth          int
}

func (l level) of(name string) string { return path.Join(l.path, name) }

// named is the path as the report says it, "." for the home itself.
func (l level) named() string { return path.Join(".", l.path) }

// directory copies the entries of the directory of here, which the target has already.
func (c *copying) directory(ctx context.Context, here level) error {
	listed, err := here.source.Open(".")
	if errors.Is(err, fs.ErrPermission) {
		c.skipped = append(c.skipped, here.named())
		return nil
	}
	if err != nil {
		return err
	}
	defer func() { _ = listed.Close() }() // only read
	for {
		entries, err := listed.ReadDir(listBatch)
		for _, entry := range entries {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := c.entry(ctx, here, entry.Name()); err != nil {
				return err
			}
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if errors.Is(err, fs.ErrPermission) {
			c.skipped = append(c.skipped, here.named())
			return nil
		}
		if err != nil {
			return err
		}
	}
}

func (c *copying) entry(ctx context.Context, here level, name string) error {
	if c.left.Entries--; c.left.Entries < 0 {
		return fmt.Errorf("%w: too many entries, at %s", ErrTooLarge, here.of(name))
	}
	info, err := here.source.Lstat(name)
	if errors.Is(err, fs.ErrPermission) { // a directory that may be listed and not entered
		c.skipped = append(c.skipped, here.of(name))
		return nil
	}
	if err != nil {
		return err
	}
	switch mode := info.Mode(); {
	case mode.IsDir():
		return c.subdirectory(ctx, here, name, info)
	case mode&fs.ModeSymlink != 0:
		pointsAt, err := here.source.Readlink(name)
		if err != nil {
			return err
		}
		return here.target.Symlink(pointsAt, name)
	case mode.IsRegular():
		return c.file(here, name, info)
	default: // a pipe, a socket or a device: opening one may block or reach the node
		c.skipped = append(c.skipped, here.of(name))
		return nil
	}
}

// subdirectory makes the directory writable while it is filled and gives it its bits afterwards,
// with its owner's always, so that the sandbox's user, who owns the copy, can remove it.
func (c *copying) subdirectory(ctx context.Context, here level, name string, info fs.FileInfo) error {
	if here.depth == MaximumDepth {
		return fmt.Errorf("%w: directories nested deeper than %d, at %s", ErrTooLarge, MaximumDepth, here.of(name))
	}
	if err := here.target.Mkdir(name, 0o700); err != nil {
		return err
	}
	if err := c.below(ctx, here, name); err != nil {
		return err
	}
	return errors.Join(here.target.Chmod(name, info.Mode().Perm()|0o700), here.target.Chtimes(name, info.ModTime(), info.ModTime()))
}

// below fills the copy's directory name from the home's.
func (c *copying) below(ctx context.Context, here level, name string) error {
	source, err := here.source.OpenRoot(name)
	if errors.Is(err, fs.ErrPermission) {
		c.skipped = append(c.skipped, here.of(name))
		return nil
	}
	if err != nil {
		return err
	}
	defer func() { _ = source.Close() }() // a directory handle
	target, err := here.target.OpenRoot(name)
	if err != nil {
		return err
	}
	defer func() { _ = target.Close() }() // a directory handle
	return c.directory(ctx, level{source: source, target: target, path: here.of(name), depth: here.depth + 1})
}

func (c *copying) file(here level, name string, info fs.FileInfo) (err error) {
	// without blocking: should the entry have become a pipe since it was looked at
	source, err := here.source.OpenFile(name, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if errors.Is(err, fs.ErrPermission) {
		c.skipped = append(c.skipped, here.of(name))
		return nil
	}
	if err != nil {
		return err
	}
	defer func() { _ = source.Close() }() // only read
	if opened, err := source.Stat(); err != nil || !opened.Mode().IsRegular() {
		return errors.Join(err, fmt.Errorf("%s is no regular file any more", here.of(name)))
	}
	target, err := here.target.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, target.Close()) }()
	// one byte more than is left tells a file that does not fit from one that fills the bound
	written, err := io.Copy(target, io.LimitReader(source, c.left.Bytes+1))
	if err != nil {
		return err
	}
	if c.left.Bytes -= written; c.left.Bytes < 0 {
		return fmt.Errorf("%w: too many bytes, at %s", ErrTooLarge, here.of(name))
	}
	if err := target.Chmod(info.Mode().Perm()); err != nil {
		return err
	}
	return here.target.Chtimes(name, info.ModTime(), info.ModTime())
}
