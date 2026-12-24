package imagecache

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"time"
)

// Caches are the caches of one image of a project, Image the image's name in Images, the project's
// images directory, under the watch of their uses.
type Caches struct {
	*Watch
	Images string
	Image  string
}

// IdleEntry is an entry of an image's caches untouched for an hour when it was listed: what an agent
// may take across all its projects while no sandbox mounts the caches (B172). It keeps no directory
// open.
type IdleEntry struct {
	Listed
	entry
	images string
}

// Idle is the file name, a path below the image's directory, as an IdleEntry; false for one touched
// within the hour before now and for a cache's own files.
func (c *Caches) Idle(name string, information fs.FileInfo, now time.Time) (*IdleEntry, bool) {
	name = path.Join(c.Image, name)
	if depth(name) < fileDepth || !information.ModTime().Before(now.Add(-evictionAge)) {
		return nil, false
	}
	return &IdleEntry{
		Listed: c.Listing(), images: c.Images,
		entry: entry{name: name, image: c.Image, modified: information.ModTime(), bytes: Blocks(information)},
	}, true
}

// Used is the entry's last use: Go, and golangci-lint as it, marks an entry it looks up by its time.
func (i *IdleEntry) Used() time.Time { return i.modified }

// Bytes are the entry's blocks on the disk.
func (i *IdleEntry) Bytes() int64 { return i.bytes }

// Unchanged looks whether the entry is still the file it was with the time it had.
func (i *IdleEntry) Unchanged() (bool, error) {
	information, err := os.Lstat(filepath.Join(i.images, filepath.FromSlash(i.name)))
	if err != nil {
		return false, ignoreMissing(err)
	}
	return i.is(information), nil
}

// Remove removes the entry under its image's claim, for which a sandbox that starts meanwhile
// waits; false where a sandbox mounts the cache by now or used the entry since.
func (i *IdleEntry) Remove(context.Context) (bool, error) {
	done, claimed := i.Claim()
	if !claimed {
		return false, nil
	}
	defer done()
	images, err := os.OpenRoot(i.images)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer func() { _ = images.Close() }() // a directory handle
	if !i.untouched(images) {
		return false, nil
	}
	return i.remove(images)
}
