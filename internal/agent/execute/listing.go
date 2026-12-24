package execute

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/imagecache"
	"github.com/govengers/builder/internal/model"
)

// listingLife is how long a listing that was cut short waits to be gone on with; then it is made
// anew.
const listingLife = time.Hour

// settleWait is the time between two looks at what a listing found and somebody changes meanwhile.
const settleWait = 10 * time.Millisecond

// listing is one listing of UnusedEntries. The caches may be more than one call has the time to
// read, so it is gone on with directory by directory where the last call was cut, and what it found
// so far stays: a listing that began anew each time would never see the caches behind a large one,
// nor all of them together.
type listing struct {
	walks     []*walk // those still to end, the first under way
	found     []pending
	watches   []*imagecache.Watch // of the caches of what is found
	resumed   bool                // it was cut, and what it found before is to be looked at again
	continued time.Time
}

// pending is a removable of a listing gone on with later (imagecache.Listed).
type pending interface {
	Removable
	Standing() (gone, known bool)
	Unchanged() (bool, error) // looks at the disk
	Seen()
	Doubt()
}

// walk reads the regular files below a directory, links not followed, a directory at a time.
type walk struct {
	project uuid.UUID
	what    string // for its failures
	root    string
	left    []string    // the directories still to read, below root
	files   []string    // the files still to look at of those read
	idle    func() bool // a walk of what a sandbox mounts by now ends; asked before each part
	file    func(name string, information fs.FileInfo)
	// ended is called at the walk's end, with whether all of it could be read.
	ended func(whole bool)
	// unread are the directories and files that could not be read and are not said yet, partly that
	// there were any.
	unread []error
	partly bool
}

// beginListing lists what is to be read: the caches of every image and the downloads that no
// sandbox mounts; of the latter only those unused for downloadLife.
func (e *Executor) beginListing(unused *Unused, now time.Time) (*listing, error) {
	projects, err := e.cachedProjects()
	if err != nil {
		return nil, err
	}
	begun := &listing{}
	for _, project := range projects {
		images, err := (&projectCaches{executor: e, project: project}).images()
		if err != nil {
			unused.passOver(project, "the image caches", err)
		}
		for _, image := range images {
			begun.walks = append(begun.walks, e.walkImage(begun, image, now))
		}
		watch := e.cacheUses.WatchProject(project)
		if !watch.Look() {
			continue // in use, and with it its downloads
		}
		begun.watches = append(begun.watches, watch)
		for _, cache := range model.SandboxCaches {
			used, found := modified(filepath.Join(e.projectDirectory(project), cache.Name))
			if found && !cache.PerImage && used.Before(now.Add(-downloadLife)) {
				begun.walks = append(begun.walks, e.walkDownload(begun, project, &download{
					Listed: watch.Listing(), executor: e, parent: e.projectDirectory(project), name: cache.Name, used: used,
				}))
			}
		}
	}
	return begun, nil
}

// walkImage finds the entries of one image's caches untouched for an hour before now, whatever else
// of them cannot be read.
func (e *Executor) walkImage(into *listing, image *imageCaches, now time.Time) *walk {
	caches := &imagecache.Caches{Watch: e.cacheUses.WatchImage(image.project, image.name), Images: e.imagesDirectory(image.project), Image: image.name}
	into.watches = append(into.watches, caches.Watch)
	return &walk{
		project: image.project, what: "the image caches", root: filepath.Join(caches.Images, image.name), left: []string{"."},
		idle: caches.Look,
		file: func(name string, information fs.FileInfo) {
			if entry, idle := caches.Idle(name, information, now); idle {
				into.found = append(into.found, entry)
			}
		},
		ended: func(bool) {},
	}
}

// walkDownload measures a cache of downloads and finds it as a whole, but not where a part of it
// could not be read.
func (e *Executor) walkDownload(into *listing, project uuid.UUID, cache *download) *walk {
	return &walk{
		project: project, what: "the " + cache.name + " cache", root: filepath.Join(cache.parent, cache.name), left: []string{"."},
		idle: cache.Look,
		file: func(_ string, information fs.FileInfo) { cache.bytes += imagecache.Blocks(information) },
		ended: func(whole bool) {
			if whole {
				into.found = append(into.found, cache)
			}
		},
	}
}

// advance goes on with the listing until it is whole or ctx ends, whose error it answers then.
func (l *listing) advance(ctx context.Context, unused *Unused) error {
	for ; len(l.walks) > 0; l.walks = l.walks[1:] {
		walk := l.walks[0]
		if !walk.idle() {
			continue
		}
		err := walk.advance(ctx)
		if len(walk.unread) > 0 { // said now: the caches may be mounted before the walk goes on
			unused.passOver(walk.project, walk.what, errors.Join(walk.unread...))
			walk.unread, walk.partly = nil, true
		}
		if err != nil {
			l.resumed = true
			l.look()
			return err
		}
		walk.ended(!walk.partly)
	}
	return l.settle(ctx, unused)
}

// advance looks at the files and reads the directories still left until none is or ctx ends, whose
// error it answers then. A walk that is gone on with opens its root again: what lies there may be
// another directory by then, whose files are read as well as the first one's.
func (w *walk) advance(ctx context.Context) error {
	root, err := os.OpenRoot(w.root)
	if err != nil {
		w.pass(err)
		return nil
	}
	defer func() { _ = root.Close() }() // a directory handle
	for len(w.files)+len(w.left) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		if last := len(w.files) - 1; last >= 0 {
			name := w.files[last]
			w.files = w.files[:last]
			information, err := root.Lstat(name)
			w.pass(err)
			if err == nil && information.Mode().IsRegular() {
				w.file(name, information)
			}
			continue
		}
		if err := w.read(ctx, root); err != nil {
			return err
		}
	}
	return nil
}

// read reads the names in the last directory left, in batches between which ctx may end it; the
// directory is then read anew.
func (w *walk) read(ctx context.Context, root *os.Root) error {
	last := len(w.left) - 1
	directory := w.left[last]
	var files, directories []string
	opened, err := root.Open(directory)
	if err == nil {
		defer func() { _ = opened.Close() }() // a directory handle
	}
	for err == nil {
		var entries []fs.DirEntry
		entries, err = opened.ReadDir(listBatch)
		for _, entry := range entries {
			switch name := path.Join(directory, entry.Name()); {
			case entry.IsDir():
				directories = append(directories, name)
			case entry.Type().IsRegular():
				files = append(files, name)
			}
		}
		if len(entries) == listBatch && ctx.Err() != nil {
			return ctx.Err()
		}
	}
	if !errors.Is(err, io.EOF) {
		w.pass(err)
	}
	slices.Sort(directories) // a fixed order
	w.left, w.files = append(w.left[:last], directories...), files
	return nil
}

// settle looks again, once all is read, at what an earlier part found and at what somebody used or
// cleaned up beside since it was seen, until all that is left was seen as it is, or ctx ends, whose
// error it answers then: only of such a listing is the sum of what may go known.
func (l *listing) settle(ctx context.Context, unused *Unused) error {
	if l.resumed {
		for _, one := range l.found {
			one.Doubt()
		}
		l.resumed = false
	}
	for {
		l.look()
		l.found = slices.DeleteFunc(l.found, func(one pending) bool {
			gone, known := one.Standing()
			if gone || known || ctx.Err() != nil {
				return gone
			}
			unchanged, err := one.Unchanged()
			if err != nil {
				unused.Unreadable = append(unused.Unreadable, fmt.Errorf("a cache listed before: %w", err))
			}
			one.Seen()
			return !unchanged
		})
		l.look()
		if !slices.ContainsFunc(l.found, func(one pending) bool { gone, known := one.Standing(); return !gone && !known }) {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		time.Sleep(settleWait) // a cleanup beside is under way there, or a sandbox came and went
	}
}

// removables answers what the listing found that nobody uses, and forgets the rest.
func (l *listing) removables() []Removable {
	var removables []Removable
	l.found = slices.DeleteFunc(l.found, func(one pending) bool {
		gone, _ := one.Standing()
		if !gone {
			removables = append(removables, one)
		}
		return gone
	})
	return removables
}

func (l *listing) look() {
	for _, watch := range l.watches {
		watch.Look()
	}
}

// pass passes over what could not be read; what went meanwhile is nothing to say.
func (w *walk) pass(err error) {
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		w.unread = append(w.unread, err)
	}
}
