package execute

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/imagecache"
	"github.com/govengers/builder/internal/model"
)

// Removable is something of the agent's on its disk that nothing used when it was listed: the
// candidate of an agent that gives way on a full disk (B172).
type Removable interface {
	// Used is when a sandbox last used it.
	Used() time.Time
	// Bytes are its blocks on the disk; 0 where the listing does not measure them.
	Bytes() int64
	// Remove removes it under a claim of its own, for which a sandbox that wants it waits; false,
	// and nothing removed, where one uses it by now or used it since the listing.
	Remove(ctx context.Context) (bool, error)
}

// Unused are the removables of a listing, in no order, and what it passed over because it could
// not read it.
type Unused struct {
	Removables []Removable
	Unreadable []error
}

// Add adds another listing.
func (u *Unused) Add(other Unused) {
	u.Removables = append(u.Removables, other.Removables...)
	u.Unreadable = append(u.Unreadable, other.Unreadable...)
}

func (u *Unused) passOver(project uuid.UUID, what string, err error) {
	u.Unreadable = append(u.Unreadable, fmt.Errorf("%s of project %s: %w", what, project, err))
}

// downloadLife is how long a project's downloads stay unused before UnusedEntries offers them, as
// an entry of an image cache does (imagecache.Idle).
const downloadLife = time.Hour

// UnusedEntries lists, over all projects, what may go piece by piece: the entries of image caches
// no sandbox mounts, and the downloads of a project no sandbox mounts, each cache of downloads as a
// whole, since a part of one would break it; all unused for an hour before now. It reads the
// directories of every such cache, so it is for a slow rhythm. A listing ctx cut short answers what
// it found so far beside the error, and the next call goes on with it; what is mounted meanwhile is in
// no answer. Of such a part only the removal of each thing says whether it may still go, or went;
// what a whole listing answers was all seen as it is, so its sum is the caches'.
func (e *Executor) UnusedEntries(ctx context.Context, now time.Time) (Unused, error) {
	e.listingMutex.Lock()
	defer e.listingMutex.Unlock()
	var unused Unused
	if e.listing == nil || now.Sub(e.listing.continued) > listingLife {
		begun, err := e.beginListing(&unused, now)
		if err != nil {
			return unused, err
		}
		e.listing = begun
	}
	current := e.listing
	current.continued = now
	err := current.advance(ctx, &unused)
	unused.Removables = current.removables()
	if err == nil {
		e.listing = nil
	}
	return unused, err
}

// UnusedCaches lists what may go whole, however short it was unused: every project no sandbox of
// which mounts a cache, its downloads with it, and of a project in use the caches of the images no
// sandbox mounts. It only lists directories and measures nothing, so it is quick on a full disk.
func (e *Executor) UnusedCaches() (Unused, error) {
	e.listingMutex.Lock()
	e.listing = nil // what goes whole would still count in it
	e.listingMutex.Unlock()
	var unused Unused
	projects, err := e.cachedProjects()
	if err != nil {
		return unused, err
	}
	for _, project := range projects {
		caches := &projectCaches{executor: e, project: project}
		images, err := caches.images()
		if err != nil { // the others are not kept waiting for it
			unused.passOver(project, "the caches", err)
			continue
		}
		if !e.cacheUses.Mounted(project) {
			caches.used = caches.lastUse(images)
			unused.Removables = append(unused.Removables, caches)
			continue
		}
		for _, image := range images {
			if !e.cacheUses.InUse(imagecache.Key(project, image.name)) {
				unused.Removables = append(unused.Removables, image)
			}
		}
	}
	return unused, nil
}

// RemoveLeftCaches removes what an interrupted removal left moved aside: at the root of the caches,
// in each project's and in its images'. It ends with ctx, at the next one.
func (e *Executor) RemoveLeftCaches(ctx context.Context) error {
	projects, err := e.cachedProjects()
	if err != nil {
		return err
	}
	directories := []string{e.cachesDirectory()}
	for _, project := range projects {
		directories = append(directories, e.projectDirectory(project), e.imagesDirectory(project))
	}
	var failures []error
	for _, directory := range directories {
		if ctx.Err() != nil {
			break
		}
		failures = append(failures, e.removeAside(ctx, directory))
	}
	return errors.Join(append(failures, ctx.Err())...)
}

// cachedProjects are the projects that have caches, none before the first run.
func (e *Executor) cachedProjects() ([]uuid.UUID, error) {
	entries, err := os.ReadDir(e.cachesDirectory())
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("list the caches: %w", err)
	}
	var projects []uuid.UUID
	for _, entry := range entries {
		if project, err := uuid.Parse(entry.Name()); err == nil && entry.IsDir() {
			projects = append(projects, project)
		}
	}
	return projects, nil
}

func (e *Executor) projectDirectory(project uuid.UUID) string {
	return filepath.Join(e.cachesDirectory(), project.String())
}

func (e *Executor) imagesDirectory(project uuid.UUID) string {
	return filepath.Join(e.projectDirectory(project), model.ImageCachesDirName)
}

// markDownloads marks the use of the project's downloads by a sandbox that mounts them, as layOut
// marks its image's caches: the time of each one's directory, which a cleanup never changes, since
// it takes such a directory whole. A mark that fails only makes them look older to one.
func (e *Executor) markDownloads(project uuid.UUID) {
	now := time.Now()
	for _, cache := range model.SandboxCaches {
		if !cache.PerImage {
			_ = os.Chtimes(filepath.Join(e.projectDirectory(project), cache.Name), now, now)
		}
	}
}

// modified is a directory's time, false for none: the mark of the last use of an image's caches
// and of a cache of downloads.
func modified(directory string) (time.Time, bool) {
	information, err := os.Lstat(directory)
	if err != nil || !information.IsDir() {
		return time.Time{}, false
	}
	return information.ModTime(), true
}

// download is one cache of a project's downloads.
type download struct {
	imagecache.Listed
	executor *Executor
	parent   string // the project's directory
	name     string
	used     time.Time
	bytes    int64
}

func (d *download) Used() time.Time { return d.used }
func (d *download) Bytes() int64    { return d.bytes }

// Unchanged looks whether no sandbox used the cache since it was listed.
func (d *download) Unchanged() (bool, error) {
	information, err := os.Lstat(filepath.Join(d.parent, d.name))
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return information.ModTime().Equal(d.used), nil
}

func (d *download) Remove(context.Context) (bool, error) {
	done, claimed := d.Claim()
	if !claimed {
		return false, nil
	}
	if unchanged, err := d.Unchanged(); !unchanged {
		done()
		return false, err
	}
	err := d.executor.discard(d.parent, d.name, done)
	return err == nil, err
}

// projectCaches are all caches of a project, its downloads with them.
type projectCaches struct {
	executor *Executor
	project  uuid.UUID
	used     time.Time
}

func (p *projectCaches) Used() time.Time { return p.used }
func (*projectCaches) Bytes() int64      { return 0 }

func (p *projectCaches) Remove(context.Context) (bool, error) {
	done, claimed := p.executor.cacheUses.ClaimProject(p.project)
	if !claimed {
		return false, nil
	}
	images, err := p.images()
	if err != nil || p.lastUse(images).After(p.used) {
		done()
		return false, err
	}
	err = p.executor.discard(p.executor.cachesDirectory(), p.project.String(), done)
	return err == nil, err
}

// images are the project's caches by image.
func (p *projectCaches) images() ([]*imageCaches, error) {
	entries, err := os.ReadDir(p.executor.imagesDirectory(p.project))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	var images []*imageCaches
	for _, entry := range entries {
		if !imagecache.IsName(entry.Name()) {
			continue
		}
		if used, found := modified(filepath.Join(p.executor.imagesDirectory(p.project), entry.Name())); found {
			images = append(images, &imageCaches{executor: p.executor, project: p.project, name: entry.Name(), used: used})
		}
	}
	return images, nil
}

// lastUse is the newest use of any cache of the project, of whose images these are; the project's
// directory itself says nothing, since a cleanup changes its time.
func (p *projectCaches) lastUse(images []*imageCaches) time.Time {
	var last time.Time
	for _, image := range images {
		if image.used.After(last) {
			last = image.used
		}
	}
	for _, cache := range model.SandboxCaches {
		if used, found := modified(filepath.Join(p.executor.projectDirectory(p.project), cache.Name)); found && !cache.PerImage && used.After(last) {
			last = used
		}
	}
	return last
}

// imageCaches are the caches of one image of a project.
type imageCaches struct {
	executor *Executor
	project  uuid.UUID
	name     string
	used     time.Time
}

func (i *imageCaches) Used() time.Time { return i.used }
func (*imageCaches) Bytes() int64      { return 0 }

func (i *imageCaches) Remove(context.Context) (bool, error) {
	parent := i.executor.imagesDirectory(i.project)
	done, claimed := i.executor.cacheUses.Claim(imagecache.Key(i.project, i.name), func() bool {
		used, found := modified(filepath.Join(parent, i.name))
		return found && used.Equal(i.used)
	})
	if !claimed {
		return false, nil
	}
	err := i.executor.discard(parent, i.name, done)
	return err == nil, err
}
