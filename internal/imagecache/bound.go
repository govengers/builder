package imagecache

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"
)

// The bound of a project's image caches (B70): what the image's tools made, go-build and
// golangci-lint of every image, together, in the disk's blocks (du's count). Go trims its own cache
// (build and test results unused for 5 days), so the bound caps a busy week; the downloads (go-mod,
// bun) are not counted. The server's housekeeping keeps it for the caches of its own sandboxes, an
// agent for its own (B90); both by Bound over their own record of uses.
const (
	// DefaultProjectMaximumBytes is the bound when none is configured
	// (CACHE_PROJECT_MAXIMUM_GIBIBYTES).
	DefaultProjectMaximumBytes = 10 << 30
	// maximumProjectGibibytes bounds CACHE_PROJECT_MAXIMUM_GIBIBYTES: 10 TiB.
	maximumProjectGibibytes = 10240
	// evictionFloor is the share of the bound an eviction goes down to.
	evictionFloor = 0.9
	// evictionAge is how long an entry stays untouched before it may be a candidate. Go refreshes an
	// entry's modification time on a lookup only when that time is at least an hour old, so a time
	// within the hour says nothing about whether a build still reads the entry, and a time older
	// than this can belong to an entry a build that began before the time turned an hour old has
	// looked up without marking it: the hold-back by the oldest use of its image (evict) is what
	// keeps such an entry.
	evictionAge = time.Hour
	// fileDepth is the depth below images/ of an entry of a cache: <image>/<cache>/<xx>/<file>. The
	// files above it (Go's README, trim.txt, testexpire.txt) are the cache's own and stay.
	fileDepth = 4
)

// Between two bounds of the same caches a walk of a project far under its bound is skipped for a
// while: walking a large cache every few minutes is random metadata I/O on a busy disk. A project
// measured under walkFloor of its bound is walked again after WalkAge at the latest.
const (
	walkFloor = 0.8
	WalkAge   = time.Hour
)

// ProjectMaximumBytes is CACHE_PROJECT_MAXIMUM_GIBIBYTES, the server's or an agent's, in bytes; a
// value outside 1 to 10240 is refused at startup (CFG-003).
func ProjectMaximumBytes(gibibytes int) (int64, error) {
	if gibibytes < 1 || gibibytes > maximumProjectGibibytes {
		return 0, fmt.Errorf("CACHE_PROJECT_MAXIMUM_GIBIBYTES must be 1 to %d", maximumProjectGibibytes)
	}
	return int64(gibibytes) << 30, nil
}

// Bound evicts entries of a project's image caches over a bound of Bytes (B70), under Uses, the
// record of the sandboxes that mount them. Sizes, optional, notes what each eviction measured
// (FarUnder); BeforeEviction, optional, is told each entry right before its second look (tests).
type Bound struct {
	Bytes          int64
	Uses           *Uses
	Sizes          *Sizes
	BeforeEviction func(name string)
}

// Eviction is what one bound of a project's image caches measured and took, for its wide event.
type Eviction struct {
	Project          string
	BytesBefore      int64
	Files            int
	Bytes            int64
	OldestSeconds    int64
	Walked           int   // the files the walk looked at
	WalkMilliseconds int64 // how long it took
	Skipped          bool  // far under the bound when measured last (Sizes.FarUnder)
}

// Fields are the eviction as a field of a wide event.
func (e Eviction) Fields() map[string]any {
	return map[string]any{
		"project": e.Project, "bytes_before": e.BytesBefore, "files": e.Files, "bytes": e.Bytes, "oldest_seconds": e.OldestSeconds,
		"walked": e.Walked, "walk_ms": e.WalkMilliseconds, "skipped": e.Skipped,
	}
}

// EvictionFields are evictions as a field of a wide event.
func EvictionFields(evictions []Eviction) []map[string]any {
	fields := make([]map[string]any, 0, len(evictions))
	for _, eviction := range evictions {
		fields = append(fields, eviction.Fields())
	}
	return fields
}

// Evict evicts the oldest entries of the project's image caches (images, the project's images
// directory) while they hold more than the bound, down to 90 % of it, oldest first by modification
// time across every image (an image the project left goes first), only entries untouched for an
// hour before now, and progresses while sandboxes of the project execute: an entry a running build
// looks up is touched by Go and so is no longer taken. Each entry is looked at again right before
// it goes, under a claim of its image (Uses.ClaimEviction), which a sandbox of that image that
// starts meanwhile waits for. What it took so far is answered also with an error.
func (b Bound) Evict(ctx context.Context, images *os.Root, project uuid.UUID, now time.Time) (Eviction, error) {
	eviction := Eviction{Project: project.String()}
	began := time.Now()
	measured, unread := measure(ctx, images, now.Add(-evictionAge))
	eviction.Walked, eviction.WalkMilliseconds, eviction.BytesBefore = measured.walked, time.Since(began).Milliseconds(), measured.total
	if err := ctx.Err(); err != nil {
		return eviction, err
	}
	// what could not be read is left out and answered; the rest is bounded all the same
	b.Sizes.note(project, measured.total, now)
	if measured.total <= b.Bytes {
		return eviction, unread
	}
	excess := measured.total - int64(float64(b.Bytes)*evictionFloor)
	slices.SortFunc(measured.candidates, func(left, right entry) int { return left.modified.Compare(right.modified) })
	for _, candidate := range measured.candidates {
		if eviction.Bytes >= excess {
			break
		}
		if err := ctx.Err(); err != nil {
			return eviction, err
		}
		removed, err := b.evict(images, project, candidate)
		if err != nil {
			return eviction, err
		}
		if removed {
			eviction.Files++
			eviction.Bytes += candidate.bytes
			eviction.OldestSeconds = max(eviction.OldestSeconds, int64(now.Sub(candidate.modified).Seconds()))
		}
	}
	b.Sizes.note(project, measured.total-eviction.Bytes, now)
	return eviction, unread
}

// evict removes one entry under its image's claim, when it is still the file it was with the time
// it had (an entry a build looked up since has a new one); it answers whether it went. A claim a
// removal of the whole image holds skips it.
func (b Bound) evict(images *os.Root, project uuid.UUID, candidate entry) (bool, error) {
	release, claimed := b.Uses.ClaimEviction(Key(project, candidate.image))
	if !claimed {
		return false, nil
	}
	defer release()
	if b.BeforeEviction != nil {
		b.BeforeEviction(candidate.name)
	}
	if !candidate.untouched(images) {
		return false, nil
	}
	// Go marks an entry it looks up only when its time is an hour old: a sandbox that began before
	// the entry was an hour old may have looked it up without marking it, and reads it still.
	if started, used := b.Uses.OldestUse(Key(project, candidate.image)); used && !candidate.modified.Add(evictionAge).Before(started) {
		return false, nil
	}
	return candidate.remove(images)
}

// entry is an entry of an image's cache the eviction may take: its name below images/, its
// image's directory, its modification time and its blocks.
type entry struct {
	name     string
	image    string
	modified time.Time
	bytes    int64
}

// untouched says whether the entry is still the file it was; else it is gone, replaced or used
// since (Go marks a use by the time).
func (e entry) untouched(images *os.Root) bool {
	information, err := images.Lstat(e.name)
	return err == nil && e.is(information)
}

// is says whether the file is the entry with the time it had.
func (e entry) is(information fs.FileInfo) bool {
	return information.Mode().IsRegular() && information.ModTime().Equal(e.modified)
}

// remove removes the entry and says that it went; one already gone went.
func (e entry) remove(images *os.Root) (bool, error) {
	err := ignoreMissing(images.Remove(e.name))
	return err == nil, err
}

// measured is a walk's measure of a project's image caches: their blocks, the entries untouched
// for an hour, and the files walked.
type measured struct {
	total      int64
	candidates []entry
	walked     int
}

// measure measures, in one walk, the blocks of every regular file below images and the entries
// untouched since untouched, the eviction's candidates (about a hundred bytes of memory each). It
// answers what it measured also with an error.
func measure(ctx context.Context, images *os.Root, untouched time.Time) (measured, error) {
	var walk measured
	err := walkFiles(ctx, images, func(name string, information fs.FileInfo) {
		walk.walked++
		walk.total += Blocks(information)
		if depth(name) >= fileDepth && information.ModTime().Before(untouched) {
			image, _, _ := strings.Cut(name, "/")
			walk.candidates = append(walk.candidates, entry{name: name, image: image, modified: information.ModTime(), bytes: Blocks(information)})
		}
	})
	return walk, err
}

// walkFiles calls visit with every regular file of an image's caches below images (a directory
// named as IsName says), links not followed, checking ctx at every entry; what goes while it walks
// is passed over, and so is what cannot be read, which is answered at the end. Nothing else below images is the bound's: an agent's sweep moves an image's caches
// aside there (.removing-...) before it removes them, and counting those would evict live entries
// in their place.
func walkFiles(ctx context.Context, images *os.Root, visit func(name string, information fs.FileInfo)) error {
	var unread []error
	passOver := func(err error) error {
		if err = ignoreMissing(err); err != nil {
			unread = append(unread, err)
		}
		return nil
	}
	err := fs.WalkDir(images.FS(), ".", func(name string, directoryEntry fs.DirEntry, err error) error {
		if err != nil {
			return passOver(err)
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if name != "." && !strings.Contains(name, "/") && (!directoryEntry.IsDir() || !IsName(name)) {
			if directoryEntry.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		if !directoryEntry.Type().IsRegular() {
			return nil
		}
		information, err := directoryEntry.Info()
		if err != nil {
			return passOver(err)
		}
		visit(name, information)
		return nil
	})
	return errors.Join(append(unread, err)...)
}

// ignoreMissing is err but for what is gone.
func ignoreMissing(err error) error {
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	return err
}

// Blocks is the disk's blocks a file takes, as du counts them; its size where the system does not
// tell.
func Blocks(information fs.FileInfo) int64 {
	if status, known := information.Sys().(*syscall.Stat_t); known {
		return status.Blocks * 512
	}
	return information.Size()
}

// depth is the number of components of a slash-separated path.
func depth(name string) int { return strings.Count(path.Clean(name), "/") + 1 }

// Sizes are the projects' image caches as Bound measured them last, for FarUnder. The zero value
// is empty; a nil Sizes notes nothing and knows nothing.
type Sizes struct {
	mutex sync.Mutex
	sizes map[uuid.UUID]size
}

// size is a project's image caches as measured last.
type size struct {
	bytes    int64
	measured time.Time
}

// note notes a project's measured size.
func (s *Sizes) note(project uuid.UUID, bytes int64, measured time.Time) {
	if s == nil {
		return
	}
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if s.sizes == nil {
		s.sizes = map[uuid.UUID]size{}
	}
	s.sizes[project] = size{bytes: bytes, measured: measured}
}

// FarUnder says whether the project was measured under 80 % of bound less than WalkAge before now:
// its walk can wait.
func (s *Sizes) FarUnder(project uuid.UUID, bound int64, now time.Time) bool {
	if s == nil {
		return false
	}
	s.mutex.Lock()
	defer s.mutex.Unlock()
	known, found := s.sizes[project]
	return found && float64(known.bytes) < float64(bound)*walkFloor && now.Sub(known.measured) < WalkAge
}
