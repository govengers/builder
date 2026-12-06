package service

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
)

// The bound of a project's image caches (B70): what the image's tools made, go-build and
// golangci-lint of every image, together. Go trims its own cache (build and test results unused for
// 5 days), so the bound caps a busy week; the downloads (go-mod, bun) are not counted.
const (
	defaultCacheProjectMaximumBytes = 10 << 30
	// cacheEvictionFloor is the share of the bound an eviction goes down to.
	cacheEvictionFloor = 0.9
	// cacheEvictionAge is how long a file stays untouched before it may be evicted: Go marks an
	// entry's use by its modification time, at most once an hour, so a younger one may be read.
	cacheEvictionAge = time.Hour
	// cacheEvictionBatch is how many files one claim of the project evicts: a run of the project
	// that starts meanwhile waits for one batch at most.
	cacheEvictionBatch = 256
	// cacheFileDepth is the depth below images/ of an entry of a cache: <image>/<cache>/<xx>/<file>.
	// The files above it (Go's README, trim.txt, testexpire.txt) are the cache's own and stay.
	cacheFileDepth = 4
)

// boundImageCaches evicts the oldest entries of the project's image caches (images, under
// cache/<project>/) while they hold more than the bound, down to 90 % of it, oldest first by
// modification time across every image (an image the project left goes first), only entries
// untouched for an hour. It skips a project a run of this server uses, and claims the project
// (imageCacheUse) for each batch of files, checking each again before it goes: a run of the
// project waits for one batch at most, and once one holds the caches, the eviction ends for this
// pass. A go build or vet whose cache entry vanished after it was answered fails, which is why no
// entry goes while a run may read it. The eviction is on the pass's event.
func (s *HousekeepingService) boundImageCaches(ctx context.Context, images *os.Root, project uuid.UUID, report *passReport) error {
	now := s.now()
	untouched := now.Add(-cacheEvictionAge)
	total, byHour, err := measureCacheEntries(ctx, images, untouched)
	if err != nil || total <= s.cacheBound {
		return err
	}
	excess := total - int64(float64(s.cacheBound)*cacheEvictionFloor)
	eviction := &cacheEviction{
		use: s.executions.cacheUse, images: images, project: project, report: report, now: now, untouched: untouched,
		cutoff: evictionCutoff(byHour, excess), excess: excess,
		fields: map[string]any{"project": project.String(), "bytes_before": total, "files": 0, "bytes": int64(0), "oldest_seconds": int64(0)},
	}
	defer func() { report.cacheEvictions = append(report.cacheEvictions, eviction.fields) }()
	err = fs.WalkDir(images.FS(), ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return ignoreMissing(err)
		}
		if !entry.Type().IsRegular() || depth(name) < cacheFileDepth {
			return nil
		}
		information, err := entry.Info()
		if err != nil || !eviction.takes(information) {
			return ignoreMissing(err)
		}
		if eviction.batch = append(eviction.batch, name); len(eviction.batch) < cacheEvictionBatch {
			return nil
		}
		more, err := eviction.evict(ctx)
		if err == nil && !more {
			err = fs.SkipAll
		}
		return err
	})
	if err == nil && len(eviction.batch) > 0 && eviction.freed < excess {
		_, err = eviction.evict(ctx)
	}
	return err
}

// cacheEviction is one project's eviction in a pass: the entries of the cutoff's hour and older,
// untouched since untouched, until excess bytes are freed, a batch at a time.
type cacheEviction struct {
	use       *imageCacheUse
	images    *os.Root
	project   uuid.UUID
	report    *passReport
	now       time.Time
	untouched time.Time
	cutoff    int64
	excess    int64
	freed     int64
	batch     []string
	fields    map[string]any
}

// takes says whether an entry, as inspected, is one the eviction removes.
func (e *cacheEviction) takes(information fs.FileInfo) bool {
	return information.Mode().IsRegular() && hourOf(information.ModTime()) <= e.cutoff && information.ModTime().Before(e.untouched)
}

// evict removes the batch's entries that still are what the eviction takes, while it holds the
// project's claim, and answers whether more must go. A project a run uses ends the eviction.
func (e *cacheEviction) evict(ctx context.Context) (bool, error) {
	release, claimed := e.use.claimProject(e.project)
	if !claimed {
		e.fields["stopped"] = "a run uses the project's caches"
		return false, nil
	}
	defer release()
	for _, name := range e.batch {
		information, err := e.images.Lstat(name)
		if err != nil || !e.takes(information) {
			continue // gone, replaced or used since
		}
		if err := e.images.Remove(name); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return false, err
		}
		e.freed += information.Size()
		e.fields["files"] = e.fields["files"].(int) + 1 //nolint:forcetypeassert // set as an int above
		e.fields["bytes"] = e.freed
		e.fields["oldest_seconds"] = max(e.fields["oldest_seconds"].(int64), int64(e.now.Sub(information.ModTime()).Seconds())) //nolint:forcetypeassert // set as an int64 above
		e.report.counts[model.RemovedCache]++
		e.report.bytes[model.RemovedCache] += information.Size()
	}
	e.batch = e.batch[:0]
	return e.freed < e.excess, ctx.Err()
}

// measureCacheEntries answers the bytes of every regular file below images, and the bytes of the
// entries untouched since untouched, by the hour of their modification time.
func measureCacheEntries(ctx context.Context, images *os.Root, untouched time.Time) (int64, map[int64]int64, error) {
	var total int64
	byHour := map[int64]int64{}
	err := fs.WalkDir(images.FS(), ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return ignoreMissing(err)
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if !entry.Type().IsRegular() {
			return nil
		}
		information, err := entry.Info()
		if err != nil {
			return ignoreMissing(err)
		}
		total += information.Size()
		if depth(name) >= cacheFileDepth && information.ModTime().Before(untouched) {
			byHour[hourOf(information.ModTime())] += information.Size()
		}
		return nil
	})
	return total, byHour, err
}

// evictionCutoff is the newest hour whose entries, with every older one's, free excess bytes: the
// eviction takes the entries of that hour and older.
func evictionCutoff(byHour map[int64]int64, excess int64) int64 {
	hours := make([]int64, 0, len(byHour))
	for hour := range byHour {
		hours = append(hours, hour)
	}
	slices.Sort(hours)
	var freed int64
	for _, hour := range hours {
		if freed += byHour[hour]; freed >= excess {
			return hour
		}
	}
	if len(hours) == 0 {
		return -1 << 62
	}
	return hours[len(hours)-1]
}

// hourOf is the hour of a time, the unit the eviction orders by.
func hourOf(at time.Time) int64 { return at.Unix() / 3600 }

// depth is the number of components of a slash-separated path.
func depth(name string) int { return strings.Count(path.Clean(name), "/") + 1 }
