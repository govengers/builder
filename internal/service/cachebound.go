package service

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
	wideevent "github.com/govengers/wide-event-logger"
)

// The bound of a project's image caches (B70): what the image's tools made, go-build and
// golangci-lint of every image, together, in the disk's blocks (du's count). Go trims its own cache
// (build and test results unused for 5 days), so the bound caps a busy week; the downloads (go-mod,
// bun) are not counted.
const (
	defaultCacheProjectMaximumBytes = 10 << 30
	// cacheEvictionFloor is the share of the bound an eviction goes down to.
	cacheEvictionFloor = 0.9
	// cacheEvictionAge is how long an entry stays untouched before it may be evicted. Go marks an
	// entry's use by its modification time when it looks the entry up, if the time is an hour old
	// or more, so an entry a build looks up is younger than this from then on and is never taken.
	cacheEvictionAge = time.Hour
	// cacheFileDepth is the depth below images/ of an entry of a cache: <image>/<cache>/<xx>/<file>.
	// The files above it (Go's README, trim.txt, testexpire.txt) are the cache's own and stay.
	cacheFileDepth = 4
)

// cacheEntry is an entry of an image's cache the eviction may take: its name below images/, its
// image's directory, its modification time and its blocks.
type cacheEntry struct {
	name     string
	image    string
	modified time.Time
	bytes    int64
}

// boundImageCaches evicts the oldest entries of the project's image caches (images, under
// cache/<project>/) while they hold more than the bound, down to 90 % of it, oldest first by
// modification time across every image (an image the project left goes first), only entries
// untouched for an hour, and progresses while runs of the project execute: an entry a running
// build looks up is touched by Go and so is no longer taken. Each entry is looked at again right
// before it goes, under a claim of its image (imageCacheUse), which a run of that image that
// starts meanwhile waits for. The eviction is on the pass's event.
func (s *HousekeepingService) boundImageCaches(ctx context.Context, images *os.Root, project uuid.UUID, report *passReport) error {
	now := s.now()
	untouched := now.Add(-cacheEvictionAge)
	eviction := cacheEvictionReport{Project: project.String()}
	defer func() { report.cacheEvictions = append(report.cacheEvictions, eviction) }()
	began := time.Now()
	measured, err := measureCacheEntries(ctx, images, untouched)
	total := measured.total
	eviction.Walked, eviction.WalkMilliseconds, eviction.BytesBefore = measured.walked, time.Since(began).Milliseconds(), total
	if err != nil {
		return err
	}
	s.noteCacheSize(project, total, now)
	if total <= s.cacheBound {
		return nil
	}
	excess := total - int64(float64(s.cacheBound)*cacheEvictionFloor)
	began = time.Now()
	candidates, walked, err := evictionCandidates(ctx, images, untouched, evictionCutoff(measured.byHour, excess))
	eviction.Walked, eviction.WalkMilliseconds = eviction.Walked+walked, eviction.WalkMilliseconds+time.Since(began).Milliseconds()
	if err != nil {
		return err
	}
	slices.SortFunc(candidates, func(left, right cacheEntry) int { return left.modified.Compare(right.modified) })
	for _, candidate := range candidates {
		if eviction.Bytes >= excess {
			break
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		removed, err := s.evictEntry(images, project, candidate)
		if err != nil {
			return err
		}
		if removed {
			eviction.Files++
			eviction.Bytes += candidate.bytes
			eviction.OldestSeconds = max(eviction.OldestSeconds, int64(now.Sub(candidate.modified).Seconds()))
			report.counts[model.RemovedCacheEntry]++
			report.bytes[model.RemovedCacheEntry] += candidate.bytes
		}
	}
	s.noteCacheSize(project, total-eviction.Bytes, now)
	return nil
}

// evictEntry removes one entry under its image's claim, when it is still the file it was with the
// time it had (an entry a build looked up since has a new one); it answers whether it went. A claim another removal holds skips it.
func (s *HousekeepingService) evictEntry(images *os.Root, project uuid.UUID, candidate cacheEntry) (bool, error) {
	release, claimed := s.executions.cacheUse.claimEviction(imageCacheKey(project, candidate.image))
	if !claimed {
		return false, nil
	}
	defer release()
	if s.beforeEviction != nil {
		s.beforeEviction(candidate.name)
	}
	information, err := images.Lstat(candidate.name)
	if err != nil || !information.Mode().IsRegular() || !information.ModTime().Equal(candidate.modified) {
		return false, nil // gone, replaced or used since (Go marks a use by the time)
	}
	// Go marks an entry it looks up only when its time is an hour old: a run that began before the
	// entry was an hour old may have looked it up without marking it, and reads it still.
	if started, used := s.executions.cacheUse.oldestUse(imageCacheKey(project, candidate.image)); used && !candidate.modified.Add(cacheEvictionAge).Before(started) {
		return false, nil
	}
	if err := images.Remove(candidate.name); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return false, err
	}
	return true, nil
}

// cacheEvictionReport is one project's eviction on the pass's event.
type cacheEvictionReport struct {
	Project          string
	BytesBefore      int64
	Files            int
	Bytes            int64
	OldestSeconds    int64
	Walked           int   // the files the walks looked at
	WalkMilliseconds int64 // how long they took
	Skipped          bool  // far under the bound when measured last (BoundCaches)
}

// cacheEvictionFields are the evictions as the event's field.
func cacheEvictionFields(evictions []cacheEvictionReport) []map[string]any {
	fields := make([]map[string]any, 0, len(evictions))
	for _, eviction := range evictions {
		fields = append(fields, eviction.fields())
	}
	return fields
}

func (r cacheEvictionReport) fields() map[string]any {
	return map[string]any{
		"project": r.Project, "bytes_before": r.BytesBefore, "files": r.Files, "bytes": r.Bytes, "oldest_seconds": r.OldestSeconds,
		"walked": r.Walked, "walk_ms": r.WalkMilliseconds, "skipped": r.Skipped,
	}
}

// measureCacheEntries measures the blocks of every regular file below images, and the blocks of
// the entries untouched since untouched, by the hour of their modification time.
func measureCacheEntries(ctx context.Context, images *os.Root, untouched time.Time) (cacheMeasure, error) {
	measured := cacheMeasure{byHour: map[int64]int64{}}
	err := walkCacheFiles(ctx, images, func(name string, information fs.FileInfo) {
		measured.walked++
		measured.total += allocated(information)
		if depth(name) >= cacheFileDepth && information.ModTime().Before(untouched) {
			measured.byHour[hourOf(information.ModTime())] += allocated(information)
		}
	})
	return measured, err
}

// cacheMeasure is a walk's measure of a project's image caches: their blocks, the blocks of the
// entries untouched for an hour by the hour of their time, and the files walked.
type cacheMeasure struct {
	total  int64
	byHour map[int64]int64
	walked int
}

// evictionCandidates answers the entries untouched since untouched whose hour is the cutoff or
// older.
func evictionCandidates(ctx context.Context, images *os.Root, untouched time.Time, cutoff int64) ([]cacheEntry, int, error) {
	var candidates []cacheEntry
	walked := 0
	err := walkCacheFiles(ctx, images, func(name string, information fs.FileInfo) {
		walked++
		if depth(name) >= cacheFileDepth && information.ModTime().Before(untouched) && hourOf(information.ModTime()) <= cutoff {
			image, _, _ := strings.Cut(name, "/")
			candidates = append(candidates, cacheEntry{name: name, image: image, modified: information.ModTime(), bytes: allocated(information)})
		}
	})
	return candidates, walked, err
}

// walkCacheFiles calls visit with every regular file below images, links not followed, checking
// ctx at every entry.
func walkCacheFiles(ctx context.Context, images *os.Root, visit func(name string, information fs.FileInfo)) error {
	return fs.WalkDir(images.FS(), ".", func(name string, entry fs.DirEntry, err error) error {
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
		visit(name, information)
		return nil
	})
}

// allocated is the disk's blocks a file takes, as du counts them; its size where the system
// does not tell.
func allocated(information fs.FileInfo) int64 {
	if status, known := information.Sys().(*syscall.Stat_t); known {
		return status.Blocks * 512
	}
	return information.Size()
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

// cacheBoundTimeout bounds one run of BoundCaches, so the housekeeping queue, which it shares with
// the passes, is never held long.
const cacheBoundTimeout = 10 * time.Minute

// BoundCaches bounds every project's image caches between the daily passes (B70), a unit of work
// of the cache bound's job, which runs every few minutes: a project in daily use grows by
// gigabytes a day, more than a daily pass could keep within its bound. It waits for the start's
// reconciliation like a pass and does nothing while agents execute (their caches are theirs).
// What it evicted is on its event and in the housekeeping metrics.
func (s *HousekeepingService) BoundCaches(ctx context.Context) error {
	we := wideevent.FromContext(ctx)
	if !s.serverExecutes {
		we.String("housekeeping.cache_bound", "the agents' caches")
		return nil
	}
	if err := s.reconciled(ctx); err != nil {
		return fmt.Errorf("housekeeping waited for the reconciliation: %w", err)
	}
	ctx, cancel := context.WithTimeout(ctx, cacheBoundTimeout)
	defer cancel()
	data, err := os.OpenRoot(s.data)
	if err != nil {
		return fmt.Errorf("open the data directory: %w", err)
	}
	defer func() { _ = data.Close() }() // a directory handle
	caches, _, err := remover{}.openDirectory(data, cachesDirectory, false)
	if err != nil {
		return ignoreMissing(err)
	}
	defer func() { _ = caches.Close() }() // a directory handle
	projects, err := directoryIDs(ctx, caches)
	if err != nil {
		return err
	}
	report := newPassReport()
	var failures []error
	for _, project := range projects {
		if err := s.boundProject(ctx, caches, project, report); err != nil {
			failures = append(failures, fmt.Errorf("the image caches of project %s: %w", project, err))
		}
	}
	we.Set("housekeeping.cache_evictions", cacheEvictionFields(report.cacheEvictions))
	s.metrics.observeRemovals(report)
	return errors.Join(failures...)
}

// Between the passes the walk of a project far under its bound is skipped for a while: walking a
// large cache every few minutes is random metadata I/O on a busy disk. A project measured under
// cacheWalkFloor of its bound is walked again after cacheWalkAge at the latest, and at every pass.
const (
	cacheWalkFloor = 0.8
	cacheWalkAge   = time.Hour
)

// cacheSize is a project's image caches as measured last.
type cacheSize struct {
	bytes    int64
	measured time.Time
}

// noteCacheSize notes a project's measured size.
func (s *HousekeepingService) noteCacheSize(project uuid.UUID, bytes int64, measured time.Time) {
	s.cacheSizesMutex.Lock()
	defer s.cacheSizesMutex.Unlock()
	if s.cacheSizes == nil {
		s.cacheSizes = map[uuid.UUID]cacheSize{}
	}
	s.cacheSizes[project] = cacheSize{bytes: bytes, measured: measured}
}

// farUnderBound says whether the project was measured far under its bound a short while ago.
func (s *HousekeepingService) farUnderBound(project uuid.UUID) bool {
	s.cacheSizesMutex.Lock()
	defer s.cacheSizesMutex.Unlock()
	size, known := s.cacheSizes[project]
	return known && float64(size.bytes) < float64(s.cacheBound)*cacheWalkFloor && s.now().Sub(size.measured) < cacheWalkAge
}

// boundProject bounds one project's image caches between the passes, if it has any and was not
// measured far under its bound a short while ago.
func (s *HousekeepingService) boundProject(ctx context.Context, caches *os.Root, project uuid.UUID, report *passReport) error {
	if s.farUnderBound(project) {
		report.cacheEvictions = append(report.cacheEvictions, cacheEvictionReport{Project: project.String(), Skipped: true})
		return nil
	}
	projectCaches, _, err := remover{}.openDirectory(caches, project.String(), false)
	if err != nil {
		return ignoreMissing(err)
	}
	defer func() { _ = projectCaches.Close() }() // a directory handle
	images, _, err := remover{}.openDirectory(projectCaches, imageCachesDirectory, false)
	if err != nil {
		return ignoreMissing(err)
	}
	defer func() { _ = images.Close() }() // a directory handle
	return s.boundImageCaches(ctx, images, project, report)
}
