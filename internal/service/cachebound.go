package service

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/imagecache"
	"github.com/govengers/builder/internal/model"
	wideevent "github.com/govengers/wide-event-logger"
)

// boundImageCaches evicts the oldest entries of the project's image caches (images, under
// cache/<project>/) while they hold more than the bound, down to 90 % of it, under the executor's
// record of uses (imagecache.Bound.Evict, B70). The eviction is on the pass's event and in its
// counts.
func (s *HousekeepingService) boundImageCaches(ctx context.Context, images *os.Root, project uuid.UUID, report *passReport) error {
	bound := imagecache.Bound{Bytes: s.cacheBound, Uses: s.executions.cacheUse, Sizes: &s.cacheSizes, BeforeEviction: s.beforeEviction}
	eviction, err := bound.Evict(ctx, images, project, s.now())
	report.cacheEvictions = append(report.cacheEvictions, eviction)
	report.counts[model.RemovedCacheEntry] += eviction.Files
	report.bytes[model.RemovedCacheEntry] += eviction.Bytes
	return err
}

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
	job := ctx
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
	we.Set("housekeeping.cache_evictions", imagecache.EvictionFields(report.cacheEvictions))
	s.metrics.observeRemovals(report)
	// a job cut short is not done, whatever it had left
	return errors.Join(job.Err(), errors.Join(failures...))
}

// boundProject bounds one project's image caches between the passes, if it has any and was not
// measured far under its bound a short while ago.
func (s *HousekeepingService) boundProject(ctx context.Context, caches *os.Root, project uuid.UUID, report *passReport) error {
	if s.cacheSizes.FarUnder(project, s.cacheBound, s.now()) {
		report.cacheEvictions = append(report.cacheEvictions, imagecache.Eviction{Project: project.String(), Skipped: true})
		return nil
	}
	projectCaches, _, err := remover{}.openDirectory(caches, project.String(), false)
	if err != nil {
		return ignoreMissing(err)
	}
	defer func() { _ = projectCaches.Close() }() // a directory handle
	images, _, err := remover{}.openDirectory(projectCaches, model.ImageCachesDirName, false)
	if err != nil {
		return ignoreMissing(err)
	}
	defer func() { _ = images.Close() }() // a directory handle
	return s.boundImageCaches(ctx, images, project, report)
}
