package main

import (
	"fmt"
	"time"

	"github.com/govengers/builder/internal/imagecache"
	"github.com/govengers/jobs"
)

// maximumRetentionDays bounds RUN_RETENTION_DAYS: ten years of runs.
const maximumRetentionDays = 3650

// housekeepingConfiguration is what housekeeping reads (design B75, docs/deployment.md).
type housekeepingConfiguration struct {
	retentionDays int
	// cacheProjectMaximumGibibytes bounds a project's image caches (B70).
	cacheProjectMaximumGibibytes int
	at                           string
	hour, minute                 int
}

// validate refuses values housekeeping cannot work with, at startup (CFG-003), and reads the
// time of the daily pass.
func (c *housekeepingConfiguration) validate() error {
	if c.retentionDays < 1 || c.retentionDays > maximumRetentionDays {
		return fmt.Errorf("RUN_RETENTION_DAYS must be 1 to %d", maximumRetentionDays)
	}
	if _, err := imagecache.ProjectMaximumBytes(c.cacheProjectMaximumGibibytes); err != nil {
		return err
	}
	daily, err := time.Parse("15:04", c.at)
	if err != nil {
		return fmt.Errorf("HOUSEKEEPING_AT must be a time of day as HH:MM, like 03:30: %w", err)
	}
	c.hour, c.minute = daily.Hour(), daily.Minute()
	return nil
}

// cacheProjectMaximumBytes is a project's bound for its image caches.
func (c housekeepingConfiguration) cacheProjectMaximumBytes() int64 {
	return int64(c.cacheProjectMaximumGibibytes) << 30
}

func (c housekeepingConfiguration) retention() time.Duration {
	return time.Duration(c.retentionDays) * 24 * time.Hour
}

// next is the daily pass's schedule, at HOUSEKEEPING_AT in UTC.
func (c housekeepingConfiguration) next() func(now time.Time) time.Time {
	return jobs.DailyAt(c.hour, c.minute, time.UTC)
}
