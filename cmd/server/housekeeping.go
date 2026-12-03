package main

import (
	"fmt"
	"time"

	"github.com/govengers/jobs"
)

// The bounds of the housekeeping settings: ten years of runs, a month of grace.
const (
	maximumRetentionDays   = 3650
	maximumPruneGraceHours = 720
)

// housekeepingConfiguration is what housekeeping reads (design B75, docs/deployment.md).
type housekeepingConfiguration struct {
	retentionDays   int
	pruneGraceHours int
	at              string
	hour, minute    int
}

// validate refuses values housekeeping cannot work with, at startup (CFG-003), and reads the
// time of the daily pass.
func (c *housekeepingConfiguration) validate() error {
	if c.retentionDays < 1 || c.retentionDays > maximumRetentionDays {
		return fmt.Errorf("RUN_RETENTION_DAYS must be 1 to %d", maximumRetentionDays)
	}
	// An hour at least: a push may take its 30 minutes (B66), and every object it sends must
	// outlive it.
	if c.pruneGraceHours < 1 || c.pruneGraceHours > maximumPruneGraceHours {
		return fmt.Errorf("GIT_PRUNE_GRACE_HOURS must be 1 to %d", maximumPruneGraceHours)
	}
	daily, err := time.Parse("15:04", c.at)
	if err != nil {
		return fmt.Errorf("HOUSEKEEPING_AT must be a time of day as HH:MM, like 03:30: %w", err)
	}
	c.hour, c.minute = daily.Hour(), daily.Minute()
	return nil
}

func (c housekeepingConfiguration) retention() time.Duration {
	return time.Duration(c.retentionDays) * 24 * time.Hour
}

func (c housekeepingConfiguration) pruneGrace() time.Duration {
	return time.Duration(c.pruneGraceHours) * time.Hour
}

// next is the daily pass's schedule, at HOUSEKEEPING_AT in UTC.
func (c housekeepingConfiguration) next() func(now time.Time) time.Time {
	return jobs.DailyAt(c.hour, c.minute, time.UTC)
}
