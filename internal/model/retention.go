package model

import "time"

// Retained is what FACT_RETENTION_DAYS keeps at an instant (B118), one cutoff for the facts and the
// rollups: the days of the server's time zone from FirstDay on, and every UTC partition of the
// facts that overlaps one of them, from FirstPartition on (the UTC day that holds FirstDay's start).
// East of UTC that partition begins before FirstDay; west of it, FirstDay begins inside it.
type Retained struct {
	FirstDay       time.Time // midnight in the time zone
	FirstPartition time.Time // a UTC date, at midnight UTC
}

// RetainedAt answers what a retention of days keeps at now, in location's days: today and the
// days days before it.
func RetainedAt(now time.Time, location *time.Location, days int) Retained {
	local := now.In(location)
	first := time.Date(local.Year(), local.Month(), local.Day()-days, 0, 0, 0, 0, location)
	starts := first.UTC()
	return Retained{FirstDay: first, FirstPartition: time.Date(starts.Year(), starts.Month(), starts.Day(), 0, 0, 0, 0, time.UTC)}
}
