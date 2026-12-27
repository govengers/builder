package model

import "time"

// FactDaysAhead is how many days after today the facts' maintenance creates partitions for.
const FactDaysAhead = 7

// Retained is what FACT_RETENTION_DAYS keeps at an instant (B118), one cutoff for the facts and the
// rollups: the days of the server's time zone from FirstDay on, which begins at FirstStart, and
// every UTC partition of the facts that overlaps one of them, from FirstPartition on (the UTC day
// that holds FirstStart). East of UTC that partition begins before FirstDay's date; west of it,
// FirstDay begins inside it.
type Retained struct {
	FirstDay       time.Time // a date of the time zone (DateOf), at midnight UTC
	FirstStart     time.Time // when FirstDay begins
	FirstPartition time.Time // a UTC date, at midnight UTC
}

// RetainedAt answers what a retention of days keeps at now, in location's days: today and the
// days days before it.
func RetainedAt(now time.Time, location *time.Location, days int) Retained {
	first := DateOf(now, location).AddDate(0, 0, -days)
	starts := DayStart(first, location)
	return Retained{FirstDay: first, FirstStart: starts, FirstPartition: DateOf(starts, time.UTC)}
}
