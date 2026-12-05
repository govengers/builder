package model

import "time"

// The days of the server's time zone are calendar dates (B118). A date is held at midnight UTC, so
// it steps by AddDate with no clock time to carry; when its day begins and ends is resolved from
// the date alone, by DayStart. Where DST moves a midnight, the day is 23 or 25 hours long, and
// none is skipped or counted twice.

// DateOf answers t's calendar date in location, at midnight UTC.
func DateOf(t time.Time, location *time.Location) time.Time {
	local := t.In(location)
	return time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, time.UTC)
}

// DayStart answers when date (a DateOf) begins in location: its midnight, or the first instant of
// the date where DST skips that midnight. time.Date resolves a skipped midnight either way, into
// the date (Africa/Cairo) or into the day before (America/Santiago); the day before's end is the
// transition, the date's first instant.
func DayStart(date time.Time, location *time.Location) time.Time {
	start := time.Date(date.Year(), date.Month(), date.Day(), 0, 0, 0, 0, location)
	if DateOf(start, location).Before(date) {
		_, end := start.ZoneBounds()
		return end
	}
	return start
}
