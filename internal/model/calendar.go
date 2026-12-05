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

// DayStart answers when date (a DateOf) begins in location: the earliest instant of the date. Where
// DST skips the midnight, that is the transition: time.Date resolves a skipped midnight either way,
// into the date (Africa/Cairo) or into the day before (America/Santiago), and the day before's zone
// interval ends at the transition. Where a fall back repeats the midnight (Asia/Amman, 29 October
// 2021), it is the first occurrence, in the zone interval before the one time.Date chose.
func DayStart(date time.Time, location *time.Location) time.Time {
	start := time.Date(date.Year(), date.Month(), date.Day(), 0, 0, 0, 0, location)
	if DateOf(start, location).Before(date) {
		_, end := start.ZoneBounds()
		return end
	}
	begins, _ := start.ZoneBounds()
	if begins.IsZero() {
		return start
	}
	_, offset := begins.Add(-time.Nanosecond).In(location).Zone()
	earlier := time.Date(date.Year(), date.Month(), date.Day(), 0, 0, 0, 0, time.FixedZone("", offset))
	if earlier.Before(begins) && earlier.Before(start) {
		return earlier.In(location) // the midnight in the interval before, under that interval's offset
	}
	return start
}
