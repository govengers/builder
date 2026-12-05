package model_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// Each day of a year in zones whose midnight DST moves begins at its first instant, where the day
// before ends, 23, 24 or 25 hours apart: no day is skipped, counted twice or cut short (B118). In
// 2026 Cairo (24 April) and Beirut (29 March) skip midnight forward, Santiago (6 September) skips
// it and time.Date resolves it into the day before, and Santiago (4 April), Cairo (29 October)
// and Beirut (24 October) fall back at midnight, so the day before lasts 25 hours. Amman (29
// October 2021), Gaza (24 October 2020) and Vostok (18 December 2023, two hours) repeat a
// midnight: the day begins at its first occurrence.
func TestEveryDayBeginsAtItsFirstInstantWhereDSTMovesMidnight(t *testing.T) {
	t.Parallel()
	for _, zone := range []struct {
		name string
		year int
	}{
		{"Africa/Cairo", 2026},
		{"America/Santiago", 2026},
		{"Asia/Beirut", 2026},
		{"Europe/Berlin", 2026},
		{"UTC", 2026},
		{"Asia/Amman", 2021},
		{"Asia/Gaza", 2020},
		{"Antarctica/Vostok", 2023},
	} {
		t.Run(zone.name, func(t *testing.T) {
			t.Parallel()
			location, err := time.LoadLocation(zone.name)
			require.NoError(t, err)
			for day := date(zone.year, 1, 1); day.Year() == zone.year; day = day.AddDate(0, 0, 1) {
				starts, ends := model.DayStart(day, location), model.DayStart(day.AddDate(0, 0, 1), location)
				require.Equal(t, day, model.DateOf(starts, location), "%s begins on its date", day.Format(time.DateOnly))
				require.Equal(t, day, model.DateOf(ends.Add(-time.Nanosecond), location), "%s ends on its date", day.Format(time.DateOnly))
				require.NotEqual(t, day, model.DateOf(starts.Add(-time.Nanosecond), location), "%s begins at its first instant", day.Format(time.DateOnly))
				require.Contains(t, []time.Duration{22 * time.Hour, 23 * time.Hour, 24 * time.Hour, 25 * time.Hour, 26 * time.Hour}, ends.Sub(starts))
			}
		})
	}
}

// A repeated midnight begins its day at the first occurrence: Amman fell back from 01:00 +03 to
// 00:00 +02 on 29 October 2021, so the day began at 00:00 +03, 21:00 UTC the day before.
func TestARepeatedMidnightBeginsAtItsFirstOccurrence(t *testing.T) {
	t.Parallel()
	amman, err := time.LoadLocation("Asia/Amman")
	require.NoError(t, err)
	starts := model.DayStart(date(2021, 10, 29), amman)
	require.Equal(t, time.Date(2021, 10, 28, 21, 0, 0, 0, time.UTC), starts.UTC())
	require.Equal(t, time.Date(2021, 10, 29, 22, 0, 0, 0, time.UTC), model.DayStart(date(2021, 10, 30), amman).UTC(), "a day of 25 hours")
	casey, err := time.LoadLocation("Antarctica/Casey")
	require.NoError(t, err)
	require.Equal(t, time.Date(2010, 3, 4, 13, 0, 0, 0, time.UTC), model.DayStart(date(2010, 3, 5), casey).UTC(),
		"Casey's 5 March 2010 began at 00:00 +11; the clock read 4 March again from 23:00 +08")
}

// A date steps by the calendar: from a day whose midnight was skipped the next date is the next
// day, not that day again carried by the clock time 01:00.
func TestADateOfASkippedMidnightStepsToTheNextDay(t *testing.T) {
	t.Parallel()
	cairo, err := time.LoadLocation("Africa/Cairo")
	require.NoError(t, err)
	starts := model.DayStart(date(2026, 4, 24), cairo)
	require.Equal(t, 1, starts.In(cairo).Hour(), "the day begins at 01:00")
	require.Equal(t, date(2026, 4, 25), model.DateOf(starts, cairo).AddDate(0, 0, 1))
	require.Equal(t, 0, model.DayStart(date(2026, 4, 25), cairo).In(cairo).Hour())
}
