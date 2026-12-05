package model_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// Each day of a year in zones whose midnight DST moves begins where the day before ends, on its
// own date, 23, 24 or 25 hours apart: no day is skipped or counted twice (B118). In 2026 Cairo
// (24 April) and Beirut (29 March) skip midnight forward, Santiago (6 September) skips it and
// time.Date resolves it into the day before, and Santiago (4 April), Cairo (29 October) and Beirut
// (24 October) fall back at midnight, so the day before it lasts 25 hours.
func TestEveryDayBeginsOnItsOwnDateWhereDSTMovesMidnight(t *testing.T) {
	t.Parallel()
	for _, zone := range []string{"Africa/Cairo", "America/Santiago", "Asia/Beirut", "Europe/Berlin", "UTC"} {
		t.Run(zone, func(t *testing.T) {
			t.Parallel()
			location, err := time.LoadLocation(zone)
			require.NoError(t, err)
			lengths := map[time.Duration]int{}
			for day := date(2026, 1, 1); day.Year() == 2026; day = day.AddDate(0, 0, 1) {
				starts, ends := model.DayStart(day, location), model.DayStart(day.AddDate(0, 0, 1), location)
				require.Equal(t, day, model.DateOf(starts, location), "%s begins on its date", day.Format(time.DateOnly))
				require.Equal(t, day, model.DateOf(ends.Add(-time.Nanosecond), location), "%s ends on its date", day.Format(time.DateOnly))
				require.NotEqual(t, day, model.DateOf(starts.Add(-time.Nanosecond), location), "%s begins at its first instant", day.Format(time.DateOnly))
				lengths[ends.Sub(starts)]++
			}
			for length := range lengths {
				require.Contains(t, []time.Duration{23 * time.Hour, 24 * time.Hour, 25 * time.Hour}, length)
			}
		})
	}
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
