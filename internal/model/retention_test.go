package model_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// The retention keeps every UTC partition that overlaps its oldest local day: east of UTC the one
// before that day's date, west of it the one of that date (B118).
func TestTheRetentionKeepsEveryPartitionItsOldestLocalDayOverlaps(t *testing.T) {
	t.Parallel()
	tokyo, err := time.LoadLocation("Asia/Tokyo")
	require.NoError(t, err)
	newYork, err := time.LoadLocation("America/New_York")
	require.NoError(t, err)
	for name, test := range map[string]struct {
		location            *time.Location
		now                 time.Time
		firstDay, partition time.Time
	}{
		"east": {
			tokyo, time.Date(2026, 12, 10, 3, 0, 0, 0, tokyo), // 9 December 18:00 UTC
			time.Date(2026, 12, 3, 0, 0, 0, 0, tokyo), time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC),
		},
		"west": {
			newYork, time.Date(2026, 12, 10, 22, 0, 0, 0, newYork), // 11 December 03:00 UTC
			time.Date(2026, 12, 3, 0, 0, 0, 0, newYork), time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC),
		},
		"UTC": {
			time.UTC, time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC),
			time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC), time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC),
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			retained := model.RetainedAt(test.now, test.location, 7)
			require.True(t, test.firstDay.Equal(retained.FirstStart), "%s", retained.FirstStart)
			require.Equal(t, model.DateOf(test.firstDay, test.location), retained.FirstDay)
			require.Equal(t, test.partition, retained.FirstPartition)
			require.False(t, retained.FirstPartition.After(retained.FirstStart), "the partition begins no later than the day")
			require.True(t, retained.FirstPartition.AddDate(0, 0, 1).After(retained.FirstStart), "and ends after the day began")
		})
	}
}

// On a day whose midnight DST skips, the retention's first day begins at the transition: in the
// date (Cairo resolves the skipped midnight forward, Santiago backward into the day before).
func TestTheRetentionsFirstDayBeginsAtASkippedMidnightsTransition(t *testing.T) {
	t.Parallel()
	for name, test := range map[string]struct {
		zone      string
		now       time.Time // in UTC
		firstDay  time.Time
		starts    time.Time // in UTC
		partition time.Time
	}{
		// 24 April 2026 begins at 01:00 EEST (22:00 UTC the day before)
		"Cairo": {"Africa/Cairo", time.Date(2026, 5, 1, 10, 0, 0, 0, time.UTC), date(2026, 4, 24), time.Date(2026, 4, 23, 22, 0, 0, 0, time.UTC), date(2026, 4, 23)},
		// 6 September 2026 begins at 01:00 -03 (04:00 UTC)
		"Santiago": {"America/Santiago", time.Date(2026, 9, 13, 15, 0, 0, 0, time.UTC), date(2026, 9, 6), time.Date(2026, 9, 6, 4, 0, 0, 0, time.UTC), date(2026, 9, 6)},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			location, err := time.LoadLocation(test.zone)
			require.NoError(t, err)
			retained := model.RetainedAt(test.now, location, 7)
			require.Equal(t, test.firstDay, retained.FirstDay)
			require.True(t, test.starts.Equal(retained.FirstStart), "%s", retained.FirstStart.UTC())
			require.Equal(t, test.firstDay, model.DateOf(retained.FirstStart, location), "the start is of the day itself")
			require.Equal(t, test.partition, retained.FirstPartition)
		})
	}
}

func date(year int, month time.Month, day int) time.Time {
	return time.Date(year, month, day, 0, 0, 0, 0, time.UTC)
}
