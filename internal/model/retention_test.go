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
			require.True(t, test.firstDay.Equal(retained.FirstDay), "%s", retained.FirstDay)
			require.Equal(t, test.partition, retained.FirstPartition)
			require.False(t, retained.FirstPartition.After(retained.FirstDay), "the partition begins no later than the day")
			require.True(t, retained.FirstPartition.AddDate(0, 0, 1).After(retained.FirstDay), "and ends after the day began")
		})
	}
}
