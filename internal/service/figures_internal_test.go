package service

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestTheDaysOfTheFiguresFollowTheCalendar(t *testing.T) {
	t.Parallel()
	santiago, err := time.LoadLocation("America/Santiago")
	require.NoError(t, err)
	berlin, err := time.LoadLocation("Europe/Berlin")
	require.NoError(t, err)
	testCases := []struct {
		name      string
		now       time.Time
		zone      *time.Location
		wantStart time.Time
		wantNext  time.Time
	}{
		{
			// Santiago moves its clock from 00:00 to 01:00 on 6 September 2026: that day has no midnight.
			name: "the evening before a skipped midnight", now: time.Date(2026, 9, 5, 23, 30, 0, 0, santiago), zone: santiago,
			wantStart: time.Date(2026, 9, 5, 0, 0, 0, 0, santiago), wantNext: time.Date(2026, 9, 6, 1, 0, 0, 0, santiago),
		},
		{
			name: "a day without a midnight starts at its first moment", now: time.Date(2026, 9, 6, 12, 0, 0, 0, santiago), zone: santiago,
			wantStart: time.Date(2026, 9, 6, 1, 0, 0, 0, santiago), wantNext: time.Date(2026, 9, 7, 0, 0, 0, 0, santiago),
		},
		{
			name: "a day of 23 hours", now: time.Date(2026, 3, 29, 12, 0, 0, 0, berlin), zone: berlin,
			wantStart: time.Date(2026, 3, 29, 0, 0, 0, 0, berlin), wantNext: time.Date(2026, 3, 30, 0, 0, 0, 0, berlin),
		},
		{
			name: "a day of 25 hours", now: time.Date(2026, 10, 25, 12, 0, 0, 0, berlin), zone: berlin,
			wantStart: time.Date(2026, 10, 25, 0, 0, 0, 0, berlin), wantNext: time.Date(2026, 10, 26, 0, 0, 0, 0, berlin),
		},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			start := startOfDay(testCase.now, testCase.zone)
			require.True(t, testCase.wantStart.Equal(start), "start %s, want %s", start, testCase.wantStart)
			next := nextStartOfDay(start, testCase.zone)
			require.True(t, testCase.wantNext.Equal(next), "next %s, want %s", next, testCase.wantNext)
			require.True(t, next.After(testCase.now), "the next day starts after now: a deadline, never a loop")
		})
	}
	require.Equal(t, 23*time.Hour, nextStartOfDay(time.Date(2026, 3, 29, 0, 0, 0, 0, berlin), berlin).Sub(time.Date(2026, 3, 29, 0, 0, 0, 0, berlin)))
	require.Equal(t, 25*time.Hour, nextStartOfDay(time.Date(2026, 10, 25, 0, 0, 0, 0, berlin), berlin).Sub(time.Date(2026, 10, 25, 0, 0, 0, 0, berlin)))
}
