package service

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// What failed in the newest run comes first, then the longest; a unit without history counts five
// seconds (B124).
func TestTheUnitsOfARunAreRankedByWhatTheyDidBefore(t *testing.T) {
	t.Parallel()
	lasting := func(duration time.Duration, failed bool) model.UnitHistory {
		return model.UnitHistory{Median: &duration, Failed: failed}
	}
	attempts := []model.RunUnit{
		{Unit: "quick"}, {Unit: "new-b"}, {Unit: "slow"}, {Unit: "failed-quick"}, {Unit: "new-a"}, {Unit: "failed-slow"},
	}

	rankUnits(attempts, map[string]model.UnitHistory{
		"quick": lasting(time.Second, false), "slow": lasting(time.Minute, false),
		"failed-quick": lasting(time.Second, true), "failed-slow": lasting(time.Minute, true),
	})

	ordered := make([]string, len(attempts))
	for _, attempt := range attempts {
		ordered[attempt.Rank] = attempt.Unit
	}
	require.Equal(t, []string{"failed-slow", "failed-quick", "slow", "new-a", "new-b", "quick"}, ordered)
}
