package service

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// Each project gets the smaller of the former and the new limit, none counting as the largest.
func TestTheLowerOfTwoLimitsHolds(t *testing.T) {
	t.Parallel()
	raised, lowered, added, removed := uuid.New(), uuid.New(), uuid.New(), uuid.New()

	require.Equal(t,
		map[uuid.UUID]int{raised: 1, lowered: 1, added: 3, removed: 2},
		lowerLimits(map[uuid.UUID]int{raised: 1, lowered: 4, removed: 2}, map[uuid.UUID]int{raised: 5, lowered: 1, added: 3}))
	require.Equal(t, map[uuid.UUID]int{removed: 2}, lowerLimits(map[uuid.UUID]int{removed: 2}, nil))
}
