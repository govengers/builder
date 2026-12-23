package service

import (
	"cmp"
	"slices"
	"time"

	"github.com/govengers/builder/internal/model"
)

// unestimated is the estimate of a unit no executed attempt tells of (B124).
const unestimated = 5 * time.Second

// redRunPenalty is how much later than it was a run with a red unit counts as queued when units are
// handed out (B124, B143): the runs queued shortly after it go first, and it is not passed for good.
const redRunPenalty = 2 * time.Minute

// rankUnits sets each unit's place in its run's order (B124): those that failed in the newest run
// first, then by estimate, the longest first; units alike in both by name.
func rankUnits(attempts []model.RunUnit, histories map[string]model.UnitHistory) {
	estimate := func(unit string) time.Duration {
		if median := histories[unit].Median; median != nil {
			return *median
		}
		return unestimated
	}
	order := make([]int, len(attempts))
	for position := range order {
		order[position] = position
	}
	slices.SortFunc(order, func(left, right int) int {
		first, second := attempts[left].Unit, attempts[right].Unit
		if failed := histories[first].Failed; failed != histories[second].Failed {
			if failed {
				return -1
			}
			return 1
		}
		return cmp.Or(cmp.Compare(estimate(second), estimate(first)), cmp.Compare(first, second))
	})
	for rank, position := range order {
		attempts[position].Rank = rank
	}
}
