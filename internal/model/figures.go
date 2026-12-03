package model

import (
	"math"
	"slices"
	"time"
)

// RunFigures are the figures of the Live page (B43), of one project or of all: the runs open now,
// today's finished runs by verdict and how fast they got it, the queue wait of the last hour,
// the time answered runs saved today, and the slots.
type RunFigures struct {
	Waiting, Queued, Running  int
	Green, Red, Errored       int // finished today
	TimeToVerdictMedian       *time.Duration
	TimeToVerdictPercentile90 *time.Duration
	QueueWaitMedian           *time.Duration // of the runs that got their slot in the last hour
	Saved                     time.Duration  // by runs answered from the record today (B3; none until it exists)
	SlotsInUse, SlotsTotal    int
	Rebuilding                bool   // the figures are being rebuilt from the record and may lag it
	Truncated                 bool   // a sample set reached its capacity: the durations leave out runs past it
	Day                       string // today, YYYY-MM-DD in the figures' time zone
	TimeZone                  string
}

// Percentile answers the value under which the share (0 to 1) of durations lie, by the nearest
// rank; nil without durations.
func Percentile(durations []time.Duration, share float64) *time.Duration {
	if len(durations) == 0 {
		return nil
	}
	return PercentileOfSorted(slices.Sorted(slices.Values(durations)), share)
}

// PercentileOfSorted is Percentile of durations sorted already, in constant time.
func PercentileOfSorted(sorted []time.Duration, share float64) *time.Duration {
	if len(sorted) == 0 {
		return nil
	}
	rank := int(math.Ceil(share*float64(len(sorted)))) - 1 // the nearest rank, counted from 1
	return new(sorted[min(max(rank, 0), len(sorted)-1)])
}
