package model

import (
	"math"
	"slices"
	"time"
)

// The constants of the choice of a part's shard count from recorded times (B135).
const (
	// shardStart is the start cost taken for a shard while only one count was ever measured, never
	// more than half of what was measured.
	shardStart = 10 * time.Second
	// shardTimingWeight is what each older measurement counts beside the next newer one, so a
	// package that became faster or slower is believed within a few runs.
	shardTimingWeight = 0.7
	// leastWork is the divisible work, in seconds, below which a fit says there is none: equal
	// times fit a remainder of the arithmetic.
	leastWork = 0.001
)

// ShardTiming is how long one green execution of a part with that many shards took: its longest
// shard, from its start to its end.
type ShardTiming struct {
	Shards  int
	Longest time.Duration
}

// ChooseShards is how many shards a part with a target runs in, at most maximum (B135): history
// holds its green executions, the newest first, and failed is the highest count of which a shard
// timed out or was killed for memory, 0 for none. The count the times ask for is at least half
// (rounded up) of the newest green count, at least the smallest green one too where the times
// show no divisible work, and above failed. Without a green execution it is maximum.
func ChooseShards(history []ShardTiming, failed int, target time.Duration, maximum int) int {
	count := maximum
	if len(history) > 0 {
		last := history[0].Shards
		start, work := fitShards(history)
		floor := (last + 1) / 2
		if milliseconds(work) == 0 {
			smallest := slices.MinFunc(history, func(a, b ShardTiming) int { return a.Shards - b.Shards }).Shards
			floor = max(floor, smallest)
		}
		count = max(floor, countForTarget(milliseconds(start), milliseconds(work), target.Milliseconds(), last, maximum))
	}
	return min(max(count, failed+1), maximum)
}

// countForTarget is what the fit alone asks for: it keeps the last count while that stays within
// a quarter of wanted, else takes the smallest count that meets it, and where none does, the one
// after which another shard gains less than a tenth. Times are whole milliseconds, as run times
// are recorded, and every comparison is multiplied out by the counts: nothing is rounded at a
// boundary.
func countForTarget(start, work, wanted int64, last, maximum int) int {
	total := func(shards int) int64 { return start*int64(shards) + work } // shards times their time
	// without divisible work there is no count to keep: fewer shards are as fast
	if work > 0 && last <= maximum {
		if off := total(last) - wanted*int64(last); 4*max(off, -off) <= wanted*int64(last) { // shardBand
			return last
		}
	}
	for shards := 1; shards <= maximum; shards++ {
		if total(shards) <= wanted*int64(shards) {
			return shards
		}
	}
	if start < wanted {
		return maximum // only more shards than allowed would meet it
	}
	for shards := 1; shards < maximum; shards++ {
		// one more saves work/(s(s+1)) of total(s)/s: less than a tenth of it (shardGain)
		if 10*work < total(shards)*int64(shards+1) {
			return shards
		}
	}
	return maximum
}

func milliseconds(seconds float64) int64 { return int64(math.Round(seconds * 1000)) }

// fitShards answers the start cost and the divisible work, in seconds, by weighted least squares
// over 1/shards. Where the fit says that more shards are not faster, no work is divisible and all
// is start cost. Where history holds one count only, its measurements say it with an assumed
// start cost.
func fitShards(history []ShardTiming) (start, work float64) {
	var weights, sumAt, sumSeconds, sumAtAt, sumAtSeconds float64
	weight := 1.0
	for _, timing := range history {
		share, seconds := 1/float64(timing.Shards), timing.Longest.Seconds()
		weights, sumAt, sumSeconds = weights+weight, sumAt+weight*share, sumSeconds+weight*seconds
		sumAtAt, sumAtSeconds = sumAtAt+weight*share*share, sumAtSeconds+weight*share*seconds
		weight *= shardTimingWeight
	}
	if slices.ContainsFunc(history, func(timing ShardTiming) bool { return timing.Shards != history[0].Shards }) {
		work = (weights*sumAtSeconds - sumAt*sumSeconds) / (weights*sumAtAt - sumAt*sumAt)
		start = (sumSeconds - work*sumAt) / weights
		switch {
		case work < leastWork:
			return sumSeconds / weights, 0
		case start < 0:
			return 0, sumAtSeconds / sumAtAt
		}
		return start, work
	}
	return fitOneCount(history)
}

// fitOneCount is fitShards over the newest count's measurements.
func fitOneCount(history []ShardTiming) (start, work float64) {
	var weights, sum float64
	weight := 1.0
	count := history[0].Shards
	for _, timing := range history {
		if timing.Shards == count {
			weights, sum = weights+weight, sum+weight*timing.Longest.Seconds()
		}
		weight *= shardTimingWeight
	}
	mean := sum / weights
	start = min(shardStart.Seconds(), mean/2)
	return start, (mean - start) * float64(count)
}
