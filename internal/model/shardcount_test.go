package model

import (
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// timings are executions with start + work/shards seconds, the newest first.
func timings(start, work float64, shards ...int) []ShardTiming {
	history := make([]ShardTiming, len(shards))
	for index, count := range shards {
		history[index] = ShardTiming{Shards: count, Longest: time.Duration((start + work/float64(count)) * float64(time.Second))}
	}
	return history
}

func TestChooseShards(t *testing.T) {
	for _, test := range []struct {
		name    string
		history []ShardTiming
		failed  int
		target  int
		maximum int
		want    int
	}{
		{name: "no history takes the most", target: 45, maximum: 8, want: 8},
		// 8 shards of 10 s start and 160 s of work: 30 s; 5 shards make 42 s
		{name: "one count, with room", history: timings(10, 160, 8), target: 45, maximum: 8, want: 5},
		{name: "one count, too slow", history: timings(10, 160, 2), target: 45, maximum: 8, want: 5},
		{name: "the fit over two counts finds the start cost", history: timings(30, 120, 4, 8), target: 45, maximum: 16, want: 8},
		{name: "the last count stays within a quarter above", history: timings(10, 160, 4), target: 45, maximum: 8, want: 4},
		{name: "the last count stays within a quarter below", history: timings(10, 160, 6), target: 45, maximum: 8, want: 6},
		{name: "only more than allowed would meet it", history: timings(10, 400, 4), target: 30, maximum: 8, want: 8},
		// 60 s of start: 4 shards make 97.5 s, a fifth gains only 7.5 s of them
		{name: "the start alone misses it", history: timings(60, 150, 1, 2), target: 45, maximum: 16, want: 4},
		{name: "a lowered maximum drops the last count", history: timings(10, 160, 8), target: 30, maximum: 4, want: 4},
		{name: "more shards slower: half as many as last", history: []ShardTiming{{Shards: 8, Longest: 67 * time.Second}, {Shards: 2, Longest: 61 * time.Second}}, target: 45, maximum: 8, want: 4},
		{name: "no count is kept without divisible work", history: []ShardTiming{{Shards: 8, Longest: 50 * time.Second}, {Shards: 2, Longest: 44 * time.Second}}, target: 50, maximum: 8, want: 4},
		{name: "a prediction at the target meets it", history: []ShardTiming{{Shards: 2, Longest: 80 * time.Second}, {Shards: 1, Longest: 150 * time.Second}}, target: 45, maximum: 8, want: 4},
		{name: "equal times leave no divisible work", history: []ShardTiming{{Shards: 30, Longest: 45 * time.Second}, {Shards: 1, Longest: 45 * time.Second}}, target: 45, maximum: 32, want: 15},
		{name: "two close times the wrong way round", history: []ShardTiming{{Shards: 9, Longest: 53 * time.Second}, {Shards: 8, Longest: 52 * time.Second}}, target: 45, maximum: 16, want: 8},
		{name: "one stale time of few shards", history: append(timings(30, 0, 8, 8, 8), ShardTiming{Shards: 4, Longest: 25 * time.Second}), target: 45, maximum: 8, want: 4},
		// 51.010 s and 45.909 s: the second shard gains exactly a tenth, which is not less
		{name: "a tenth gained is not too little", history: []ShardTiming{{Shards: 2, Longest: 45909 * time.Millisecond}, {Shards: 1, Longest: 51010 * time.Millisecond}}, target: 30, maximum: 8, want: 2},
		// 16 s measured: 8 s of them are taken for the start, not 10, so 2 shards make 12 s
		{name: "quicker than the start cost assumed", history: timings(0, 16, 1), target: 12, maximum: 8, want: 2},
		{name: "at most half fewer in one step", history: timings(0, 16, 7), target: 45, maximum: 8, want: 4},
		{name: "half of the last count, not of the smallest", history: timings(0, 16, 8, 8, 8, 2), target: 600, maximum: 8, want: 4},
		{name: "a failed count is not taken again", history: timings(0, 16, 6), failed: 4, target: 45, maximum: 8, want: 5},
		{name: "the maximum goes before a failed count", failed: 8, target: 45, maximum: 8, want: 8},
	} {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.want, ChooseShards(test.history, test.failed, time.Duration(test.target)*time.Second, test.maximum))
		})
	}
}

// A part that no run under 4 shards finishes settles on 4, though its times ask for one shard,
// and never goes below it again.
func TestAPartSettlesOnACountThatFinishes(t *testing.T) {
	var history []ShardTiming
	var counts []int
	failed := 0
	for range 150 {
		count := ChooseShards(history, failed, 45*time.Second, 8)
		counts = append(counts, count)
		if count < 4 {
			failed = max(failed, count)
			continue
		}
		history = append([]ShardTiming{{Shards: count, Longest: 16 * time.Second / time.Duration(count)}}, history...)
	}
	assert.Equal(t, []int{8, 4, 2, 3, 4}, counts[:5])
	assert.Equal(t, slices.Repeat([]int{4}, 146), counts[4:])
}

// The package's tests run in parallel from one run on: the count follows within a few runs, down
// to where the older, slower times of more shards leave no divisible work to read.
func TestAPartThatBecameFasterGetsFewerShards(t *testing.T) {
	history := timings(10, 280, 8, 8, 8, 8, 8, 8, 8, 8, 8, 8)
	count := ChooseShards(history, 0, 45*time.Second, 8)
	assert.Equal(t, 8, count)
	for range 6 {
		history = append(timings(10, 60, count), history...)
		count = ChooseShards(history, 0, 45*time.Second, 8)
		t.Log(count)
	}
	assert.LessOrEqual(t, count, 5)
}

// A part that only grows slower with more shards, 59 + shards seconds, is not given more of them.
func TestShardsThatOnlySlowAPartDownAreTakenAway(t *testing.T) {
	var history []ShardTiming
	count := 1
	for range 8 {
		history = append([]ShardTiming{{Shards: count, Longest: time.Duration(59+count) * time.Second}}, history...)
		count = ChooseShards(history, 0, 45*time.Second, 8)
		assert.LessOrEqual(t, count, 2, "after %d runs", len(history))
	}
}

func TestAPartWithATargetHoldsAsManyShardsAsItRan(t *testing.T) {
	parent := Run{Recipe: Recipe{Parts: []Part{
		{Name: "cli", Command: []string{"test"}, Shards: 4, Timeout: time.Minute, Target: 45 * time.Second},
		{Name: "lint", Command: []string{"lint"}, Shards: 1, Timeout: time.Minute},
	}}}
	chosen := parent.WithShards(map[string]int{"cli": 2, "lint": 3}).PartRuns("")
	require.Len(t, chosen, 3)
	assert.Equal(t, 4, parent.Recipe.Parts[0].Shards, "the declaration is left as it is")
	assert.True(t, parent.Holds(chosen))
	alone := parent.WithShards(map[string]int{"cli": 1}).PartRuns("")
	assert.Equal(t, Shard{Index: 1, Total: 1}, alone[0].Shard, "a part with a target is always a shard")
	assert.Equal(t, Shard{}, alone[1].Shard)
	closed := parent
	closed.Recipe.Parts = append(slices.Clone(parent.Recipe.Parts), Part{Name: ClosingPartName, Command: []string{"cover"}, Shards: 1, Timeout: time.Minute, Closing: true})
	queuedClosing := closed.partRun(closed.Recipe.Parts[2], "")
	assert.True(t, closed.Holds(chosen), "before the closing part is queued")
	done := slices.Clone(chosen)
	for index := range done {
		done[index].State, done[index].Verdict, done[index].PartMergedAt = RunStateFinished, VerdictGreen, new(time.Now())
	}
	assert.True(t, closed.Holds(append(done, queuedClosing)), "and after")
	assert.False(t, parent.Holds(chosen[1:]), "a shard is missing")
	assert.False(t, parent.Holds(chosen[2:]), "the part is missing")
	assert.False(t, parent.Holds(parent.WithShards(map[string]int{"cli": 1}).PartRuns("")[1:]))
	assert.True(t, parent.Holds(parent.WithShards(map[string]int{"cli": 1}).PartRuns("")))
}

func TestATargetIsStoredAndBounded(t *testing.T) {
	declared := []Part{{Name: "cli", Command: []string{"test"}, Shards: 4, Timeout: time.Minute, Target: 45 * time.Second}}
	read, err := ParseParts([]byte(CanonicalParts(declared)))
	require.NoError(t, err)
	assert.Equal(t, declared, read)
	for _, broken := range []Part{
		{Name: "cli", Command: []string{"test"}, Shards: 1, Timeout: time.Minute, Target: time.Second},
		{Name: "cli", Command: []string{"test"}, Shards: 2, Timeout: time.Minute, Target: -time.Second},
		{Name: "cli", Command: []string{"test"}, Shards: 2, Timeout: time.Minute, Target: 25 * time.Hour},
		{Name: "cli", Command: []string{"test"}, Shards: 2, Timeout: time.Minute, Target: 1500 * time.Millisecond},
	} {
		_, err := ParseParts([]byte(CanonicalParts([]Part{broken})))
		if broken.Target == 1500*time.Millisecond {
			require.NoError(t, err, "stored in whole seconds")
			continue
		}
		assert.Error(t, err, "%v with %d shards", broken.Target, broken.Shards)
	}
}
