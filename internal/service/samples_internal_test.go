package service

import (
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

func TestSortedDurationsAnswerWhatASortedSliceAnswers(t *testing.T) {
	t.Parallel()
	random := rand.New(rand.NewPCG(1, 2)) //nolint:gosec // G404: a reproducible sequence, no secret
	var samples sortedDurations
	var reference []time.Duration
	for index := range 3000 {
		samples.add(time.Duration(random.IntN(100)), true) // a load, with duplicates
		reference = append(reference, samples.pending[index])
	}
	samples.sort()
	slices.Sort(reference)
	for step := range 20000 {
		duration := time.Duration(random.IntN(120))
		if random.IntN(3) == 0 {
			samples.remove(duration)
			if position, found := slices.BinarySearch(reference, duration); found {
				reference = slices.Delete(reference, position, position+1)
			}
		} else {
			samples.add(duration, false)
			position, _ := slices.BinarySearch(reference, duration)
			reference = slices.Insert(reference, position, duration)
		}
		if step%997 != 0 {
			continue
		}
		require.Equal(t, len(reference), samples.len())
		for _, share := range []float64{0, 0.1, 0.5, 0.9, 1} {
			require.Equal(t, model.PercentileOfSorted(reference, share), samples.percentile(share), "share %v at step %d", share, step)
		}
	}
	var flattened []time.Duration
	for _, chunk := range samples.chunks {
		require.NotEmpty(t, chunk)
		require.LessOrEqual(t, len(chunk), 2*sampleChunk, "a chunk splits before it grows past twice its size")
		flattened = append(flattened, chunk...)
	}
	require.Equal(t, reference, flattened)
	for range len(reference) {
		samples.remove(samples.at(0))
	}
	require.Zero(t, samples.len())
	require.Empty(t, samples.chunks)
	require.Nil(t, samples.percentile(0.5))
}
