package service

import (
	"math"
	"slices"
	"sort"
	"time"
)

// sampleChunk is the size the chunks of a sortedDurations are cut to; a chunk splits at twice it.
const sampleChunk = 512

// sortedDurations are samples kept in order, for exact percentiles at any time. They are held in
// sorted chunks of at most 2*sampleChunk, each chunk's samples at most the next one's first: an
// insert or a removal finds its chunk by binary search and moves at most a chunk's samples, a
// percentile walks the chunks' lengths. Samples added while loading are appended unsorted and
// sorted once (sort).
type sortedDurations struct {
	chunks  [][]time.Duration
	length  int
	pending []time.Duration
}

func (d *sortedDurations) len() int { return d.length + len(d.pending) }

// add inserts a sample in order, or appends it while loading (sort sorts once).
func (d *sortedDurations) add(duration time.Duration, loading bool) {
	if loading {
		d.pending = append(d.pending, duration)
		return
	}
	d.length++
	if len(d.chunks) == 0 {
		d.chunks = [][]time.Duration{{duration}}
		return
	}
	index := min(d.chunkFor(duration), len(d.chunks)-1)
	chunk := d.chunks[index]
	position, _ := slices.BinarySearch(chunk, duration)
	chunk = slices.Insert(chunk, position, duration)
	if len(chunk) <= 2*sampleChunk {
		d.chunks[index] = chunk
		return
	}
	upper := slices.Clone(chunk[sampleChunk:])
	d.chunks[index] = slices.Clip(chunk[:sampleChunk])
	d.chunks = slices.Insert(d.chunks, index+1, upper)
}

// remove takes out one sample of that duration, if there is one.
func (d *sortedDurations) remove(duration time.Duration) {
	// The first chunk that ends at or after the duration holds it, if any does: every chunk
	// before ends before it, and a later chunk holding it would make this one end at it.
	index := d.chunkFor(duration)
	if index == len(d.chunks) {
		return
	}
	position, found := slices.BinarySearch(d.chunks[index], duration)
	if !found {
		return
	}
	d.length--
	d.chunks[index] = slices.Delete(d.chunks[index], position, position+1)
	if len(d.chunks[index]) == 0 {
		d.chunks = slices.Delete(d.chunks, index, index+1)
	}
}

// chunkFor is the first chunk that ends at or after the duration, len(chunks) when none does.
func (d *sortedDurations) chunkFor(duration time.Duration) int {
	return sort.Search(len(d.chunks), func(index int) bool {
		chunk := d.chunks[index]
		return chunk[len(chunk)-1] >= duration
	})
}

// sort puts the samples appended while loading in order, once, in chunks of sampleChunk.
func (d *sortedDurations) sort() {
	if len(d.pending) == 0 {
		return
	}
	all := d.pending
	for _, chunk := range d.chunks {
		all = append(all, chunk...)
	}
	slices.Sort(all)
	d.chunks, d.length, d.pending = nil, len(all), nil
	for chunk := range slices.Chunk(all, sampleChunk) {
		d.chunks = append(d.chunks, slices.Clip(chunk))
	}
}

// at is the sample of that rank, counted from 0 in order.
func (d *sortedDurations) at(rank int) time.Duration {
	for _, chunk := range d.chunks {
		if rank < len(chunk) {
			return chunk[rank]
		}
		rank -= len(chunk)
	}
	panic("sortedDurations: rank out of range")
}

// percentile is the nearest-rank value under which the share of the samples lie (as
// model.PercentileOfSorted); nil without one.
func (d *sortedDurations) percentile(share float64) *time.Duration {
	if d.length == 0 {
		return nil
	}
	rank := int(math.Ceil(share*float64(d.length))) - 1 // the nearest rank, counted from 1
	return new(d.at(min(max(rank, 0), d.length-1)))
}
