//go:build outputsheap

package execute_test

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// At the build's bounds, 100 000 entries at the bounds of depth and path length, the copy's heap
// peaks below 64 MiB (B123). It makes 100 000 files and takes minutes: `go test -tags outputsheap
// -run TestTheCopysHeapPeaksBelowItsBound ./internal/agent/execute/`.
func TestTheCopysHeapPeaksBelowItsBound(t *testing.T) { //nolint:paralleltest // measures the heap
	peak, kept := measureCopyHeap(t, 100_000)
	t.Logf("peak %d MiB, kept %d MiB", peak>>20, kept>>20)
	require.Less(t, peak, uint64(64<<20))
}
