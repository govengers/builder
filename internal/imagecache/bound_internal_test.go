package imagecache

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// The size noted after an eviction is what is left: the walk's skip decides on it (B70).
func TestTheSizeAfterAnEvictionIsNoted(t *testing.T) {
	t.Parallel()
	images, now, block := t.TempDir(), time.Now().Truncate(time.Hour).Add(30*time.Minute), blockOf(t)
	for index := range 12 {
		name := string(rune('a'+index)) + "a-d"
		file := filepath.Join(images, strings.Repeat("a", 64), "go-build", name[:2], name)
		require.NoError(t, os.MkdirAll(filepath.Dir(file), 0o750))
		require.NoError(t, os.WriteFile(file, []byte("x"), 0o600))
		used := now.Add(-time.Duration(20-index) * time.Hour)
		require.NoError(t, os.Chtimes(file, used, used))
	}
	root, err := os.OpenRoot(images)
	require.NoError(t, err)
	defer func() { _ = root.Close() }()
	project, sizes := uuid.New(), &Sizes{}

	eviction, err := Bound{Bytes: 10 * block, Uses: New(), Sizes: sizes}.Evict(t.Context(), root, project, now)

	require.NoError(t, err)
	require.Positive(t, eviction.Files)
	sizes.mutex.Lock()
	defer sizes.mutex.Unlock()
	require.Equal(t, eviction.BytesBefore-eviction.Bytes, sizes.sizes[project].bytes, "the size left after the eviction")
	require.Equal(t, now, sizes.sizes[project].measured)
}

// A project measured under 80 % of its bound waits for its next walk up to an hour; one measured at
// 80 % or above, one measured an hour ago and one never measured are walked; a nil record knows
// nothing (B70).
func TestOnlyAProjectFarUnderItsBoundAndRecentlyMeasuredIsSkipped(t *testing.T) {
	t.Parallel()
	now, far, near, unknown := time.Now(), uuid.New(), uuid.New(), uuid.New()
	sizes := &Sizes{}
	sizes.note(far, 79, now)
	sizes.note(near, 80, now)
	require.True(t, sizes.FarUnder(far, 100, now.Add(WalkAge-time.Second)))
	require.False(t, sizes.FarUnder(far, 100, now.Add(WalkAge)), "an hour later it is walked again")
	require.False(t, sizes.FarUnder(near, 100, now))
	require.False(t, sizes.FarUnder(unknown, 100, now))
	var none *Sizes
	none.note(far, 1, now)
	require.False(t, none.FarUnder(far, 100, now))
}

// blockOf is what one small file takes on this disk.
func blockOf(t *testing.T) int64 {
	t.Helper()
	sample := filepath.Join(t.TempDir(), "sample")
	require.NoError(t, os.WriteFile(sample, []byte("x"), 0o600))
	information, err := os.Lstat(sample)
	require.NoError(t, err)
	return Blocks(information)
}
