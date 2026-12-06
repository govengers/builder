package imagecache

import (
	"fmt"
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

// writeEntry writes a one-block file below images at name, last used at used, and answers it.
func writeEntry(t *testing.T, images, name string, used time.Time) string {
	t.Helper()
	file := filepath.Join(images, name)
	require.NoError(t, os.MkdirAll(filepath.Dir(file), 0o750))
	require.NoError(t, os.WriteFile(file, []byte("x"), 0o600))
	require.NoError(t, os.Chtimes(file, used, used))
	return file
}

// evictWith runs one eviction of images under bound blocks at now.
func evictWith(t *testing.T, images string, bound int64, now time.Time) Eviction {
	t.Helper()
	root, err := os.OpenRoot(images)
	require.NoError(t, err)
	defer func() { _ = root.Close() }()
	eviction, err := Bound{Bytes: bound * blockOf(t), Uses: New()}.Evict(t.Context(), root, uuid.New(), now)
	require.NoError(t, err)
	return eviction
}

// Only the caches of images count, and only they lose entries: what an agent's sweep moved aside
// below images/ for its removal, or anything else not named as an image, is neither measured nor
// taken, so live entries are never evicted to make up for it (B70, B90).
func TestOnlyTheCachesOfImagesAreBounded(t *testing.T) {
	t.Parallel()
	images, now := t.TempDir(), time.Now()
	image := strings.Repeat("a", 64)
	live := make([]string, 0, 6)
	for index := range 6 {
		name := fmt.Sprintf("%02d", index)
		live = append(live, writeEntry(t, images, filepath.Join(image, "go-build", name, name+"-d"), now.Add(-20*time.Hour)))
	}
	aside := ".removing-" + strings.Repeat("b", 64) + "-" + uuid.NewString()
	for index := range 8 {
		name := fmt.Sprintf("%02d", index)
		writeEntry(t, images, filepath.Join(aside, "go-build", name, name+"-d"), now.Add(-30*time.Hour))
	}
	writeEntry(t, images, filepath.Join("not-an-image", "go-build", "00", "00-d"), now.Add(-30*time.Hour))

	eviction := evictWith(t, images, 10, now)

	require.Zero(t, eviction.Files, "six live entries are within a bound of ten")
	require.Equal(t, 6*blockOf(t), eviction.BytesBefore, "the images' caches alone are measured")
	for _, file := range live {
		require.FileExists(t, file)
	}
}

// Only entries untouched for an hour may go: when the older ones do not bring the caches down to
// 90 %, a fresh entry stays all the same and the caches stay over the bound until it is an hour old
// (B70).
func TestAnEntryUsedWithinTheHourStaysThoughTheBoundStaysExceeded(t *testing.T) {
	t.Parallel()
	images, now := t.TempDir(), time.Now()
	image := strings.Repeat("a", 64)
	old := []string{
		writeEntry(t, images, filepath.Join(image, "go-build", "00", "00-d"), now.Add(-3*time.Hour)),
		writeEntry(t, images, filepath.Join(image, "go-build", "01", "01-d"), now.Add(-2*time.Hour)),
	}
	fresh := make([]string, 0, 3)
	for index := range 3 {
		name := fmt.Sprintf("1%d", index)
		fresh = append(fresh, writeEntry(t, images, filepath.Join(image, "go-build", name, name+"-d"), now.Add(-30*time.Minute)))
	}

	eviction := evictWith(t, images, 2, now)

	require.Equal(t, 2, eviction.Files, "both old entries, not enough for 90 % of the bound")
	for _, file := range old {
		require.NoFileExists(t, file)
	}
	for _, file := range fresh {
		require.FileExists(t, file, "used within the hour")
	}
	require.Greater(t, eviction.BytesBefore-eviction.Bytes, 2*blockOf(t), "still over the bound")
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
