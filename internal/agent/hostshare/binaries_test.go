package hostshare_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/hostshare"
)

// servedFiles are files the server has, by hash, counting what is asked of it.
type servedFiles struct {
	mutex sync.Mutex
	kept  map[string]string
	gets  int
}

func (s *servedFiles) Put(_ context.Context, _ uuid.UUID, _, path string, _ bool) (string, error) {
	content, err := os.ReadFile(path) //nolint:gosec // G304: the test's own file
	if err != nil {
		return "", err
	}
	return s.has(string(content)), nil
}

func (s *servedFiles) Get(_ context.Context, _ uuid.UUID, hash, destination string, _ bool) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	content, found := s.kept[hash]
	if !found {
		return hostshare.ErrNoFile
	}
	s.gets++
	return os.WriteFile(destination, []byte(content), 0o700) //nolint:gosec // G306: executable
}

func (s *servedFiles) has(content string) string {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	sum := sha256.Sum256([]byte(content))
	hash := hex.EncodeToString(sum[:])
	s.kept[hash] = content
	return hash
}

func newBinaries(t *testing.T, directory string, files hostshare.Files, maximum int64) *hostshare.Binaries {
	t.Helper()
	binaries, err := hostshare.NewBinaries(&hostshare.BinariesOptions{Directory: directory, Files: files, MaximumBytes: maximum})
	require.NoError(t, err)
	require.NoError(t, binaries.Load())
	return binaries
}

// However many units ask for a binary at once, the host takes it from the server once (B143).
func TestManyUnitsOfOneBinaryBringItOnce(t *testing.T) {
	t.Parallel()
	files := &servedFiles{kept: map[string]string{}}
	hash := files.has("a test binary")
	binaries := newBinaries(t, filepath.Join(t.TempDir(), "binaries"), files, 0)
	var group sync.WaitGroup
	paths, failures := make([]string, 8), make([]error, 8)

	for index := range paths {
		group.Go(func() {
			var release func()
			paths[index], release, failures[index] = binaries.Take(t.Context(), uuid.New(), hash)
			if release != nil {
				release()
				release() // twice is harmless
			}
		})
	}
	group.Wait()

	for index := range paths {
		require.NoError(t, failures[index])
		require.Equal(t, paths[0], paths[index])
	}
	require.Equal(t, 1, files.gets)
	information, err := os.Stat(paths[0])
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o555), information.Mode().Perm())

	_, _, err = binaries.Take(t.Context(), uuid.New(), strings.Repeat("0", 64))
	require.ErrorIs(t, err, hostshare.ErrNoFile)
	_, _, err = binaries.Take(t.Context(), uuid.New(), "../escape")
	require.Error(t, err)
}

// Past its bound the host lets go what was used longest ago, never what an execution holds.
func TestTheBinariesAreBounded(t *testing.T) {
	t.Parallel()
	files := &servedFiles{kept: map[string]string{}}
	one, two, three := files.has("binary one"), files.has("binary two"), files.has("binary 333")
	directory := filepath.Join(t.TempDir(), "binaries")
	binaries := newBinaries(t, directory, files, 25) // two of the three
	take := func(hash string) func() {
		_, release, err := binaries.Take(t.Context(), uuid.New(), hash)
		require.NoError(t, err)
		return release
	}

	held := take(one)
	take(two)()
	take(three)()

	require.FileExists(t, filepath.Join(directory, one), "held, though the oldest")
	require.NoFileExists(t, filepath.Join(directory, two))
	require.FileExists(t, filepath.Join(directory, three))
	held()
}

// What an earlier agent left is used when its bytes still have their hash, and brought again when
// not; anything else in the directory goes.
func TestTheBinariesOfAnEarlierAgentAreReadOnce(t *testing.T) {
	t.Parallel()
	files := &servedFiles{kept: map[string]string{}}
	whole, torn := files.has("a whole one"), files.has("a torn one")
	directory := filepath.Join(t.TempDir(), "binaries")
	require.NoError(t, os.MkdirAll(directory, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(directory, whole), []byte("a whole one"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(directory, torn), nil, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(directory, ".get-1"), []byte("cut"), 0o600))
	binaries := newBinaries(t, directory, files, 0)

	for _, hash := range []string{whole, torn} {
		path, release, err := binaries.Take(t.Context(), uuid.New(), hash)
		require.NoError(t, err)
		content, err := os.ReadFile(path) //nolint:gosec // G304: the test's store
		require.NoError(t, err)
		require.Equal(t, files.kept[hash], string(content))
		release()
	}

	require.Equal(t, 1, files.gets, "the torn one alone")
	require.NoFileExists(t, filepath.Join(directory, ".get-1"))
}

// given writes content to a file a build would give.
func given(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "0.test")
	require.NoError(t, os.WriteFile(path, []byte(content), 0o700)) //nolint:gosec // G306: executable
	return path
}

// A torn file an earlier agent left is replaced by what a build gives, never taken as checked.
func TestAGivenBinaryReplacesATornOne(t *testing.T) {
	t.Parallel()
	files := &servedFiles{kept: map[string]string{}}
	hash := files.has("a whole one")
	directory := filepath.Join(t.TempDir(), "binaries")
	require.NoError(t, os.MkdirAll(directory, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(directory, hash), []byte("torn"), 0o600))
	binaries := newBinaries(t, directory, files, 0)

	_, err := binaries.Give(t.Context(), uuid.New(), "binaries/0.test", given(t, "a whole one"))
	require.NoError(t, err)
	path, release, err := binaries.Take(t.Context(), uuid.New(), hash)

	require.NoError(t, err)
	defer release()
	content, err := os.ReadFile(path) //nolint:gosec // G304: the test's store
	require.NoError(t, err)
	require.Equal(t, "a whole one", string(content))
	require.Zero(t, files.gets)
}

// A file another binary's arrival removes before it was counted is not counted: the next unit
// brings it.
func TestABinaryRemovedBeforeItWasCountedIsBroughtAgain(t *testing.T) {
	t.Parallel()
	files := &servedFiles{kept: map[string]string{}}
	hash := files.has("binary one")
	directory := filepath.Join(t.TempDir(), "binaries")
	binaries := newBinaries(t, directory, files, 0)
	hostshare.BeforeKeeping(binaries, func() {
		require.NoError(t, os.Remove(filepath.Join(directory, hash))) // as an eviction would
		hostshare.BeforeKeeping(binaries, func() {})
	})
	_, err := binaries.Give(t.Context(), uuid.New(), "binaries/0.test", given(t, "binary one"))
	require.NoError(t, err)

	path, release, err := binaries.Take(t.Context(), uuid.New(), hash)

	require.NoError(t, err)
	defer release()
	require.FileExists(t, path)
	require.Equal(t, 1, files.gets)
}

// Held binaries take the host past its bound; letting them go makes room again (B143).
func TestReleasedBinariesMakeRoomAgain(t *testing.T) {
	t.Parallel()
	files := &servedFiles{kept: map[string]string{}}
	one, two := files.has("binary one"), files.has("binary two")
	directory := filepath.Join(t.TempDir(), "binaries")
	binaries := newBinaries(t, directory, files, 15) // one of the two
	_, releaseOne, err := binaries.Take(t.Context(), uuid.New(), one)
	require.NoError(t, err)
	_, releaseTwo, err := binaries.Take(t.Context(), uuid.New(), two)
	require.NoError(t, err)
	require.FileExists(t, filepath.Join(directory, one))
	require.FileExists(t, filepath.Join(directory, two))

	releaseOne()

	require.NoFileExists(t, filepath.Join(directory, one))
	require.FileExists(t, filepath.Join(directory, two))
	releaseTwo()
	require.FileExists(t, filepath.Join(directory, two), "within the bound it stays")
}

// A binary whose removal fails stays counted and goes once it can; a start that cannot reach the
// bound says so.
func TestAFailedRemovalStaysCounted(t *testing.T) {
	t.Parallel()
	if os.Geteuid() == 0 {
		t.Skip("root removes from every directory")
	}
	files := &servedFiles{kept: map[string]string{}}
	one, two := files.has("binary one"), files.has("binary two")
	directory := filepath.Join(t.TempDir(), "binaries")
	binaries := newBinaries(t, directory, files, 15)
	_, releaseOne, err := binaries.Take(t.Context(), uuid.New(), one)
	require.NoError(t, err)
	_, releaseTwo, err := binaries.Take(t.Context(), uuid.New(), two)
	require.NoError(t, err)
	writable := func(mode os.FileMode) {
		require.NoError(t, os.Chmod(directory, mode))
	}
	t.Cleanup(func() { _ = os.Chmod(directory, 0o700) }) //nolint:gosec // G302: the test's own directory
	writable(0o500)
	releaseTwo()
	releaseOne()
	require.FileExists(t, filepath.Join(directory, one))
	require.FileExists(t, filepath.Join(directory, two))
	restarted, err := hostshare.NewBinaries(&hostshare.BinariesOptions{Directory: directory, Files: files, MaximumBytes: 15})
	require.NoError(t, err)
	require.ErrorIs(t, restarted.Load(), fs.ErrPermission)

	writable(0o700)
	_, release, err := binaries.Take(t.Context(), uuid.New(), one)
	require.NoError(t, err)
	release()

	left, err := os.ReadDir(directory)
	require.NoError(t, err)
	require.Len(t, left, 1, "what could not go was still counted")
}

// Only a binary nothing holds is idle, and one taken since the listing stays (B172).
func TestOnlyAnIdleBinaryIsRemoved(t *testing.T) {
	t.Parallel()
	files := &servedFiles{kept: map[string]string{}}
	binaries := newBinaries(t, t.TempDir(), files, 0)
	held, free, taken := files.has("held"), files.has("free"), files.has("taken")
	paths := map[string]string{}
	take := func(hash string) func() {
		path, release, err := binaries.Take(t.Context(), uuid.New(), hash)
		require.NoError(t, err)
		paths[hash] = path
		return release
	}
	defer take(held)()
	take(free)()
	take(taken)()

	idle := binaries.Idle()
	require.Len(t, idle, 2)
	take(taken)() // used between the listing and the removal
	removed := 0
	for _, binary := range idle {
		gone, err := binary.Remove(t.Context())
		require.NoError(t, err)
		if gone {
			removed++
		}
	}

	require.Equal(t, 1, removed)
	require.FileExists(t, paths[held])
	require.FileExists(t, paths[taken])
	require.NoFileExists(t, paths[free])
}
