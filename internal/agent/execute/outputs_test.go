package execute_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/engine"
	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/model"
)

func digestOf(data string) string {
	sum := sha256.Sum256([]byte(data))
	return hex.EncodeToString(sum[:])
}

// bounds is a copy's bounds of the tests: plenty of entries, bytes as given.
func bounds(bytes int64) execute.OutputBounds {
	return execute.OutputBounds{Bytes: bytes, Entries: 1000}
}

// CopyOutputs copies the regular files of a job's outputs, nested ones too, with their sizes and
// digests, and never leaves the outputs nor opens a pipe or a device: the content is the job's
// (B123).
func TestOutputsAreCopiedAsRegularFilesOnly(t *testing.T) {
	t.Parallel()
	from, into, outside := t.TempDir(), filepath.Join(t.TempDir(), "copied"), t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(from, "pkg", "sub"), 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(from, "service.test"), []byte("binary"), 0o700)) //nolint:gosec // G306: an executable
	require.NoError(t, os.WriteFile(filepath.Join(from, "pkg", "sub", "log"), []byte("testlog"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(outside, "secret"), []byte("the host's"), 0o600))
	require.NoError(t, os.Symlink(filepath.Join(outside, "secret"), filepath.Join(from, "link")))
	require.NoError(t, os.Symlink(outside, filepath.Join(from, "linkdir")))
	require.NoError(t, syscall.Mkfifo(filepath.Join(from, "pipe"), 0o600))

	copied, err := execute.CopyOutputs(t.Context(), from, into, bounds(1<<20))
	require.NoError(t, err)
	require.ElementsMatch(t, []execute.Output{
		{Name: "service.test", Size: int64(len("binary")), SHA256: digestOf("binary")},
		{Name: "pkg/sub/log", Size: int64(len("testlog")), SHA256: digestOf("testlog")},
	}, copied)
	content, err := os.ReadFile(filepath.Join(into, "pkg", "sub", "log")) //nolint:gosec // G304: the test's own directory
	require.NoError(t, err)
	require.Equal(t, "testlog", string(content))
	for _, skipped := range []string{"link", "linkdir", "pipe"} {
		_, err := os.Lstat(filepath.Join(into, skipped))
		require.True(t, os.IsNotExist(err), "%s is not copied", skipped)
	}
	binary, err := os.Stat(filepath.Join(into, "service.test"))
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o550), binary.Mode().Perm(), "an executable stays one, read-only")
	log, err := os.Stat(filepath.Join(into, "pkg", "sub", "log"))
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o440), log.Mode().Perm(), "read-only, the job's write bit gone")
}

// The copy counts the bytes it copies against the bound and stops the moment their sum passes it,
// within a file: a stat is never trusted, and the copy stops one byte past (B123).
func TestOutputsOverTheBoundStopTheCopy(t *testing.T) {
	t.Parallel()
	from := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(from, "a"), []byte(strings.Repeat("a", 60)), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(from, "b"), []byte(strings.Repeat("b", 60)), 0o600))
	copied, err := execute.CopyOutputs(t.Context(), from, filepath.Join(t.TempDir(), "copied"), bounds(120))
	require.NoError(t, err, "exactly the bound passes")
	require.Len(t, copied, 2)

	_, err = execute.CopyOutputs(t.Context(), from, filepath.Join(t.TempDir(), "copied"), bounds(100))
	require.ErrorIs(t, err, execute.ErrOutputsTooLarge)
	into := filepath.Join(t.TempDir(), "copied")
	_, err = execute.CopyOutputs(t.Context(), from, into, bounds(30))
	require.ErrorIs(t, err, execute.ErrOutputsTooLarge, "within the first file")
	entries, err := os.ReadDir(into)
	require.NoError(t, err)
	require.Len(t, entries, 1, "the copy stopped in the first file")
	information, err := os.Stat(filepath.Join(into, entries[0].Name()))
	require.NoError(t, err)
	require.Equal(t, int64(31), information.Size(), "one byte past the bound, no more read")

	unbounded, err := execute.CopyOutputs(t.Context(), from, filepath.Join(t.TempDir(), "copied"), execute.OutputBounds{Bytes: math.MaxInt64, Entries: 10})
	require.NoError(t, err, "a bound of MaxInt64 does not overflow")
	require.Equal(t, int64(60), unbounded[0].Size)
}

// Many entries stop the copy at the entry bound, files of no bytes as well, quickly and in bounded
// memory: a directory is listed a batch at a time and one buffer serves every file (B123).
func TestManyEntriesStopTheCopyInBoundedMemory(t *testing.T) { //nolint:paralleltest // measures the heap
	from := t.TempDir()
	for index := range 200_000 {
		file, err := os.Create(filepath.Join(from, "f"+strconv.Itoa(index))) //nolint:gosec // G304: the test's own directory
		require.NoError(t, err)
		require.NoError(t, file.Close())
	}
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	began := time.Now()
	copied, err := execute.CopyOutputs(t.Context(), from, filepath.Join(t.TempDir(), "copied"), execute.OutputBounds{Bytes: 16 << 20, Entries: 1000})
	elapsed := time.Since(began)
	runtime.ReadMemStats(&after)
	require.ErrorIs(t, err, execute.ErrOutputsTooMany)
	require.LessOrEqual(t, len(copied), 1000)
	require.Less(t, elapsed, 10*time.Second, "stopped at the bound, not after the 200 000 files")
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(64<<20), "bounded memory, whatever the directory holds")
}

// A file swapped for a named pipe or a link after the listing is skipped without blocking: the
// open neither follows a link nor waits for a writer, and the open file must prove regular.
func TestAnEntrySwappedSinceTheListingIsSkipped(t *testing.T) {
	t.Parallel()
	from, into := t.TempDir(), t.TempDir()
	require.NoError(t, syscall.Mkfifo(filepath.Join(from, "pipe"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(from, "data"), []byte("a regular file"), 0o600))
	require.NoError(t, os.Symlink("data", filepath.Join(from, "link"))) // a link to a regular file: only O_NOFOLLOW skips it
	done := make(chan error, 2)
	go func() {
		_, err := execute.CopyOutputFile(t.Context(), from, into, "pipe")
		done <- err
	}()
	go func() {
		_, err := execute.CopyOutputFile(t.Context(), from, into, "link")
		done <- err
	}()
	for range 2 {
		select {
		case err := <-done:
			require.NoError(t, err, "skipped")
		case <-time.After(5 * time.Second):
			t.Fatal("the open blocked on a named pipe")
		}
	}
	entries, err := os.ReadDir(into)
	require.NoError(t, err)
	require.Empty(t, entries, "nothing copied")
}

// Outputs the job made unreadable to the agent are the job's doing, a typed error apart from the
// agent's own faults (B123).
func TestUnreadableOutputsAreTheJobsDoing(t *testing.T) {
	t.Parallel()
	if os.Getuid() == 0 {
		t.Skip("root reads any file")
	}
	from := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(from, "closed"), []byte("x"), 0o000))
	_, err := execute.CopyOutputs(t.Context(), from, filepath.Join(t.TempDir(), "copied"), bounds(1<<20))
	require.ErrorIs(t, err, execute.ErrOutputsUnreadable)
}

// The copy ends with its context.
func TestACancelledCopyEnds(t *testing.T) {
	t.Parallel()
	from := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(from, "a"), []byte("a"), 0o600))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := execute.CopyOutputs(ctx, from, filepath.Join(t.TempDir(), "copied"), bounds(1<<20))
	require.ErrorIs(t, err, context.Canceled)
}

// Every sandbox mounts the agent's inputs read-only and its outputs read-write (B123); the inputs
// are placed before the job, as hard links of the agent's files, and both directories go with the
// release.
func TestASandboxHasItsInputsAndOutputs(t *testing.T) {
	t.Parallel()
	data := shortDirectory(t)
	runtime := &fakeRuntime{t: t, cgroups: execute.Cgroups{Root: filepath.Join(data, "cgroup")}, script: greenScript}
	executor, err := execute.New(execute.Options{
		DataDirectory: data, Instance: "instance-1", RunnerBinary: "builder", Runtime: runtime, Cgroups: runtime.cgroups,
		Logs: logsOf(t, data), Checkout: runtime.checkout, Shutdown: t.Context(),
	})
	require.NoError(t, err)
	runtime.executor = func() *execute.Executor { return executor }
	binary := filepath.Join(data, "build", "service.test")
	require.NoError(t, os.MkdirAll(filepath.Dir(binary), 0o750))
	require.NoError(t, os.WriteFile(binary, []byte("a test binary"), 0o700)) //nolint:gosec // G306: an executable, as a test binary is
	result := executor.Execute(t.Context(), execute.Assignment{
		Run: uuid.New(), Fence: 1, Project: uuid.New(), Sandbox: uuid.New(), Image: reference, Command: []string{"./service.test"},
		Timeout: time.Minute, Limits: execute.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64},
		Inputs: []execute.Input{{Name: "service.test", Path: binary}},
	})
	require.Equal(t, model.VerdictGreen, result.Outcome.Verdict, result.Outcome.Summary)

	mounts := map[string]engine.Mount{}
	for _, mount := range runtime.specs[0].Mounts {
		mounts[mount.Target] = mount
	}
	require.True(t, mounts["/opt/builder/inputs"].ReadOnly)
	require.False(t, mounts["/opt/builder/outputs"].ReadOnly)
	require.Equal(t, result.Outputs, mounts["/opt/builder/outputs"].Source)
	placed, err := os.Stat(filepath.Join(mounts["/opt/builder/inputs"].Source, "service.test"))
	require.NoError(t, err)
	original, err := os.Stat(binary)
	require.NoError(t, err)
	require.True(t, os.SameFile(original, placed), "a hard link of the agent's file")
	require.DirExists(t, result.Outputs, "the outputs wait for the caller until the release")

	require.NoError(t, result.Release(t.Context()))
	require.NoDirExists(t, result.Outputs)
	require.NoDirExists(t, mounts["/opt/builder/inputs"].Source)
	require.FileExists(t, binary, "the agent's file stays")
}

// An input whose name is not one clean component is refused before the container is created.
func TestAnInputMustHaveACleanName(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"", "..", "../x", "../workspace/planted", "a/b", ".", "line\nbreak"} {
		data := shortDirectory(t)
		existing := filepath.Join(data, "plan.json") // the source exists: only the name's check refuses it
		require.NoError(t, os.WriteFile(existing, []byte("{}"), 0o600))
		runtime := &fakeRuntime{t: t, cgroups: execute.Cgroups{Root: filepath.Join(data, "cgroup")}, script: greenScript}
		executor, err := execute.New(execute.Options{
			DataDirectory: data, Instance: "instance-1", RunnerBinary: "builder", Runtime: runtime, Cgroups: runtime.cgroups,
			Logs: logsOf(t, data), Checkout: runtime.checkout, Shutdown: t.Context(),
		})
		require.NoError(t, err)
		result := executor.Execute(t.Context(), execute.Assignment{
			Run: uuid.New(), Fence: 1, Project: uuid.New(), Sandbox: uuid.New(), Image: reference, Command: []string{"true"},
			Timeout: time.Minute, Limits: execute.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64},
			Inputs: []execute.Input{{Name: name, Path: existing}},
		})
		require.Equal(t, model.VerdictErrored, result.Outcome.Verdict, "%q", name)
		require.Contains(t, result.Outcome.Summary, "place the job's inputs", "%q", name)
		require.Empty(t, runtime.specs, "%q: no container", name)
		require.NoError(t, result.Release(t.Context()))
	}
}

// Where a hard link is not possible (another file system), an input is copied with its
// permissions, so a test binary stays executable.
func TestAnInputIsCopiedWhereItCannotBeLinked(t *testing.T) {
	t.Parallel()
	source, inputs := filepath.Join(t.TempDir(), "service.test"), t.TempDir()
	require.NoError(t, os.WriteFile(source, []byte("a test binary"), 0o700)) //nolint:gosec // G306: an executable
	require.NoError(t, execute.CopyInput(inputs, execute.Input{Name: "service.test", Path: source}))
	copied, err := os.Stat(filepath.Join(inputs, "service.test"))
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o700), copied.Mode().Perm())
	original, err := os.Stat(source)
	require.NoError(t, err)
	require.False(t, os.SameFile(original, copied), "a copy, not a link")
	content, err := os.ReadFile(filepath.Join(inputs, "service.test")) //nolint:gosec // G304: the test's own directory
	require.NoError(t, err)
	require.Equal(t, "a test binary", string(content))
}
