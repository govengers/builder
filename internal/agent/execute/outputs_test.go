package execute_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"runtime/metrics"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/containers"
	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/model"
)

func digestOf(data string) string {
	sum := sha256.Sum256([]byte(data))
	return hex.EncodeToString(sum[:])
}

// The outputs' bounds of shape (B123), pinned here as B123 states them.
const (
	outputsDepth     = 16
	outputsPathBytes = 1024
)

// summaryOf is an output's size and digest for content.
func summaryOf(content string) string { return strconv.Itoa(len(content)) + " " + digestOf(content) }

// summaries are the copied outputs by name.
func summaries(copied []execute.Output) map[string]string {
	answer := make(map[string]string, len(copied))
	for _, output := range copied {
		answer[output.Name()] = strconv.FormatInt(output.Size, 10) + " " + hex.EncodeToString(output.SHA256[:])
	}
	return answer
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
	require.Equal(t, map[string]string{
		"service.test": summaryOf("binary"),
		"pkg/sub/log":  summaryOf("testlog"),
	}, summaries(copied))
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
func TestManyEntriesStopTheCopyInBoundedMemory(t *testing.T) { //nolint:paralleltest // measures the allocations
	from := t.TempDir()
	for index := range 20_000 {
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
	// A loaded sandbox copied the 1 000 files in 17 s; all 20 000 would take minutes there.
	require.Less(t, elapsed, time.Minute, "stopped at the bound, not after the 20 000 files")
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(4<<20), "a batch at a time and one buffer, whatever the directory holds")
}

// Every listed entry counts against the bound, a directory or a skipped one as much as a file:
// a directory of links and pipes, or of empty directories, stops the copy at the bound (B123).
func TestSkippedEntriesAndDirectoriesCount(t *testing.T) {
	t.Parallel()
	links := t.TempDir()
	for index := range 1000 {
		require.NoError(t, os.Symlink("nowhere", filepath.Join(links, "l"+strconv.Itoa(index))))
		require.NoError(t, syscall.Mkfifo(filepath.Join(links, "p"+strconv.Itoa(index)), 0o600))
	}
	directories := t.TempDir()
	for index := range 2000 {
		require.NoError(t, os.Mkdir(filepath.Join(directories, "d"+strconv.Itoa(index)), 0o750))
	}
	for name, from := range map[string]string{"links and pipes": links, "directories": directories} {
		copied, err := execute.CopyOutputs(t.Context(), from, filepath.Join(t.TempDir(), "copied"), execute.OutputBounds{Bytes: 1 << 20, Entries: 1000})
		require.ErrorIs(t, err, execute.ErrOutputsTooMany, name)
		require.Empty(t, copied, name)
	}
}

// mkdirChain makes depth nested directories named name below root through an os.Root, which
// never hands the kernel a path longer than one component: the job's program can nest as deep.
// It answers the chain's path.
func mkdirChain(t *testing.T, root string, name string, depth int) string {
	t.Helper()
	parts := make([]string, depth)
	for index := range parts {
		parts[index] = name
	}
	chain := strings.Join(parts, "/")
	opened, err := os.OpenRoot(root)
	require.NoError(t, err)
	defer func() { _ = opened.Close() }()
	require.NoError(t, opened.MkdirAll(chain, 0o750))
	return chain
}

// writeBelow writes a file at a path below root through an os.Root.
func writeBelow(t *testing.T, root, name, content string) {
	t.Helper()
	opened, err := os.OpenRoot(root)
	require.NoError(t, err)
	defer func() { _ = opened.Close() }()
	require.NoError(t, opened.WriteFile(name, []byte(content), 0o600))
}

// An entry may lie at most 16 directories deep: a file at depth 16 is copied, one at depth 17 stops
// the copy with its own error (B123).
func TestTheOutputsDepthIsBounded(t *testing.T) {
	t.Parallel()
	from := t.TempDir()
	chain := mkdirChain(t, from, "d", outputsDepth-1)
	writeBelow(t, from, chain+"/file", "deepest")
	copied, err := execute.CopyOutputs(t.Context(), from, filepath.Join(t.TempDir(), "copied"), bounds(1<<20))
	require.NoError(t, err)
	require.Equal(t, map[string]string{chain + "/file": summaryOf("deepest")}, summaries(copied))

	mkdirChain(t, from, "d", outputsDepth+1) // an empty directory at depth 16 is still copied, one at 17 is not
	_, err = execute.CopyOutputs(t.Context(), from, filepath.Join(t.TempDir(), "copied"), bounds(1<<20))
	require.ErrorIs(t, err, execute.ErrOutputsTooDeep)
}

// An entry's path below the outputs may be at most 1 024 bytes long: past it the copy stops with its
// own error (B123).
func TestTheOutputsPathLengthIsBounded(t *testing.T) {
	t.Parallel()
	from := t.TempDir()
	long := strings.Repeat("n", 250)
	chain := mkdirChain(t, from, long, 4) // 4 × 250 + 3 slashes: 1 003 bytes
	last := strings.Repeat("f", outputsPathBytes-len(chain)-1)
	writeBelow(t, from, chain+"/"+last, "longest")
	copied, err := execute.CopyOutputs(t.Context(), from, filepath.Join(t.TempDir(), "copied"), bounds(1<<20))
	require.NoError(t, err)
	require.Equal(t, map[string]string{chain + "/" + last: summaryOf("longest")}, summaries(copied))

	writeBelow(t, from, chain+"/"+last+"x", "one byte past")
	_, err = execute.CopyOutputs(t.Context(), from, filepath.Join(t.TempDir(), "copied"), bounds(1<<20))
	require.ErrorIs(t, err, execute.ErrOutputsPathTooLong)
}

// A chain far deeper than the bound stops the copy at once: no time quadratic in a depth the job
// chose (B123).
func TestADeepChainStopsTheCopyAtOnce(t *testing.T) {
	t.Parallel()
	from := t.TempDir()
	mkdirChain(t, from, "d", 2000)
	began := time.Now()
	_, err := execute.CopyOutputs(t.Context(), from, filepath.Join(t.TempDir(), "copied"), execute.OutputBounds{Bytes: 1 << 20, Entries: 10_000})
	require.ErrorIs(t, err, execute.ErrOutputsTooDeep)
	require.Less(t, time.Since(began), time.Second)
}

// What a copy keeps grows with its entries' names, never with their depth or the length of their
// paths: entries at the bounds of depth and path length keep about 320 bytes each once the copy
// returned, the copied list included. At that rate the build's 10 000 entries stay below a peak
// heap of 64 MiB with the garbage the collector lets grow beside it, which the test of the build tag
// outputsheap measures (B123).
func TestTheCopyKeepsLittlePerEntry(t *testing.T) { //nolint:paralleltest // measures the heap
	const entries = 2000
	_, kept := measureCopyHeap(t, entries)
	t.Logf("kept %d bytes per entry", kept/entries)
	require.Less(t, kept, uint64(entries*400), "kept %d bytes per entry", kept/entries)
}

// measureCopyHeap copies entries files of long names below a prefix 15 directories deep whose path
// is nearly as long as the bound allows, and answers the heap's peak during the copy and what it
// keeps after it, the copied list included, both above the heap before it.
func measureCopyHeap(t *testing.T, entries int) (peak, kept uint64) {
	t.Helper()
	from := t.TempDir()
	prefix := mkdirChain(t, from, strings.Repeat("p", 52), outputsDepth-1) // 15 × 53 - 1: 794 bytes
	opened, err := os.OpenRoot(filepath.Join(from, prefix))
	require.NoError(t, err)
	name := strings.Repeat("f", outputsPathBytes-len(prefix)-1-8) // 8 digits: a path of exactly the bound
	for index := range entries - outputsDepth + 1 {
		file, err := opened.Create(name + strconv.Itoa(10_000_000+index))
		require.NoError(t, err)
		require.NoError(t, file.Close())
	}
	require.NoError(t, opened.Close())

	runtime.GC()
	baseline := heapObjects()
	peak = baseline
	sampled, stop := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(sampled)
		for {
			peak = max(peak, heapObjects())
			select {
			case <-stop:
				return
			case <-time.After(time.Millisecond):
			}
		}
	}()
	copied, err := execute.CopyOutputs(t.Context(), from, filepath.Join(t.TempDir(), "copied"), execute.OutputBounds{Bytes: 1 << 20, Entries: entries})
	close(stop)
	<-sampled
	require.NoError(t, err)
	require.Len(t, copied, entries-outputsDepth+1)
	runtime.GC()
	kept = heapObjects() - baseline
	runtime.KeepAlive(copied)
	return peak - baseline, kept
}

// heapObjects is the heap's bytes in objects, live or not yet swept.
func heapObjects() uint64 {
	sample := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
	metrics.Read(sample)
	return sample[0].Value.Uint64()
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

	closed := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(closed, "directory"), 0o000))
	_, err = execute.CopyOutputs(t.Context(), closed, filepath.Join(t.TempDir(), "copied"), bounds(1<<20))
	require.ErrorIs(t, err, execute.ErrOutputsUnreadable, "a directory the job closed")
}

// A directory swapped for a pipe since the listing fails as the job's doing, without blocking.
func TestADirectorySwappedForAPipeIsTheJobsDoing(t *testing.T) {
	t.Parallel()
	from := t.TempDir()
	require.NoError(t, syscall.Mkfifo(filepath.Join(from, "directory"), 0o600))
	done := make(chan error, 1)
	go func() { done <- execute.CopyOutputDirectory(t.Context(), from, t.TempDir(), "directory") }()
	select {
	case err := <-done:
		require.ErrorIs(t, err, execute.ErrOutputsUnreadable)
	case <-time.After(5 * time.Second):
		t.Fatal("the open blocked on a named pipe")
	}
}

// The agent's own faults while it reads (its descriptors, its memory, its disk) stay the agent's,
// on a file's open as on a directory's; only causes a job can make are the job's doing (B123).
func TestTheAgentsFaultsAreNeverTheJobs(t *testing.T) {
	t.Parallel()
	from := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(from, "directory"), 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(from, "directory", "file"), []byte("x"), 0o600))
	for _, fails := range []string{"directory", "directory/file"} {
		_, err := execute.CopyOutputsFailing(t.Context(), from, filepath.Join(t.TempDir(), "copied"),
			func(name string) bool { return name == fails }, syscall.EMFILE)
		require.ErrorIs(t, err, syscall.EMFILE, fails)
		require.NotErrorIs(t, err, execute.ErrOutputsUnreadable, "%s: out of descriptors is the agent's", fails)
	}
	_, err := execute.CopyOutputsFailing(t.Context(), from, filepath.Join(t.TempDir(), "copied"),
		func(name string) bool { return name == "directory/file" }, syscall.ENOENT)
	require.ErrorIs(t, err, execute.ErrOutputsUnreadable, "removed since the listing")
}

// The split of a failure by its cause: the job's causes on the source, the agent's own, and a full
// disk under the target, which is the agent's with its own error (B123).
func TestFailuresAreSplitByTheirCause(t *testing.T) {
	t.Parallel()
	for _, cause := range []error{syscall.EACCES, syscall.ELOOP, syscall.ENOENT, syscall.ENOTDIR, syscall.ENAMETOOLONG, syscall.ENXIO} {
		require.ErrorIs(t, execute.JobFault(&os.PathError{Op: "openat", Path: "x", Err: cause}), execute.ErrOutputsUnreadable, cause.Error())
	}
	root, err := os.OpenRoot(t.TempDir())
	require.NoError(t, err)
	defer func() { _ = root.Close() }()
	_, escaped := root.Open("../outside")
	require.Error(t, escaped)
	require.ErrorIs(t, execute.JobFault(escaped), execute.ErrOutputsUnreadable, "a link swapped in to outside")
	for _, cause := range []error{syscall.EMFILE, syscall.ENFILE, syscall.ENOMEM, syscall.EIO, syscall.EPERM} { // EPERM: the host's, never a job's
		require.NotErrorIs(t, execute.JobFault(&os.PathError{Op: "openat", Path: "x", Err: cause}), execute.ErrOutputsUnreadable, cause.Error())
	}
	require.ErrorIs(t, execute.DiskFull(&os.PathError{Op: "write", Path: "x", Err: syscall.ENOSPC}), execute.ErrAgentDiskFull)
	require.NotErrorIs(t, execute.DiskFull(&os.PathError{Op: "write", Path: "x", Err: syscall.EIO}), execute.ErrAgentDiskFull)
}

// Any execute bit of the source keeps the copy executable: the group's or others' as the owner's.
func TestAnyExecuteBitKeepsTheCopyExecutable(t *testing.T) {
	t.Parallel()
	from, into := t.TempDir(), filepath.Join(t.TempDir(), "copied")
	for name, mode := range map[string]os.FileMode{"group": 0o610, "others": 0o601} {
		require.NoError(t, os.WriteFile(filepath.Join(from, name), []byte("x"), 0o600))
		require.NoError(t, os.Chmod(filepath.Join(from, name), mode))
	}
	_, err := execute.CopyOutputs(t.Context(), from, into, bounds(1<<20))
	require.NoError(t, err)
	for _, name := range []string{"group", "others"} {
		information, err := os.Stat(filepath.Join(into, name))
		require.NoError(t, err)
		require.Equal(t, os.FileMode(0o550), information.Mode().Perm(), name)
	}
}

// Negative bounds are refused.
func TestNegativeBoundsAreRefused(t *testing.T) {
	t.Parallel()
	for _, refused := range []execute.OutputBounds{{Bytes: -1, Entries: 1}, {Bytes: 1, Entries: -1}} {
		_, err := execute.CopyOutputs(t.Context(), t.TempDir(), filepath.Join(t.TempDir(), "copied"), refused)
		require.ErrorContains(t, err, "negative bounds")
	}
}

// The copy ends with its context.
func TestACancelledCopyEnds(t *testing.T) {
	t.Parallel()
	from := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(from, "empty"), 0o750)) // no file: only the listing's check ends it
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := execute.CopyOutputs(ctx, from, filepath.Join(t.TempDir(), "copied"), bounds(1<<20))
	require.ErrorIs(t, err, context.Canceled, "between batches")

	require.NoError(t, os.WriteFile(filepath.Join(from, "a"), []byte("a"), 0o600))
	_, err = execute.CopyOutputFile(ctx, from, t.TempDir(), "a")
	require.ErrorIs(t, err, context.Canceled, "within a file")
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
		ID: uuid.New(), Fence: 1, Project: uuid.New(), Sandbox: uuid.New(), Image: reference, Command: []string{"./service.test"},
		Timeout: time.Minute, Limits: execute.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64},
		Inputs: []execute.Input{{Name: "service.test", Path: binary}},
	})
	require.Equal(t, model.VerdictGreen, result.Outcome.Verdict, result.Outcome.Summary)

	mounts := map[string]containers.Mount{}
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

// An input whose name is not a clean relative path is refused before the job is sent.
func TestAnInputMustHaveACleanName(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"", "..", "../x", "../workspace/planted", "a/../b", "a//b", "a/", "/a", "a/line\nbreak", ".", "line\nbreak"} {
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
			ID: uuid.New(), Fence: 1, Project: uuid.New(), Sandbox: uuid.New(), Image: reference, Command: []string{"true"},
			Timeout: time.Minute, Limits: execute.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64},
			Inputs: []execute.Input{{Name: name, Path: existing}},
		})
		require.Equal(t, model.VerdictErrored, result.Outcome.Verdict, "%q", name)
		require.Contains(t, result.Outcome.Summary, "place the job's inputs", "%q", name)
		require.NoError(t, result.Release(t.Context()))
		require.Zero(t, result.Outcome.ExitCode, "%q: no command ran", name)
		require.Len(t, runtime.removed, len(runtime.specs), "%q: no container stays", name)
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

// A full disk under any step of the copy (making into, a directory, a file, writing one) is the
// agent's, with its own error, never the job's (B123).
func TestAFullDiskAtEveryStepIsTheAgents(t *testing.T) {
	t.Parallel()
	from := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(from, "directory"), 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(from, "file"), []byte("x"), 0o600))
	for _, step := range []string{"into", "mkdir", "create", "write"} {
		err := execute.CopyOutputsFaulted(t.Context(), from, filepath.Join(t.TempDir(), "copied"), step, syscall.ENOSPC)
		require.ErrorIs(t, err, execute.ErrAgentDiskFull, step)
		require.NotErrorIs(t, err, execute.ErrOutputsUnreadable, step)
	}
}
