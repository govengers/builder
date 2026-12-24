package execute_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/execute"
)

// The boot numbers of two starts of a host.
const (
	thisBoot    = "11111111-2222-4333-8444-555555555555"
	earlierBoot = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
	// unreadable stands for a mark that cannot be read.
	unreadable = "unreadable"
)

// cachesHost is a data directory with a cached file, on a host of the boot number thisBoot.
type cachesHost struct {
	data string
	// sync is the host's syncfs, asked once per file system the caches lie on.
	sync func(*os.File) error
	boot func() (string, error)
}

func newCachesHost(t *testing.T) *cachesHost {
	t.Helper()
	host := &cachesHost{
		data: t.TempDir(), sync: func(*os.File) error { return nil },
		boot: func() (string, error) { return thisBoot, nil },
	}
	require.NoError(t, os.MkdirAll(filepath.Dir(host.cached()), 0o750))
	require.NoError(t, os.WriteFile(host.cached(), []byte("module"), 0o600))
	return host
}

// cached is a file of a project's module cache.
func (h *cachesHost) cached() string {
	return filepath.Join(h.data, "cache", "project", "go-mod", "module.go")
}

func (h *cachesHost) mark() string { return filepath.Join(h.data, "agent", "caches-used") }

func (h *cachesHost) write(t *testing.T, mark string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Dir(h.mark()), 0o750))
	require.NoError(t, os.WriteFile(h.mark(), []byte(mark), 0o600))
}

func (h *cachesHost) requireMark(t *testing.T, mark string) {
	t.Helper()
	content, err := os.ReadFile(h.mark())
	require.NoError(t, err)
	require.Equal(t, mark, string(content))
}

// agent is a new process of the agent on the host.
func (h *cachesHost) agent(t *testing.T) *execute.Executor {
	t.Helper()
	runtime := &fakeRuntime{}
	executor, err := execute.New(execute.WithHost(execute.Options{
		DataDirectory: h.data, Shutdown: context.Background(), Logs: logsOf(t, h.data), Instance: "instance-1", RunnerBinary: "builder",
		Runtime: runtime, Cgroups: runtime.cgroups,
		Checkout: func(context.Context, execute.Assignment, string) error { return nil },
	}, h.boot, h.sync))
	require.NoError(t, err)
	return executor
}

// The mark decides, and every doubt removes (B177). The last two cases are a pod's: its data lies
// on a volume claim and the boot number is the node's, so a pod that restarts or moves on its node
// finds the same number, and a node that crashed has a new one.
func TestTheCachesAreKeptOnlyWhenTheMarkSaysSo(t *testing.T) {
	t.Parallel()
	for name, testCase := range map[string]struct {
		mark, reason string
		kept         bool
	}{
		"the same boot":                  {mark: thisBoot + " in use\n", kept: true, reason: "the host has not started again"},
		"saved before this boot":         {mark: earlierBoot + " saved\n", kept: true, reason: "saved at the last stop"},
		"written by hand":                {mark: thisBoot + " saved\n", kept: true, reason: "saved at the last stop"},
		"in use before this boot":        {mark: earlierBoot + " in use\n", reason: "the host started again without a clean stop"},
		"no mark":                        {reason: "no mark"},
		"empty":                          {mark: "\n", reason: "malformed mark"},
		"half a mark":                    {mark: earlierBoot + " sav", reason: "malformed mark"},
		"a whole word without its line":  {mark: earlierBoot + " saved", reason: "malformed mark"},
		"no boot number in it":           {mark: "boot saved\n", reason: "malformed mark"},
		"an unknown word":                {mark: thisBoot + " clean\n", reason: "malformed mark"},
		"a second line":                  {mark: thisBoot + " saved\nin use\n", reason: "malformed mark"},
		"a mark that cannot be read":     {mark: unreadable, reason: "unreadable mark"},
		"a pod restarted on its node":    {mark: thisBoot + " in use\n", kept: true, reason: "the host has not started again"},
		"a pod whose node crashed since": {mark: earlierBoot + " in use\n", reason: "the host started again without a clean stop"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			host := newCachesHost(t)
			switch testCase.mark {
			case "":
			case unreadable: // a link to itself, which no user reads, root neither
				require.NoError(t, os.MkdirAll(filepath.Dir(host.mark()), 0o750))
				require.NoError(t, os.Symlink(host.mark(), host.mark()))
			default:
				host.write(t, testCase.mark)
			}
			executor := host.agent(t)

			start, err := executor.UseCaches(t.Context())

			require.NoError(t, err)
			require.Equal(t, testCase.kept, start.Kept)
			require.Contains(t, start.Reason, testCase.reason)
			host.requireMark(t, thisBoot+" in use\n")
			if testCase.kept {
				require.Zero(t, start.Removed)
				require.FileExists(t, host.cached())
				return
			}
			require.Equal(t, 1, start.Removed)
			require.NoDirExists(t, filepath.Join(host.data, "cache", "project"), "gone before a slot is offered")
			require.NoError(t, executor.RemoveLeftCaches(t.Context()))
			entries, err := os.ReadDir(filepath.Join(host.data, "cache"))
			require.NoError(t, err)
			require.Empty(t, entries)
		})
	}
}

// A host that tells no boot number keeps nothing and leaves no mark.
func TestWithoutABootNumberTheCachesGo(t *testing.T) {
	t.Parallel()
	host := newCachesHost(t)
	host.write(t, thisBoot+" saved\n")
	host.boot = func() (string, error) { return "", errors.New("no such file") }
	executor := host.agent(t)

	start, err := executor.UseCaches(t.Context())

	require.NoError(t, err)
	require.False(t, start.Kept)
	require.NoFileExists(t, host.cached())
	require.NoFileExists(t, host.mark())
	require.ErrorContains(t, executor.SaveCaches(t.Context()), "not marked in use")
}

// A write-out that fails leaves no mark, so that the next start empties the caches, although the
// host has not started again: the kernel says the failure once, and a later stop would mark the
// caches saved. One error among the file systems is enough.
func TestAWriteOutThatFailsRemovesTheMark(t *testing.T) {
	t.Parallel()
	for name, failing := range map[string]int{"of the data directory": 1, "of the caches": 2} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			host := newCachesHost(t)
			asked := 0
			host.sync = func(*os.File) error {
				if asked++; asked == failing {
					return errors.New("input/output error")
				}
				return nil
			}
			executor := host.agent(t)
			_, err := executor.UseCaches(t.Context())
			require.NoError(t, err)

			require.ErrorContains(t, executor.SaveCaches(t.Context()), "input/output error")

			require.NoFileExists(t, host.mark())
			start, err := host.agent(t).UseCaches(t.Context())
			require.NoError(t, err)
			require.False(t, start.Kept)
			require.NoFileExists(t, host.cached())
		})
	}
}

// A write-out past the caller's time marks nothing saved; the mark goes should it fail later.
func TestAWriteOutPastItsTimeLeavesTheCachesInUse(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	host := newCachesHost(t)
	host.sync = func(*os.File) error {
		<-release
		return errors.New("input/output error")
	}
	executor := host.agent(t)
	_, err := executor.UseCaches(t.Context())
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	require.ErrorIs(t, executor.SaveCaches(ctx), context.Canceled)

	host.requireMark(t, thisBoot+" in use\n")
	close(release)
	require.Eventually(t, func() bool {
		_, err := os.Lstat(host.mark())
		return errors.Is(err, os.ErrNotExist)
	}, 10*time.Second, time.Millisecond)
}

// While a sandbox is left, it may write on: nothing is synced and nothing marked.
func TestNoCachesAreSavedWhileASandboxIsLeft(t *testing.T) {
	t.Parallel()
	host := newCachesHost(t)
	host.sync = func(*os.File) error {
		t.Error("synced")
		return nil
	}
	executor := host.agent(t)
	_, err := executor.UseCaches(t.Context())
	require.NoError(t, err)
	execute.HoldSandbox(executor)

	require.ErrorContains(t, executor.SaveCaches(t.Context()), "1 sandboxes are left")

	host.requireMark(t, thisBoot+" in use\n")
}

// The write-out goes by handles opened before any sandbox wrote, which answer a write-back that
// failed since: whatever lies at the path by then is not what the sandboxes wrote to.
func TestTheWriteOutGoesByTheHandlesOfTheStart(t *testing.T) {
	t.Parallel()
	host := newCachesHost(t)
	caches := filepath.Join(host.data, "cache")
	var synced []os.FileInfo
	host.sync = func(directory *os.File) error {
		information, err := directory.Stat()
		synced = append(synced, information)
		return err
	}
	executor := host.agent(t)
	_, err := executor.UseCaches(t.Context())
	require.NoError(t, err)
	atStart, err := os.Stat(caches)
	require.NoError(t, err)
	require.NoError(t, os.Rename(caches, caches+".moved"))
	require.NoError(t, os.Mkdir(caches, 0o750))

	require.NoError(t, executor.SaveCaches(t.Context()))

	require.Len(t, synced, 2)
	require.True(t, os.SameFile(atStart, synced[1]))
}

func TestASaveMarksTheCachesSaved(t *testing.T) {
	t.Parallel()
	host := newCachesHost(t)
	var synced []string
	host.sync = func(directory *os.File) error {
		synced = append(synced, directory.Name())
		return nil
	}
	executor := host.agent(t)
	_, err := executor.UseCaches(t.Context())
	require.NoError(t, err)

	require.NoError(t, executor.SaveCaches(t.Context()))

	host.requireMark(t, thisBoot+" saved\n")
	require.Equal(t, []string{filepath.Join(host.data, "agent"), filepath.Join(host.data, "cache")}, synced,
		"the caches may lie on a file system of their own; the data directory itself is mounted by no container")
}

// The mark and the removal are on the drive before UseCaches answers, and an agent that ends
// between the two removes again. It does not run beside others: the sync of a directory is the
// package's seam.
func TestTheCachesAreMarkedDurably(t *testing.T) {
	host := newCachesHost(t)
	original := *execute.SyncDirectory
	t.Cleanup(func() { *execute.SyncDirectory = original })
	var synced []string
	broken := filepath.Join(host.data, "agent")
	*execute.SyncDirectory = func(directory string) error {
		synced = append(synced, directory)
		if directory == broken {
			return errors.New("input/output error")
		}
		return original(directory)
	}

	_, err := host.agent(t).UseCaches(t.Context())

	require.ErrorContains(t, err, "input/output error", "no sandbox without the mark on the drive")
	require.Equal(t, []string{filepath.Join(host.data, "cache"), broken}, synced[:2], "the removal before the mark")

	broken = ""
	host.write(t, earlierBoot+" in use\n") // as if the mark never reached the drive
	require.NoError(t, os.MkdirAll(filepath.Dir(host.cached()), 0o750))
	start, err := host.agent(t).UseCaches(t.Context())
	require.NoError(t, err)
	require.False(t, start.Kept)
	require.NoFileExists(t, host.cached())
}

// A mark that cannot be written, as on a full disk, removes every cache at once, kept ones too,
// and writes it again: no cleanup runs before the start is done. It does not run beside others:
// the sync of a directory is the package's seam.
func TestAMarkThatCannotBeWrittenFreesTheCachesFirst(t *testing.T) {
	host := newCachesHost(t)
	host.write(t, thisBoot+" in use\n")
	original := *execute.SyncDirectory
	t.Cleanup(func() { *execute.SyncDirectory = original })
	aside := filepath.Join(host.data, "cache", ".removing-earlier")
	require.NoError(t, os.MkdirAll(aside, 0o750))
	*execute.SyncDirectory = func(directory string) error {
		if _, err := os.Stat(host.cached()); err == nil && directory == filepath.Join(host.data, "agent") {
			return errors.New("no space left on device")
		}
		return original(directory)
	}

	start, err := host.agent(t).UseCaches(t.Context())

	require.NoError(t, err)
	require.False(t, start.Kept)
	require.Contains(t, start.Reason, "no space left on device")
	require.ErrorContains(t, start.Unwritten, "no space left on device")
	entries, err := os.ReadDir(filepath.Join(host.data, "cache"))
	require.NoError(t, err)
	require.Empty(t, entries, "removed before the mark, not later")
	host.requireMark(t, thisBoot+" in use\n")
}

// An entry that cannot be removed does not end the start: the others may have freed the space, and
// the write of the mark decides. It does not run beside others: the sync of a directory is the
// package's seam.
func TestAnEntryThatCannotBeRemovedLeavesTheMarkToDecide(t *testing.T) {
	host := newCachesHost(t)
	original := *execute.SyncDirectory
	t.Cleanup(func() { *execute.SyncDirectory = original })
	stuck := filepath.Join(host.data, "cache", ".removing-stuck")
	require.NoError(t, os.MkdirAll(stuck, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(stuck, "file"), nil, 0o600))
	failed := false
	*execute.SyncDirectory = func(directory string) error {
		if !failed && directory == filepath.Join(host.data, "agent") {
			failed = true
			// the removal that follows cannot take this entry: its parent gives nothing up
			require.NoError(t, os.Chmod(filepath.Join(host.data, "cache"), 0o500)) //nolint:gosec // G302: the test's directory
			return errors.New("no space left on device")
		}
		return original(directory)
	}
	t.Cleanup(func() { _ = os.Chmod(filepath.Join(host.data, "cache"), 0o750) }) //nolint:gosec // G302: the test's directory

	start, err := host.agent(t).UseCaches(t.Context())

	require.NoError(t, err)
	require.ErrorContains(t, start.Unwritten, "permission denied")
	require.DirExists(t, stuck)
	host.requireMark(t, thisBoot+" in use\n")
}
