//go:build linux

package git_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/process"
)

// newLimitedMirror runs every git process of a step through limit-exec: the test binary stands
// in for the server (TestMain).
func newLimitedMirror(t *testing.T) (*git.Repositories, uuid.UUID) {
	t.Helper()
	repositories, err := git.New(&git.Options{
		Runner: process.Exec{}, Program: "git", DataDirectory: t.TempDir(), MaximumPackBytes: 64 << 20, LimitExecutable: os.Args[0],
	})
	require.NoError(t, err)
	require.NoError(t, repositories.Prepare())
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	return repositories, project
}

// zerosOrigin is an origin whose head holds one blob of size zero bytes: cheap to send, costly
// to index. The blob is hashed from a sparse file and streamed into a pack (core.bigFileThreshold),
// so the test holds none of it in memory (`hash-object --stdin` would read it whole), at the
// fastest compression: the origin's work is the test's cost, the server's is what it measures.
func zerosOrigin(t *testing.T, size int64) *origin {
	t.Helper()
	served := newOrigin(t)
	sparse := filepath.Join(t.TempDir(), "zeros")
	require.NoError(t, os.WriteFile(sparse, nil, 0o600))
	require.NoError(t, os.Truncate(sparse, size))
	command := exec.CommandContext(t.Context(), "git", "-C", served.directory, "-c", "core.bigFileThreshold=1m", "-c", "core.compression=1", "hash-object", "-w", sparse)
	command.Env = append(os.Environ(), "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull)
	blob, err := command.Output()
	require.NoError(t, err)
	tree, err := served.runInput("100644 blob "+strings.TrimSpace(string(blob))+"\tZEROS\n", "mktree")
	require.NoError(t, err, tree)
	served.git("update-ref", "refs/heads/main", served.git("commit-tree", "-m", "zeros", strings.TrimSpace(tree)))
	return served
}

func TestAStepWithinItsLimitsFetchesThroughLimitExec(t *testing.T) {
	t.Parallel()
	served := newOrigin(t)
	head := served.commitFile("README", "first\n")
	repositories, project := newLimitedMirror(t)

	fetched, err := repositories.FetchMirror(t.Context(), mirrorFetch(project, served.url(), []string{"main"}, nil))

	require.NoError(t, err)
	require.Equal(t, map[string]string{"main": head}, fetched.Heads)
}

func TestAPackOverTheFileLimitIsBounded(t *testing.T) {
	t.Parallel()
	served := newOrigin(t)
	served.commitFile("BIG", randomText(t, 512<<10))
	repositories, project := newLimitedMirror(t)
	fetch := mirrorFetch(project, served.url(), []string{"main"}, nil)
	fetch.Limits = model.NewFetchLimits(64)
	fetch.Limits.PackBytes = 64 << 10

	_, err := repositories.FetchMirror(t.Context(), fetch)

	var bounded *model.FetchBoundedError
	require.ErrorAs(t, err, &bounded, "%v", err)
	require.Equal(t, model.LimitFile, bounded.Limit)

	gone := mirrorFetch(project, served.url(), []string{"gone"}, nil)
	gone.Limits = fetch.Limits
	_, err = repositories.FetchMirror(t.Context(), gone)
	require.ErrorIs(t, err, model.ErrOriginRefGone, "another failure under the same limit is not the limit's")
}

// cpuLimit is a CPU limit no git process of a small fetch comes near, which indexing the zeros of
// TestAPackOverTheCPULimitIsBounded passes by more than twice (about 2.2 s of index-pack's CPU).
const cpuLimit = time.Second

func TestAPackOverTheCPULimitIsBounded(t *testing.T) {
	t.Parallel()
	served := zerosOrigin(t, 1<<30)
	repositories, project := newLimitedMirror(t)
	fetch := mirrorFetch(project, served.url(), []string{"main"}, nil)
	fetch.Limits = model.NewFetchLimits(1024)
	fetch.Limits.CPU = cpuLimit

	began := time.Now()
	_, err := repositories.FetchMirror(t.Context(), fetch)
	t.Logf("after %s: %v", time.Since(began).Round(time.Millisecond), err)

	var bounded *model.FetchBoundedError
	require.ErrorAs(t, err, &bounded, "%v", err)
	require.Equal(t, model.LimitCPU, bounded.Limit)

	gone := mirrorFetch(project, served.url(), []string{"gone"}, nil)
	gone.Limits = fetch.Limits
	_, err = repositories.FetchMirror(t.Context(), gone)
	require.ErrorIs(t, err, model.ErrOriginRefGone, "another failure under the same limit is not the limit's")
}

func TestAPackOverTheAddressSpaceLimitIsBounded(t *testing.T) {
	t.Parallel()
	served := zerosOrigin(t, 512<<20) // at index-pack's core.bigFileThreshold: inflated in memory
	repositories, project := newLimitedMirror(t)
	fetch := mirrorFetch(project, served.url(), []string{"main"}, nil)
	fetch.Limits = model.NewFetchLimits(1024)
	fetch.Limits.AddressBytes = 256 << 20

	_, err := repositories.FetchMirror(t.Context(), fetch)

	var bounded *model.FetchBoundedError
	require.ErrorAs(t, err, &bounded, "%v", err)
	require.Equal(t, model.LimitMemory, bounded.Limit)
}

func TestTheMirrorCheckProvesThePathThroughLimitExec(t *testing.T) {
	t.Parallel()
	if err := newRepositories(t).CheckMirrorPrerequisite(t.Context()); err != nil {
		t.Skipf("this host's git cannot mirror: %v", err)
	}
	repositories, _ := newLimitedMirror(t)
	require.NoError(t, repositories.CheckMirrorPrerequisite(t.Context()), "limit-exec, sh and its ulimit -v work")
}
