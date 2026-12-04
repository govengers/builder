//go:build linux

package git_test

import (
	"io"
	"os"
	"os/exec"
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
// to index. The blob is hashed from a stream, never held whole.
func zerosOrigin(t *testing.T, size int64) *origin {
	t.Helper()
	served := newOrigin(t)
	command := exec.CommandContext(t.Context(), "git", "-C", served.directory, "hash-object", "-w", "--stdin")
	command.Stdin = io.LimitReader(zeros{}, size)
	command.Env = append(os.Environ(), "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull)
	blob, err := command.Output()
	require.NoError(t, err)
	tree, err := served.runInput("100644 blob "+strings.TrimSpace(string(blob))+"\tZEROS\n", "mktree")
	require.NoError(t, err, tree)
	served.git("update-ref", "refs/heads/main", served.git("commit-tree", "-m", "zeros", strings.TrimSpace(tree)))
	return served
}

// zeros reads as an endless stream of zero bytes.
type zeros struct{}

func (zeros) Read(buffer []byte) (int, error) {
	clear(buffer)
	return len(buffer), nil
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
}

func TestAPackOverTheCPUOrAddressSpaceLimitIsBounded(t *testing.T) {
	t.Parallel()
	served := zerosOrigin(t, 512<<20)
	for _, test := range []struct {
		limit  model.FetchLimit
		adjust func(limits *model.FetchLimits)
	}{
		{limit: model.LimitCPU, adjust: func(limits *model.FetchLimits) { limits.CPU = time.Second }},
		{limit: model.LimitMemory, adjust: func(limits *model.FetchLimits) { limits.AddressBytes = 256 << 20 }},
	} {
		t.Run(string(test.limit), func(t *testing.T) {
			repositories, project := newLimitedMirror(t)
			fetch := mirrorFetch(project, served.url(), []string{"main"}, nil)
			fetch.Limits = model.NewFetchLimits(1024)
			test.adjust(&fetch.Limits)

			_, err := repositories.FetchMirror(t.Context(), fetch)

			var bounded *model.FetchBoundedError
			require.ErrorAs(t, err, &bounded, "%v", err)
			require.Equal(t, test.limit, bounded.Limit)
		})
	}
}
