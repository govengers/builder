package git_test

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/git"
)

func TestRunAnswersStandardOutput(t *testing.T) {
	output, err := git.Run(t.Context(), git.Invocation{Directory: t.TempDir(), Arguments: []string{"--version"}})

	require.NoError(t, err)
	require.Contains(t, string(output), "git version")
}

func TestRunAnswersAnExitError(t *testing.T) {
	_, err := git.Run(t.Context(), git.Invocation{
		Directory:   t.TempDir(),
		Arguments:   []string{"rev-parse", "--show-toplevel"},
		Environment: []string{"GIT_CEILING_DIRECTORIES=/", "GIT_CONFIG_NOSYSTEM=1"},
	})

	var exitError *git.ExitError
	require.ErrorAs(t, err, &exitError)
	require.Equal(t, 128, exitError.ExitCode)
	require.Contains(t, exitError.Stderr, "not a git repository")
	require.Contains(t, err.Error(), "git rev-parse --show-toplevel: exit status 128")
}

func TestWithoutRepositoryOverrides(t *testing.T) {
	environment := []string{"PATH=/bin", "GIT_DIR=/elsewhere", "GIT_INDEX_FILE=/index", "GIT_SSL_CAINFO=/ca.pem", "GIT_WORK_TREE=/tree", "HOME=/home"}

	require.Equal(t, []string{"PATH=/bin", "GIT_SSL_CAINFO=/ca.pem", "HOME=/home"}, git.WithoutRepositoryOverrides(environment))
}

func TestRunKillsGitAndItsHelpersWhenTheContextEnds(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("process groups are a unix feature")
	}
	shims := t.TempDir()
	// A git whose helper ignores SIGTERM and keeps standard error open, as a hung remote helper does.
	script := "#!/bin/sh\n(trap '' TERM INT; exec sleep 30) &\nexec sleep 30\n"
	require.NoError(t, os.WriteFile(filepath.Join(shims, "git"), []byte(script), 0o700)) //nolint:gosec // G306: the shim must be executable
	t.Setenv("PATH", shims+string(os.PathListSeparator)+os.Getenv("PATH"))
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	started := time.Now()

	_, err := git.Run(ctx, git.Invocation{Directory: t.TempDir(), Arguments: []string{"push"}})

	require.Error(t, err)
	require.Less(t, time.Since(started), 3*time.Second, "the helper died with git, Run did not wait for its output")
}

func TestRunFailsOnOutputOverItsBound(t *testing.T) {
	_, err := git.Run(t.Context(), git.Invocation{
		Directory:          t.TempDir(),
		Arguments:          []string{"--help"},
		Environment:        []string{"GIT_CONFIG_NOSYSTEM=1", "GIT_PAGER=cat", "PAGER=cat", "PATH=" + os.Getenv("PATH")},
		MaximumOutputBytes: 16,
	})

	require.ErrorContains(t, err, "more than 16 bytes of output")
}

func TestRunKillsGitAtTheOutputBound(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("the shim is a shell script")
	}
	shims := t.TempDir()
	// A git whose helper floods standard error and would run for half a minute.
	script := "#!/bin/sh\nwhile :; do echo flood >&2; done &\nexec sleep 30\n"
	require.NoError(t, os.WriteFile(filepath.Join(shims, "git"), []byte(script), 0o700)) //nolint:gosec // G306: the shim must be executable
	t.Setenv("PATH", shims+string(os.PathListSeparator)+os.Getenv("PATH"))
	started := time.Now()

	_, err := git.Run(t.Context(), git.Invocation{Directory: t.TempDir(), Arguments: []string{"remote-https"}, MaximumOutputBytes: 1024})

	require.ErrorContains(t, err, "more than 1024 bytes of output")
	require.Less(t, time.Since(started), 3*time.Second, "killed at the bound, not run to its end")
}
