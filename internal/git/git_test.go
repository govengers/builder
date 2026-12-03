package git_test

import (
	"bytes"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/git"
)

// fakeGitVariable makes this test binary act as a git that floods its standard output, so the
// overflow kill is tested the same way on every system.
const fakeGitVariable = "BUILDER_TEST_FAKE_GIT"

func TestMain(m *testing.M) {
	if os.Getenv(fakeGitVariable) == "flood" {
		flood()
	}
	os.Exit(m.Run())
}

func flood() {
	line := bytes.Repeat([]byte("x"), 1024)
	for {
		if _, err := os.Stdout.Write(line); err != nil {
			os.Exit(1)
		}
	}
}

func TestRunKillsAGitThatOverflowsItsBound(t *testing.T) {
	executable, err := os.Executable()
	require.NoError(t, err)
	shims := t.TempDir()
	name := "git"
	if runtime.GOOS == "windows" {
		name += ".exe"
	}
	binary, err := os.ReadFile(executable) //nolint:gosec // G304: this test binary itself
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(shims, name), binary, 0o700)) //nolint:gosec // G306: the fake git must be executable
	t.Setenv("PATH", shims+string(os.PathListSeparator)+os.Getenv("PATH"))
	started := time.Now()

	_, err = git.Run(t.Context(), git.Invocation{
		Directory:          t.TempDir(),
		Arguments:          []string{"cat-file"},
		Environment:        append(os.Environ(), fakeGitVariable+"=flood"),
		MaximumOutputBytes: 64 << 10,
	})

	require.ErrorContains(t, err, "more than 65536 bytes of output")
	require.Less(t, time.Since(started), 3*time.Second, "git was killed at the bound, not left writing")
}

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

func TestRunFailsOnOutputOverItsBound(t *testing.T) {
	_, err := git.Run(t.Context(), git.Invocation{
		Directory:          t.TempDir(),
		Arguments:          []string{"--help"},
		Environment:        []string{"GIT_CONFIG_NOSYSTEM=1", "GIT_PAGER=cat", "PAGER=cat", "PATH=" + os.Getenv("PATH")},
		MaximumOutputBytes: 16,
	})

	require.ErrorContains(t, err, "more than 16 bytes of output")
}
