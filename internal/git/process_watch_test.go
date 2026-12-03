//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd

package git_test

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/git"
)

func TestRunKillsGitAndItsHelpersWhenTheContextEnds(t *testing.T) {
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

func TestRunKillsGitAtTheOutputBound(t *testing.T) {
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

func TestRunKillsAHelperThatOutlivesGit(t *testing.T) {
	shims := t.TempDir()
	marker := filepath.Join(shims, "helper.pid")
	// git exits at once; its helper keeps standard error open and would flood it after a moment.
	script := "#!/bin/sh\nsh -c 'echo $$ > \"" + marker + "\"; sleep 0.2; while :; do echo flood >&2; done' &\nwhile [ ! -s \"" + marker + "\" ]; do :; done\nexit 0\n"
	require.NoError(t, os.WriteFile(filepath.Join(shims, "git"), []byte(script), 0o700)) //nolint:gosec // G306: the shim must be executable
	t.Setenv("PATH", shims+string(os.PathListSeparator)+os.Getenv("PATH"))
	started := time.Now()

	_, err := git.Run(t.Context(), git.Invocation{Directory: t.TempDir(), Arguments: []string{"remote-https"}, MaximumOutputBytes: 1024})
	// The helper dies with git's exit, before it can flood, or at the bound if it got there.
	if err != nil {
		require.ErrorContains(t, err, "more than 1024 bytes of output")
	}
	require.Less(t, time.Since(started), 3*time.Second, "neither the helper nor os/exec's WaitDelay held Run")
	helper := readPID(t, marker)
	require.Eventually(t, func() bool { return gone(helper) }, 2*time.Second, 10*time.Millisecond, "the helper is dead")
}

// gone says whether the process ended: no such process, or an orphan the kernel handed to PID 1
// that it did not reap yet, which is what a killed child stays under a sandbox's PID 1 without an
// init (design B70). A zombie of any other parent is a reap the code under test missed: alive.
func gone(pid int) bool {
	if syscall.Kill(pid, 0) != nil {
		return true
	}
	stat, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
	if err != nil {
		return false
	}
	// "<pid> (<command>) <state> <parent pid> ...": the fields after the last parenthesis.
	text := string(stat)
	end := strings.LastIndexByte(text, ')')
	if end < 0 {
		return false
	}
	fields := strings.Fields(text[end+1:])
	return len(fields) >= 2 && fields[0] == "Z" && fields[1] == "1"
}

func readPID(t *testing.T, path string) int {
	t.Helper()
	content, err := os.ReadFile(path) //nolint:gosec // G304: a file below the test's temporary directory
	require.NoError(t, err)
	pid, err := strconv.Atoi(strings.TrimSpace(string(content)))
	require.NoError(t, err)
	return pid
}

func TestRunKillsAQuietHelperWhenGitExits(t *testing.T) {
	shims := t.TempDir()
	marker := filepath.Join(shims, "helper.pid")
	// git exits once its helper runs; the helper keeps standard error open and stays quiet.
	script := "#!/bin/sh\nsh -c 'echo $$ > \"" + marker + "\"; exec sleep 30' &\nwhile [ ! -s \"" + marker + "\" ]; do :; done\nexit 0\n"
	require.NoError(t, os.WriteFile(filepath.Join(shims, "git"), []byte(script), 0o700)) //nolint:gosec // G306: the shim must be executable
	t.Setenv("PATH", shims+string(os.PathListSeparator)+os.Getenv("PATH"))
	started := time.Now()

	_, err := git.Run(t.Context(), git.Invocation{Directory: t.TempDir(), Arguments: []string{"push"}})

	require.NoError(t, err)
	require.Less(t, time.Since(started), 3*time.Second, "the helper died with git; Run did not wait for os/exec's WaitDelay")
	helper := readPID(t, marker)
	require.Eventually(t, func() bool { return gone(helper) }, 2*time.Second, 10*time.Millisecond, "the helper is dead")
}
