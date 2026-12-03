//go:build unix && !linux && !darwin && !dragonfly && !freebsd && !netbsd && !openbsd

package git_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/git"
)

// Here git's exit cannot be watched without reaping it, so only git itself is killed and a
// helper may outlive it; os/exec's WaitDelay (5 s) bounds how long Run waits for its output.
const waitDelayBound = 9 * time.Second

func TestRunIsBoundedByWaitDelayWhenTheContextEnds(t *testing.T) {
	installShim(t, "#!/bin/sh\n(trap '' TERM INT; exec sleep 30) &\nexec sleep 30\n")
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	started := time.Now()

	_, err := git.Run(ctx, git.Invocation{Directory: t.TempDir(), Arguments: []string{"push"}})

	require.Error(t, err)
	require.Less(t, time.Since(started), waitDelayBound, "git was killed and WaitDelay ended the wait for its helper's output")
}

func TestRunIsBoundedByWaitDelayWhenAHelperOutlivesGit(t *testing.T) {
	installShim(t, "#!/bin/sh\n(exec sleep 30) &\nexit 0\n")
	started := time.Now()

	_, err := git.Run(t.Context(), git.Invocation{Directory: t.TempDir(), Arguments: []string{"push"}})

	require.Error(t, err, "os/exec reports the output it stopped waiting for")
	require.Less(t, time.Since(started), waitDelayBound)
}

func installShim(t *testing.T, script string) {
	t.Helper()
	shims := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(shims, "git"), []byte(script), 0o700)) //nolint:gosec // G306: the shim must be executable
	t.Setenv("PATH", shims+string(os.PathListSeparator)+os.Getenv("PATH"))
}
