package testapplication

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// A checkout's local push runs receive-pack with receive.autogc=false, as the server's does: a hook
// of the receiving repository reads the configuration receive-pack runs with.
func TestACheckoutsPushRunsReceivePackWithoutAutoMaintenance(t *testing.T) {
	t.Parallel()
	remote, seen := filepath.Join(t.TempDir(), "remote.git"), filepath.Join(t.TempDir(), "seen")
	output, err := exec.CommandContext(t.Context(), "git", "init", "--quiet", "--bare", remote).CombinedOutput()
	require.NoError(t, err, string(output))
	hook := filepath.Join(remote, "hooks", "post-receive")
	require.NoError(t, os.WriteFile(hook, []byte("#!/bin/sh\ngit config --get receive.autogc > "+seen+"\n"), 0o700)) //nolint:gosec // G306: a hook must be executable

	caller := NewCheckout(t)
	caller.Write("main.go", "package main\n")
	caller.Git("push", "--quiet", remote, caller.Snapshot()+":refs/heads/main")

	recorded, err := os.ReadFile(seen) //nolint:gosec // G304: the test's own temporary file
	require.NoError(t, err)
	require.Equal(t, "false", strings.TrimSpace(string(recorded)), "receive-pack runs with receive.autogc=false")
}
