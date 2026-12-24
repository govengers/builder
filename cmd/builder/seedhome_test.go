package main

import (
	"io"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// What a copy that succeeded left out goes into the report; a whole copy writes none.
func TestSeedHomeReportsWhatItLeftOut(t *testing.T) {
	t.Parallel()
	for name, pipe := range map[string]bool{"with a pipe": true, "whole": false} {
		home, directory, report := t.TempDir(), t.TempDir(), filepath.Join(t.TempDir(), "report")
		if pipe {
			require.NoError(t, syscall.Mkfifo(filepath.Join(home, "pipe"), 0o600))
		}

		status := runSeedHome([]string{home, directory}, io.Discard, report)

		require.Zero(t, status, name)
		said, err := os.ReadFile(report) //nolint:gosec // G304: the test's own directory
		if !pipe {
			require.ErrorIs(t, err, os.ErrNotExist, name)
			continue
		}
		require.NoError(t, err, name)
		assert.Contains(t, string(said), `left out 1 entries of the home that are no file to read, the first of them ["pipe"]`, name)
	}
}
