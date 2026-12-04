package git_test

import (
	"os"
	"os/exec"
	"testing"

	"github.com/stretchr/testify/require"
)

// writeExecutable writes a program the test executes. A child process copies it into place, so
// the test's own process never holds the program open for writing: a sibling test's fork would
// inherit that descriptor until its exec, and an exec of the program meanwhile fails with
// "text file busy" (ETXTBSY).
func writeExecutable(t *testing.T, path, content string) {
	t.Helper()
	source := path + ".source"
	require.NoError(t, os.WriteFile(source, []byte(content), 0o600))
	output, err := exec.CommandContext(t.Context(), "install", "-m", "0700", source, path).CombinedOutput()
	require.NoError(t, err, string(output))
}
