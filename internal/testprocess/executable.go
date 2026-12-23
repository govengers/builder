package testprocess

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

// WriteExecutable writes a program the test executes, its directory made if missing. It holds
// syscall.ForkLock for reading from the open to the close: a sibling test's fork between them would
// hand its child the descriptor open for writing until the child's exec, and an exec of the program
// meanwhile fails with "text file busy" (golang/go#22315).
func WriteExecutable(test testing.TB, path, content string) {
	test.Helper()
	require.NoError(test, os.MkdirAll(filepath.Dir(path), 0o750))
	syscall.ForkLock.RLock()
	defer syscall.ForkLock.RUnlock()
	require.NoError(test, os.WriteFile(path, []byte(content), 0o700)) //nolint:gosec // G306: a program must be executable
}
