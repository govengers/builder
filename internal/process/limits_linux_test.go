//go:build linux

package process_test

import (
	"os"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/process"
)

func TestLimitExecSetsTheLimitsOfTheProgramAndItsChildren(t *testing.T) {
	limits := process.Limits{FileBytes: 1 << 20, CPU: 7 * time.Second, AddressBytes: 3 << 30, Descriptors: 64}
	invocation := limits.Wrap(os.Args[0], process.Invocation{
		Program: "sh", Arguments: []string{"-c", "sh -c 'ulimit -f; ulimit -t; ulimit -v; ulimit -n'"},
	})

	result, err := process.Exec{}.Run(t.Context(), invocation)

	require.NoError(t, err, string(result.Stderr))
	// sh's ulimit counts file sizes in blocks of 512 bytes and the address space in KiB.
	require.Equal(t, []string{"2048", "7", "3145728", "64"}, strings.Fields(string(result.Stdout)))
}

// runLimited runs a shell script through limit-exec (the test binary stands in for the server,
// TestMain) and answers its exit status.
func runLimited(t *testing.T, limits process.Limits, script string) int {
	t.Helper()
	executable, err := os.Executable() // absolute: the script runs in a directory of its own
	require.NoError(t, err)
	invocation := limits.Wrap(executable, process.Invocation{Program: "sh", Arguments: []string{"-c", script}, Directory: t.TempDir()})
	_, err = process.Exec{}.Run(t.Context(), invocation)
	if err == nil {
		return 0
	}
	var exitError *process.ExitError
	require.ErrorAs(t, err, &exitError)
	require.NotEqual(t, 2, exitError.Code, "limit-exec failed itself: %s", exitError.Stderr)
	return exitError.Code
}

func TestLimitExecReportsAProcessALimitEnded(t *testing.T) {
	t.Parallel()
	limits := process.Limits{FileBytes: 4096, CPU: time.Second, AddressBytes: 1 << 30, Descriptors: 64}
	for _, test := range []struct {
		name   string
		script string
		status int
	}{
		{name: "the program over its CPU limit", script: "while :; do :; done", status: process.ExitCPULimit},
		// The shell ends before its child: the child, orphaned, is reaped by limit-exec, as
		// index-pack is when fetch-pack dies before it waits (B111).
		{name: "an orphan over its CPU limit", script: "(while :; do :; done) & exit 3", status: process.ExitCPULimit},
		{name: "an orphan over its file limit", script: "(sleep 0.2; exec head -c 8192 /dev/zero > big) & exit 3", status: process.ExitFileLimit},
		{name: "another failure", script: "exit 3", status: 3},
		{name: "a signal of another kind", script: "kill -TERM $$", status: 128 + 15},
		{name: "success", script: "true", status: 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, test.status, runLimited(t, limits, test.script))
		})
	}
}

func TestAWriteOverTheFileLimitFails(t *testing.T) {
	t.Parallel()
	limits := process.Limits{FileBytes: 4096, CPU: 10 * time.Second, AddressBytes: 1 << 30, Descriptors: 64}

	// The shell reaps head itself and exits 128 plus SIGXFSZ: git says such a child "died of
	// signal", which the mirror reads (B111).
	require.Equal(t, 128+int(syscall.SIGXFSZ), runLimited(t, limits, "head -c 8192 /dev/zero > big; exit $?"))
}
