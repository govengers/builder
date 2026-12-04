//go:build linux

package process_test

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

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

// TestTheAddressSpaceLimitNeverCrashesLimitExec runs many limit-exec calls at once under an
// address-space limit near the Go runtime's own reservation: no Go runtime may run under that
// limit, or one of its threads fails an allocation and limit-exec dies with exit status 2.
func TestTheAddressSpaceLimitNeverCrashesLimitExec(t *testing.T) {
	t.Parallel()
	limits := process.Limits{FileBytes: 1 << 20, CPU: 10 * time.Second, AddressBytes: 1 << 30, Descriptors: 64}
	const callers, calls, busy = 12, 80, 8
	// Busy processes keep every core taken, so the runtime's threads in each call run late: the
	// crash needed that contention to show. At a8be16f, with -race, this test failed in 2 of 6 runs at 50 calls per caller.
	contention, stop := context.WithCancel(t.Context())
	defer stop()
	for range busy {
		command := exec.CommandContext(contention, "sh", "-c", "while :; do :; done")
		require.NoError(t, command.Start())
		go func() { _ = command.Wait() }()
	}
	var group errgroup.Group
	for range callers {
		group.Go(func() error {
			for range calls {
				if status := runLimited(t, limits, "exit 3"); status != 3 {
					return fmt.Errorf("exit status %d instead of 3", status)
				}
			}
			return nil
		})
	}
	require.NoError(t, group.Wait())
}

func TestTheProgramDiesWithLimitExec(t *testing.T) {
	t.Parallel()
	executable, err := os.Executable()
	require.NoError(t, err)
	directory := t.TempDir()
	limits := process.Limits{FileBytes: 1 << 20, CPU: 60 * time.Second, AddressBytes: 1 << 30, Descriptors: 64}
	invocation := limits.Wrap(executable, process.Invocation{Program: "sh", Arguments: []string{"-c", "echo $$ > pid; exec sleep 60"}})
	command := exec.CommandContext(t.Context(), invocation.Program, invocation.Arguments...)
	command.Dir = directory
	require.NoError(t, command.Start())
	var pid int
	require.Eventually(t, func() bool {
		written, err := os.ReadFile(filepath.Join(directory, "pid")) //nolint:gosec // G304: the test's own directory
		if err != nil || !strings.HasSuffix(string(written), "\n") {
			return false
		}
		pid, err = strconv.Atoi(strings.TrimSpace(string(written)))
		return err == nil
	}, 10*time.Second, 10*time.Millisecond)

	require.NoError(t, command.Process.Kill()) // limit-exec alone, not its group
	_ = command.Wait()

	require.Eventually(t, func() bool {
		state, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
		// Gone, or a zombie nobody reaps yet: dead either way.
		return err != nil || strings.Contains(string(state), ") Z ")
	}, 10*time.Second, 10*time.Millisecond, "the program outlived limit-exec")
}
