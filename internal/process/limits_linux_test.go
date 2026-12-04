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

func TestAWriteOverTheFileLimitFails(t *testing.T) {
	limits := process.Limits{FileBytes: 4096, CPU: 10 * time.Second, AddressBytes: 1 << 30, Descriptors: 64}
	invocation := limits.Wrap(os.Args[0], process.Invocation{
		Program: "sh", Arguments: []string{"-c", "head -c 8192 /dev/zero > big"}, Directory: t.TempDir(),
	})

	_, err := process.Exec{}.Run(t.Context(), invocation)

	require.Error(t, err)
}

func TestAProgramOverItsCPULimitEndsWithSIGXCPU(t *testing.T) {
	limits := process.Limits{FileBytes: 1 << 20, CPU: time.Second, AddressBytes: 1 << 30, Descriptors: 64}
	invocation := limits.Wrap(os.Args[0], process.Invocation{Program: "sh", Arguments: []string{"-c", "while :; do :; done"}})

	_, err := process.Exec{}.Run(t.Context(), invocation)

	var exitError *process.ExitError
	require.ErrorAs(t, err, &exitError)
	require.Equal(t, syscall.SIGXCPU, exitError.Signal)
}
