//go:build linux

package process

import (
	"fmt"
	"os/exec"
	"syscall"

	"golang.org/x/sys/unix"
)

// LimitExec sets the limits on the current process and replaces it with the program: the
// limits hold for the program and every process it starts. It returns only on failure.
func LimitExec(limits Limits, command []string) error {
	for _, limit := range []struct {
		resource int
		value    uint64
	}{
		{unix.RLIMIT_FSIZE, uint64(limits.FileBytes)},
		{unix.RLIMIT_CPU, uint64(limits.CPU.Seconds())},
		{unix.RLIMIT_AS, uint64(limits.AddressBytes)},
		{unix.RLIMIT_NOFILE, uint64(limits.Descriptors)},
	} {
		if err := unix.Setrlimit(limit.resource, &unix.Rlimit{Cur: limit.value, Max: limit.value}); err != nil {
			return fmt.Errorf("limit-exec: set limit %d: %w", limit.resource, err)
		}
	}
	program, err := exec.LookPath(command[0])
	if err != nil {
		return fmt.Errorf("limit-exec: %w", err)
	}
	return syscall.Exec(program, command, syscall.Environ()) //nolint:gosec // G204: the server's own git
}
