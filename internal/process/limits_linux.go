//go:build linux

package process

import (
	"fmt"
	"os/exec"
	"syscall"

	"golang.org/x/sys/unix"
)

// cpuGrace is how many seconds of CPU the hard limit allows past the soft one.
const cpuGrace = 5

// LimitExec sets the limits on the current process and replaces it with the program: the
// limits hold for the program and every process it starts. It returns only on failure.
func LimitExec(limits Limits, command []string) error {
	cpu := uint64(limits.CPU.Seconds())
	for _, limit := range []struct {
		resource int
		value    unix.Rlimit
	}{
		{unix.RLIMIT_FSIZE, fixed(limits.FileBytes)},
		// The hard limit a little above the soft one: at the soft limit the kernel sends SIGXCPU,
		// which names the cause; at the hard one only SIGKILL.
		{unix.RLIMIT_CPU, unix.Rlimit{Cur: cpu, Max: cpu + cpuGrace}},
		{unix.RLIMIT_AS, fixed(limits.AddressBytes)},
		{unix.RLIMIT_NOFILE, fixed(limits.Descriptors)},
	} {
		if err := unix.Setrlimit(limit.resource, &limit.value); err != nil {
			return fmt.Errorf("limit-exec: set limit %d: %w", limit.resource, err)
		}
	}
	program, err := exec.LookPath(command[0])
	if err != nil {
		return fmt.Errorf("limit-exec: %w", err)
	}
	return syscall.Exec(program, command, syscall.Environ()) //nolint:gosec // G204: the server's own git
}

// fixed is a limit whose soft and hard values are equal; ParseLimitExec admits positive values only.
func fixed(value int64) unix.Rlimit {
	return unix.Rlimit{Cur: uint64(value), Max: uint64(value)} //nolint:gosec // G115: positive
}
