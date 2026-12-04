//go:build unix

package process

import (
	"os"
	"os/exec"
	"syscall"
	"time"
)

// signalOf is the signal that ended the program, nil when it exited.
func signalOf(exitError *exec.ExitError) os.Signal {
	status, ok := exitError.Sys().(syscall.WaitStatus)
	if !ok || !status.Signaled() {
		return nil
	}
	return status.Signal()
}

// cpuOf is the user and system time of the program and the children it waited for (wait4's
// resource usage).
func cpuOf(exitError *exec.ExitError) time.Duration {
	usage, ok := exitError.SysUsage().(*syscall.Rusage)
	if !ok {
		return 0
	}
	return time.Duration(usage.Utime.Nano() + usage.Stime.Nano())
}
