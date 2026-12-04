//go:build unix

package process

import (
	"os"
	"os/exec"
	"syscall"
)

// signalOf is the signal that ended the program, nil when it exited.
func signalOf(exitError *exec.ExitError) os.Signal {
	status, ok := exitError.Sys().(syscall.WaitStatus)
	if !ok || !status.Signaled() {
		return nil
	}
	return status.Signal()
}
