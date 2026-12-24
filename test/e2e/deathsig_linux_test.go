//go:build e2e

package e2e

import (
	"os/exec"
	"syscall"
)

// dieWithTest has a process the test started end with the test's own process, also one that
// ends by a panic and runs no cleanup: a stopped server would stay behind for ever.
func dieWithTest(command *exec.Cmd) {
	command.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
}
