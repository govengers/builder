//go:build unix

package git

import (
	"os/exec"
	"syscall"
)

// killGroupOnCancel starts git in a process group of its own and kills the whole group when the
// command's context ends, so no helper outlives the cancel holding git's output open (B63).
func killGroupOnCancel(command *exec.Cmd) {
	command.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	command.Cancel = func() error {
		return syscall.Kill(-command.Process.Pid, syscall.SIGKILL)
	}
}
