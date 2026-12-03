//go:build unix

package process

import (
	"os/exec"
	"syscall"
)

// startsGroup makes command lead a process group of its own and kills the whole group when ctx
// ends. The kill runs before the leader is reaped (exec.Cmd calls Cancel while it waits), so the
// group's id still names this group.
func startsGroup(command *exec.Cmd) {
	command.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	command.Cancel = func() error {
		return syscall.Kill(-command.Process.Pid, syscall.SIGKILL)
	}
}
