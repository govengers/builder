//go:build unix

package process

import (
	"os/exec"
	"syscall"
)

// startsGroup makes command lead a process group of its own and kills the whole group when ctx
// ends. os/exec may call Cancel just after Wait reaped the leader, when ctx ends in the instant
// between the leader's exit and Wait's notice; os/exec cannot watch an exit without reaping it.
// That late kill is harmless: while any member of the group lives, the group's id stays taken
// (POSIX) and the kill reaches exactly the members left, which is its purpose; once none lives,
// the id could name another group only if its number was given to a new process that made
// itself a group leader in that instant, and otherwise the kill finds no group.
func startsGroup(command *exec.Cmd) {
	command.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	command.Cancel = func() error {
		return syscall.Kill(-command.Process.Pid, syscall.SIGKILL)
	}
}
