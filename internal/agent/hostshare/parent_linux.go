//go:build linux

package hostshare

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"syscall"
)

// dieWithParent has the kernel kill the supervisor when the agent, its parent, dies
// (PR_SET_PDEATHSIG), a belt beside its standard input's end. A parent gone before the call is
// reparented already: the supervisor then stops at once.
func dieWithParent() error {
	parent := os.Getppid()
	if _, _, errno := syscall.RawSyscall(syscall.SYS_PRCTL, syscall.PR_SET_PDEATHSIG, uintptr(syscall.SIGKILL), 0); errno != 0 {
		return fmt.Errorf("set the parent-death signal: %w", errno)
	}
	if parent == 1 || os.Getppid() != parent {
		return errors.New("the agent went before the fetch started")
	}
	return nil
}

// dieWithSupervisor has the kernel kill git when the supervisor dies, killed itself: git's
// upload-pack and pack-objects then find their pipes' end and go too.
func dieWithSupervisor(command *exec.Cmd) {
	command.SysProcAttr.Pdeathsig = syscall.SIGKILL
}
