//go:build linux

package hostshare

import (
	"errors"
	"fmt"
	"os"
	"syscall"
)

// dieWithParent has the kernel send the supervisor SIGTERM, which it catches as the agent's end,
// when the agent's thread that started it ends (PR_SET_PDEATHSIG; the agent locks that thread for
// the fetch's life), a belt beside its standard input's end. Never SIGKILL: the supervisor must
// outlive its group's cleanup. A parent gone before the call is reparented already: the
// supervisor then stops before git starts.
func dieWithParent() error {
	parent := os.Getppid()
	if _, _, errno := syscall.RawSyscall(syscall.SYS_PRCTL, syscall.PR_SET_PDEATHSIG, uintptr(syscall.SIGTERM), 0); errno != 0 {
		return fmt.Errorf("set the parent-death signal: %w", errno)
	}
	if parent == 1 || os.Getppid() != parent {
		return errors.New("the agent went before the fetch started")
	}
	return nil
}
