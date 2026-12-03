//go:build linux

package runnertest

import (
	"fmt"
	"os"
	"runtime"
	"syscall"
)

// TraceMeAndStop is a job that makes itself the runner's tracee (PTRACE_TRACEME) and stops
// itself, so the runner's wait4 reports a trace stop instead of an end. Once continued it prints
// "continued" and exits 3.
func TraceMeAndStop() int {
	runtime.LockOSThread() // the trace and the stop belong to this one thread
	if _, _, errno := syscall.RawSyscall(syscall.SYS_PTRACE, syscall.PTRACE_TRACEME, 0, 0); errno != 0 {
		_, _ = fmt.Fprintln(os.Stderr, "traceme:", errno)
		return 1
	}
	if err := syscall.Tgkill(os.Getpid(), syscall.Gettid(), syscall.SIGSTOP); err != nil {
		_, _ = fmt.Fprintln(os.Stderr, "stop:", err)
		return 1
	}
	fmt.Println("continued")
	return 3
}
