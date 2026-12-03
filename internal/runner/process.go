//go:build linux

package runner

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"syscall"
	"unsafe"
)

// faultSignals lists the signals Go's runtime treats as a fault of the process (sigtable: SIGILL,
// SIGTRAP, SIGBUS, SIGFPE, SIGSEGV, SIGSTKFLT, SIGSYS). Sent with kill or tgkill they reach
// signal.Notify, but a sibling may also queue them with rt_sigqueueinfo and a negative si_code
// (SI_QUEUE), which the runtime does not count as sent by a user: it throws before any channel
// sees them, and the runner would die. Ignored by the kernel instead, they are dropped when sent.
func faultSignals() []syscall.Signal {
	return []syscall.Signal{syscall.SIGILL, syscall.SIGTRAP, syscall.SIGBUS, syscall.SIGFPE, syscall.SIGSEGV, syscall.SIGSTKFLT, syscall.SIGSYS}
}

// Harden keeps every descriptor the runner inherited away from the command, makes the process
// non-dumpable, so a process of the job (same uid, no capability) can neither trace it nor read
// its memory, and has the kernel drop the fault signals (B87). A real fault of the runner then
// kills it instead of panicking, which B88 already reads as `errored`. The command does not
// inherit the ignored dispositions: Go's runtime resets every signal it handled to the default in
// the child before execve.
func Harden() error {
	if err := closeInheritedOnExec(); err != nil {
		return fmt.Errorf("keep inherited descriptors from the command: %w", err)
	}
	if err := prctl(syscall.PR_SET_DUMPABLE, 0); err != nil {
		return fmt.Errorf("make the runner non-dumpable: %w", err)
	}
	for _, faultSignal := range faultSignals() {
		if err := ignoreInKernel(faultSignal); err != nil {
			return fmt.Errorf("ignore %s: %w", faultSignal, err)
		}
	}
	return nil
}

const (
	sysCloseRange     = 436    // close_range(2), Linux 5.11
	closeRangeOnExec  = 1 << 2 // CLOSE_RANGE_CLOEXEC
	highestDescriptor = ^uint(0)
)

// closeInheritedOnExec marks every descriptor above standard error close-on-exec: whatever the
// runner's own starter left open must not reach the command, whose descriptors are its standard
// input, output and error only (B87). A kernel before 5.11 gets the same from /proc/self/fd.
func closeInheritedOnExec() error {
	_, _, errno := syscall.RawSyscall(sysCloseRange, 3, uintptr(highestDescriptor), closeRangeOnExec)
	if errno == 0 {
		return nil
	}
	if errno != syscall.ENOSYS && errno != syscall.EINVAL {
		return errno
	}
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return fmt.Errorf("list descriptors: %w", err)
	}
	for _, entry := range entries {
		if descriptor, err := strconv.Atoi(entry.Name()); err == nil && descriptor > 2 {
			syscall.CloseOnExec(descriptor)
		}
	}
	return nil
}

func prctl(option, argument uintptr) error {
	if _, _, errno := syscall.RawSyscall(syscall.SYS_PRCTL, option, argument, 0); errno != 0 {
		return errno
	}
	return nil
}

// kernelSigaction is struct sigaction as rt_sigaction takes it on amd64 and arm64.
type kernelSigaction struct {
	handler  uintptr
	flags    uint64
	restorer uintptr
	mask     uint64
}

const (
	signalIgnored = 1 // SIG_IGN
	signalSetSize = 8 // the kernel's sigset_t in bytes
)

// ignoreInKernel sets SIG_IGN behind Go's runtime: signal.Ignore only marks these signals in the
// runtime, whose handler stays installed and still throws on a queued one.
func ignoreInKernel(signal syscall.Signal) error {
	action := kernelSigaction{handler: signalIgnored}
	_, _, errno := syscall.RawSyscall6(syscall.SYS_RT_SIGACTION, uintptr(signal), uintptr(unsafe.Pointer(&action)), 0, signalSetSize, 0, 0) //nolint:gosec // G103: rt_sigaction takes the kernel's struct
	if errno != 0 {
		return errno
	}
	return nil
}

// NamespaceKiller is Others for PID 1 of a pid namespace: kill(-1, SIGKILL) reaches every
// process of the namespace but the caller.
type NamespaceKiller struct{}

// NewNamespaceKiller refuses to exist outside PID 1: kill(-1) from any other process signals
// every process of its user on the machine.
func NewNamespaceKiller() (NamespaceKiller, error) {
	if pid := os.Getpid(); pid != 1 {
		return NamespaceKiller{}, fmt.Errorf("the runner must be PID 1 of its sandbox, it is %d", pid)
	}
	return NamespaceKiller{}, nil
}

// Kill reports false once no other process is left, zombies included.
func (NamespaceKiller) Kill() (bool, error) {
	err := syscall.Kill(-1, syscall.SIGKILL)
	if errors.Is(err, syscall.ESRCH) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("kill every other process: %w", err)
	}
	return true, nil
}
