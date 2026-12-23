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
// its memory, gives every signal it inherited as ignored, and every one Go leaves at its default,
// a handler that does nothing, and has the kernel drop the fault signals (B87). A real fault of
// the runner then kills it instead of panicking, which B88 already reads as `errored`. The command
// inherits none of it: a handler ends at execve, and Go's runtime resets every signal it handled
// to the default in the child before execve, the fault signals among them. It returns the runner's
// `oom_score_adj`, which only a process that is still dumpable can open.
func Harden() (*OOMScore, error) {
	if err := closeInheritedOnExec(); err != nil {
		return nil, fmt.Errorf("keep inherited descriptors from the command: %w", err)
	}
	score := openOOMScore()
	if err := prctl(syscall.PR_SET_DUMPABLE, 0); err != nil {
		return nil, fmt.Errorf("make the runner non-dumpable: %w", err)
	}
	if err := catchWhatWouldReachTheJob(); err != nil {
		return nil, err
	}
	// after the catching, which would take these back: it replaces every ignore it finds
	for _, faultSignal := range faultSignals() {
		if err := ignoreInKernel(faultSignal); err != nil {
			return nil, fmt.Errorf("ignore %s: %w", faultSignal, err)
		}
	}
	return score, nil
}

// highestSignal is the kernel's last signal, SIGRTMAX.
const highestSignal = 64

// catchWhatWouldReachTheJob gives a handler that does nothing to two kinds of signal. One the
// runner inherited as ignored, whichever it is: an ignore survives execve, so the job would start
// with it (a container runtime in a cluster starts its containers with 34 ignored), and Go's
// runtime resets only the signals it handles itself. And one still at its default, whose default
// would end the process: Go's runtime leaves 32 and 34 (and any it does not handle) at SIG_DFL.
// As PID 1 the runner should not die of them, and the kernel drops a SIG_DFL signal to a
// namespace's init only when it is sent, and only when the thread the signal is sent to (for
// kill(1), the leader) does not block it at that moment; Go blocks every signal on a thread while
// that thread forks the command or creates a thread, so a sibling's signal 32 sent then kills
// PID 1 (measured: exits 160 and 162 under load, B87). A handler, unlike SIG_IGN, does not reach
// the command: execve resets every handled signal to its default.
func catchWhatWouldReachTheJob() error {
	for number := 1; number <= highestSignal; number++ {
		signal := syscall.Signal(number)
		if signal == syscall.SIGKILL || signal == syscall.SIGSTOP {
			continue
		}
		handler, err := disposition(signal)
		if err != nil {
			return fmt.Errorf("read the disposition of signal %d: %w", number, err)
		}
		if handler != signalIgnored && (handler != signalDefault || cannotEndTheProcess(signal)) {
			continue
		}
		if err := catchInKernel(signal); err != nil {
			return fmt.Errorf("catch signal %d: %w", number, err)
		}
	}
	return nil
}

// unblockAll empties the calling thread's signal mask, which the runner inherited and which
// survives execve like an ignore: Go's ForkExec gives the child the mask of the thread that forks.
func unblockAll() error {
	const setMask = 2 // SIG_SETMASK
	var none uint64
	_, _, errno := syscall.RawSyscall6(syscall.SYS_RT_SIGPROCMASK, setMask, uintptr(unsafe.Pointer(&none)), 0, unsafe.Sizeof(none), 0, 0) //nolint:gosec // G103: rt_sigprocmask takes the kernel's sigset_t
	if errno != 0 {
		return errno
	}
	return nil
}

// cannotEndTheProcess says whether the signal's default can end no namespace init: SIGCHLD,
// SIGCONT, SIGURG and SIGWINCH are ignored by default, and the stop signals SIGTSTP, SIGTTIN and
// SIGTTOU stop a process instead of ending it, which the kernel never does to a namespace's init
// for a signal from inside (get_signal drops it). Go leaves the stop signals at their default
// too; signal.Notify takes them in Run.
func cannotEndTheProcess(signal syscall.Signal) bool {
	switch signal {
	case syscall.SIGCHLD, syscall.SIGCONT, syscall.SIGURG, syscall.SIGWINCH, syscall.SIGTSTP, syscall.SIGTTIN, syscall.SIGTTOU:
		return true
	default:
		return false
	}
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
