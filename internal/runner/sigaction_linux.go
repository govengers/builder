//go:build linux && (amd64 || arm64)

package runner

import (
	"syscall"
	"unsafe"
)

// kernelSigaction is struct sigaction as rt_sigaction takes it on amd64 and arm64.
type kernelSigaction struct {
	handler  uintptr
	flags    uint64
	restorer uintptr
	mask     uint64
}

const (
	signalDefault = 0 // SIG_DFL
	signalIgnored = 1 // SIG_IGN
	signalSetSize = 8 // the kernel's sigset_t in bytes

	saOnStack  = 0x08000000 // SA_ONSTACK: the handler runs on the thread's signal stack, as Go's own
	saRestart  = 0x10000000 // SA_RESTART: an interrupted system call goes on
	saRestorer = 0x04000000 // SA_RESTORER: restorer returns from the handler
)

// The addresses of the no-op handler and its restorer (sighandler_linux_*.s).
var noopSignalHandlerAddress, signalReturnAddress uintptr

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

// disposition is the signal's handler as the kernel holds it: signalDefault, signalIgnored or the
// address of a function.
func disposition(signal syscall.Signal) (uintptr, error) {
	var current kernelSigaction
	_, _, errno := syscall.RawSyscall6(syscall.SYS_RT_SIGACTION, uintptr(signal), 0, uintptr(unsafe.Pointer(&current)), signalSetSize, 0, 0) //nolint:gosec // G103: rt_sigaction takes the kernel's struct
	if errno != 0 {
		return 0, errno
	}
	return current.handler, nil
}

// catchInKernel gives the signal a handler that does nothing, behind Go's runtime. Unlike SIG_IGN
// it does not reach the command: execve resets every handled signal to its default.
func catchInKernel(signal syscall.Signal) error {
	// Every signal is blocked while it runs, as during Go's own handlers, so none nests on the
	// thread's signal stack on top of it.
	action := kernelSigaction{handler: noopSignalHandlerAddress, flags: saOnStack | saRestart | saRestorer, restorer: signalReturnAddress, mask: ^uint64(0)}
	_, _, errno := syscall.RawSyscall6(syscall.SYS_RT_SIGACTION, uintptr(signal), uintptr(unsafe.Pointer(&action)), 0, signalSetSize, 0, 0) //nolint:gosec // G103: rt_sigaction takes the kernel's struct
	if errno != 0 {
		return errno
	}
	return nil
}
