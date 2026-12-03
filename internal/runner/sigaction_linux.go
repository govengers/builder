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
