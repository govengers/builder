//go:build linux

package runnertest

import (
	"fmt"
	"os"
	"os/signal"
	"runtime"
	"syscall"
	"time"
	"unsafe"
)

// TraceMeAndStop is a job that makes itself the runner's tracee (PTRACE_TRACEME) and stops
// itself, so the runner's wait4 reports a trace stop instead of an end. Once continued it waits
// for SIGUSR1, then prints "continued" and exits 3; SIGTERM ends it before that. Without the
// wait, a SIGTERM sent before the continue could be taken by another thread of the Go runtime
// while this one returns from its stop and exits 3 first.
func TraceMeAndStop() int {
	runtime.LockOSThread() // the trace and the stop belong to this one thread
	proceed := make(chan os.Signal, 1)
	signal.Notify(proceed, syscall.SIGUSR1)
	if _, _, errno := syscall.RawSyscall(syscall.SYS_PTRACE, syscall.PTRACE_TRACEME, 0, 0); errno != 0 {
		_, _ = fmt.Fprintln(os.Stderr, "traceme:", errno)
		return 1
	}
	if err := syscall.Tgkill(os.Getpid(), syscall.Gettid(), syscall.SIGSTOP); err != nil {
		_, _ = fmt.Fprintln(os.Stderr, "stop:", err)
		return 1
	}
	<-proceed
	fmt.Println("continued")
	return 3
}

// TraceMeIsAllowed is a job that only asks for PTRACE_TRACEME: a kernel or a seccomp profile
// that refuses it (Yama's ptrace_scope 3, a profile without ptrace) leaves a job no way to stop
// as the runner's tracee.
// Once traced, every signal delivered to the traced thread stops it until its tracer, the test
// process, resumes it, which it never does (os/exec's Wait sees no stops): a Go runtime signal
// (SIGURG for preemption, more frequent on a busy host) left the probe stopped for good. The
// thread therefore blocks every signal before it asks, and once traced leaves at once with
// exit_group, running no Go code that could take a signal; the runtime's other threads are not
// traced.
func TraceMeIsAllowed() int {
	runtime.LockOSThread()
	if syscall.Gettid() != os.Getpid() {
		// A traced thread that is not the leader leaves a zombie only its tracer reaps: the
		// caller must keep the main goroutine on the main thread (runtime.LockOSThread in init).
		_, _ = fmt.Fprintln(os.Stderr, "traceme: not on the leader thread, refusing to trace this one")
		return 2
	}
	all := ^uint64(0)
	if _, _, errno := syscall.RawSyscall6(syscall.SYS_RT_SIGPROCMASK, 0 /* SIG_BLOCK */, uintptr(unsafe.Pointer(&all)), 0, 8, 0, 0); errno != 0 { //nolint:gosec // G103: the kernel's sigset_t
		_, _ = fmt.Fprintln(os.Stderr, "block signals:", errno)
		return 1
	}
	if _, _, errno := syscall.RawSyscall(syscall.SYS_PTRACE, syscall.PTRACE_TRACEME, 0, 0); errno != 0 {
		_, _ = fmt.Fprintln(os.Stderr, "traceme:", errno)
		return 1
	}
	// exit_group does not return; the return below only satisfies the compiler.
	_, _, _ = syscall.RawSyscall(syscall.SYS_EXIT_GROUP, 0, 0, 0)
	return 0
}

// Sleep is a job that sleeps for 3 s, a sleeper of a single binary: busybox's sleep is a
// multi-call binary that knows no applet under another name.
func Sleep() int {
	time.Sleep(3 * time.Second)
	return 0
}

// WriteForever is a job that writes zeros to its standard output until a write fails; it never
// ends on its own, so a reader that stops reading always fills every buffer before it.
func WriteForever() int {
	zeros := make([]byte, 64<<10)
	for {
		if _, err := os.Stdout.Write(zeros); err != nil {
			return 1
		}
	}
}
