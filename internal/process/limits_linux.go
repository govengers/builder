//go:build linux

package process

import (
	"errors"
	"fmt"
	"io"
	"os/exec"
	"syscall"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

// cpuGrace is how many seconds of CPU the hard limit allows past the soft one.
const cpuGrace = 5

// selfExecutable is the running binary, also when its file was replaced since it started.
const selfExecutable = "/proc/self/exe"

// limitExec runs the command under the limits as its child and stays the parent, a child
// subreaper (PR_SET_CHILD_SUBREAPER): every descendant whose parent ended before reaping it is
// reaped here, so a process a limit ended is seen even when its parent died first (fetch-pack
// dies on index-pack's output before it waits for index-pack, B111). It answers ExitCPULimit or
// ExitFileLimit when a reaped process ended on a limit, else the command's own exit status.
// limitExec itself sets no limit: they hold for the child and everything it starts.
func limitExec(limits Limits, command []string, stderr io.Writer) (int, error) {
	if err := unix.Prctl(unix.PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0); err != nil {
		return 0, fmt.Errorf("limit-exec: become a subreaper: %w", err)
	}
	arguments := append([]string{selfExecutable, limitChildCommand}, limits.arguments(command)...)
	child, err := syscall.ForkExec(selfExecutable, arguments, &syscall.ProcAttr{Env: syscall.Environ(), Files: []uintptr{0, 1, 2}}) //nolint:gosec // G204: the server itself, for the server's own git
	if err != nil {
		return 0, fmt.Errorf("limit-exec: start %s: %w", command[0], err)
	}
	status, ended := 0, 0
	for {
		var waitStatus unix.WaitStatus
		var usage unix.Rusage
		reaped, err := unix.Wait4(-1, &waitStatus, 0, &usage)
		switch {
		case errors.Is(err, unix.EINTR):
			continue
		case errors.Is(err, unix.ECHILD): // the command and every orphan of it are gone
			if ended != 0 {
				return ended, nil
			}
			return status, nil
		case err != nil:
			return 0, fmt.Errorf("limit-exec: wait: %w", err)
		}
		if reaped == child {
			status = exitStatus(waitStatus)
		}
		if limit := endedOnLimit(waitStatus, usage, limits); limit != 0 && ended == 0 {
			ended = limit
			_, _ = fmt.Fprintf(stderr, "limit-exec: process %d ended on its %s limit\n", reaped, limitName(limit))
		}
	}
}

// endedOnLimit answers which limit ended a reaped process, 0 for none: SIGXCPU at the soft CPU
// limit, SIGKILL at the hard one (its own time past the hard limit), SIGXFSZ at the file limit.
func endedOnLimit(status unix.WaitStatus, usage unix.Rusage, limits Limits) int {
	if !status.Signaled() {
		return 0
	}
	switch status.Signal() { //nolint:exhaustive // every other signal is no limit's
	case unix.SIGXCPU:
		return ExitCPULimit
	case unix.SIGXFSZ:
		return ExitFileLimit
	case unix.SIGKILL:
		used := time.Duration(usage.Utime.Nano() + usage.Stime.Nano())
		if limits.CPU > 0 && used >= limits.CPU+cpuGrace*time.Second {
			return ExitCPULimit
		}
	}
	return 0
}

func limitName(limit int) string {
	if limit == ExitFileLimit {
		return "file"
	}
	return "CPU"
}

// exitStatus is a wait status as a shell reports it: the exit code, or 128 plus the signal.
func exitStatus(status unix.WaitStatus) int {
	if status.Signaled() {
		return 128 + int(status.Signal())
	}
	return status.ExitStatus()
}

// limitChild sets the limits on the current process and replaces it with the program: the limits
// hold for the program and every process it starts. It returns only on failure. Everything the
// exec needs is prepared before the limits are set, and the address space is limited last, right
// before the exec, by raw system calls that allocate nothing: a limit below the address space the
// Go runtime already reserved would fail its next allocation and crash it (the address-space limit
// of a small P is near the runtime's own reservation).
func limitChild(limits Limits, command []string) error {
	program, err := exec.LookPath(command[0])
	if err != nil {
		return fmt.Errorf("limit-exec: %w", err)
	}
	path, err := syscall.BytePtrFromString(program)
	if err != nil {
		return fmt.Errorf("limit-exec: %w", err)
	}
	arguments, err := syscall.SlicePtrFromStrings(command)
	if err != nil {
		return fmt.Errorf("limit-exec: %w", err)
	}
	environment, err := syscall.SlicePtrFromStrings(syscall.Environ())
	if err != nil {
		return fmt.Errorf("limit-exec: %w", err)
	}
	cpu := uint64(limits.CPU.Seconds())
	for _, limit := range []struct {
		resource int
		value    unix.Rlimit
	}{
		{unix.RLIMIT_FSIZE, fixed(limits.FileBytes)},
		// The hard limit a little above the soft one: at the soft limit the kernel sends SIGXCPU,
		// which names the cause; at the hard one only SIGKILL.
		{unix.RLIMIT_CPU, unix.Rlimit{Cur: cpu, Max: cpu + cpuGrace}},
		{unix.RLIMIT_NOFILE, fixed(limits.Descriptors)},
	} {
		if err := unix.Setrlimit(limit.resource, &limit.value); err != nil {
			return fmt.Errorf("limit-exec: set limit %d: %w", limit.resource, err)
		}
	}
	addressSpace := fixed(limits.AddressBytes)
	if _, _, errno := syscall.RawSyscall6(unix.SYS_PRLIMIT64, 0, unix.RLIMIT_AS, uintptr(unsafe.Pointer(&addressSpace)), 0, 0, 0); errno != 0 { //nolint:gosec // G103: prlimit's argument, without an allocation
		return fmt.Errorf("limit-exec: set the address-space limit: %w", errno)
	}
	_, _, errno := syscall.RawSyscall(unix.SYS_EXECVE, uintptr(unsafe.Pointer(path)), uintptr(unsafe.Pointer(&arguments[0])), uintptr(unsafe.Pointer(&environment[0]))) //nolint:gosec // G103: execve's arguments, prepared before the limit
	return fmt.Errorf("limit-exec: exec %s: %w", program, errno)
}

// fixed is a limit whose soft and hard values are equal; ParseLimitExec admits positive values only.
func fixed(value int64) unix.Rlimit {
	return unix.Rlimit{Cur: uint64(value), Max: uint64(value)} //nolint:gosec // G115: positive
}
