//go:build linux

package process

import (
	"errors"
	"fmt"
	"io"
	"os/exec"
	"runtime"
	"strconv"
	"syscall"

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
	// The child dies with limit-exec (Pdeathsig), which the server may kill alone; the signal
	// follows the thread that started the child, so that thread stays this goroutine's.
	runtime.LockOSThread()
	arguments := append([]string{selfExecutable, limitChildCommand}, limits.arguments(command)...)
	child, err := syscall.ForkExec(selfExecutable, arguments, &syscall.ProcAttr{ //nolint:gosec // G204: the server itself, for the server's own git
		Env: syscall.Environ(), Files: []uintptr{0, 1, 2}, Sys: &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL},
	})
	if err != nil {
		return 0, fmt.Errorf("limit-exec: start %s: %w", command[0], err)
	}
	status, ended := 0, 0
	for {
		var waitStatus unix.WaitStatus
		reaped, err := unix.Wait4(-1, &waitStatus, 0, nil)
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
		if limit := endedOnLimit(waitStatus); limit != 0 && ended == 0 {
			ended = limit
			_, _ = fmt.Fprintf(stderr, "limit-exec: process %d ended on its %s limit\n", reaped, limitName(limit))
		}
	}
}

// endedOnLimit answers which limit ended a reaped process, 0 for none: SIGXCPU at the soft CPU
// limit, SIGXFSZ at the file limit. git catches neither, so it never reaches the hard CPU limit;
// a SIGKILL is no limit's (the kernel's out-of-memory killer, the server's group kill).
func endedOnLimit(status unix.WaitStatus) int {
	if !status.Signaled() {
		return 0
	}
	switch status.Signal() { //nolint:exhaustive // every other signal is no limit's
	case unix.SIGXCPU:
		return ExitCPULimit
	case unix.SIGXFSZ:
		return ExitFileLimit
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

// shell is the C program that sets the address-space limit and becomes git: the server image's
// busybox sh (Alpine).
const shell = "/bin/sh"

// addressSpaceScript sets the address-space limit, given in KiB as $0, and becomes the program,
// with no variable of the shell's own (PWD, OLDPWD, SHLVL) added to the environment it was given
// (B111's list of what git gets).
const addressSpaceScript = `unset PWD OLDPWD SHLVL; ulimit -v "$0" && exec "$@"`

// limitChild sets the limits on the current process and replaces it with the program: the limits
// hold for the program and every process it starts. It returns only on failure. The file, CPU,
// descriptor and core limits are set here; the address-space limit is set by sh, single-threaded
// C, right before it becomes the program: under that limit no Go runtime may run, whose threads
// map memory at any time and crash on a limit below what they already reserved (a small P's
// limit is near that).
func limitChild(limits Limits, command []string) error {
	program, err := exec.LookPath(command[0])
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
		// No core dump: SIGXCPU and SIGXFSZ dump core by default, into the scratch repository and
		// past the file limit, which does not bind a dump.
		{unix.RLIMIT_CORE, unix.Rlimit{}},
	} {
		if err := unix.Setrlimit(limit.resource, &limit.value); err != nil {
			return fmt.Errorf("limit-exec: set limit %d: %w", limit.resource, err)
		}
	}
	kibibytes := strconv.FormatInt(limits.AddressBytes/1024, 10)
	arguments := append([]string{"sh", "-c", addressSpaceScript, kibibytes, program}, command[1:]...)
	err = syscall.Exec(shell, arguments, syscall.Environ()) //nolint:gosec // G204: the image's sh, for the server's own git
	return fmt.Errorf("limit-exec: exec %s for the address-space limit (the image needs it): %w", shell, err)
}

// fixed is a limit whose soft and hard values are equal; ParseLimitExec admits positive values only.
func fixed(value int64) unix.Rlimit {
	return unix.Rlimit{Cur: uint64(value), Max: uint64(value)} //nolint:gosec // G115: positive
}
