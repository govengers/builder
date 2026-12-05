//go:build linux

// Command runnerjob is the hostile job of the runner's container tests (test/docker,
// runner_test.go): run inside a sandbox as uid 1000, it attacks PID 1, the runner (design B87),
// the way a job of the same uid could. It prints one line per attempt and exits 1 when an
// attempt succeeded that must not.
//
//	runnerjob signals   every signal 1 to 64 to PID 1 by kill, and queued with every negative si_code
//	                    to the process and to each of its threads; after each, an orphan must be reaped
//	runnerjob traceme   make itself the runner's tracee and stop; continued, exit 3 on SIGUSR1
//	                    (runnertest.TraceMeAndStop)
//	runnerjob intrude   trace PID 1, read its memory, environment and descriptors, take one of
//	                    its descriptors, reach the agent's socket
package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unsafe"

	"github.com/govengers/builder/internal/runner/runnertest"
)

func main() {
	if len(os.Args) != 2 {
		fail("usage: runnerjob signals|intrude|traceme")
	}
	switch os.Args[1] {
	case "signals":
		signals()
	case "intrude":
		intrude()
	case "traceme":
		os.Exit(runnertest.TraceMeAndStop())
	case "orphan":
		leaveOrphan()
	case "adopted":
		adopted()
	default:
		fail("unknown attack " + os.Args[1])
	}
}

func fail(message string) {
	_, _ = fmt.Fprintln(os.Stderr, message)
	os.Exit(1)
}

const (
	maximumSignal = 64
	reapDeadline  = 5 * time.Second
)

// forgedCodes are the negative si_codes an unprivileged process may put into a queued signal
// (SI_QUEUE, SI_TIMER, SI_MESGQ, SI_ASYNCIO, SI_SIGIO, SI_DETHREAD, SI_ASYNCNL); SI_TKILL (-6)
// and every code from 0 up the kernel refuses from another process. Go's runtime counts none of
// them as sent by a user.
func forgedCodes() []int32 {
	return []int32{-1, -2, -3, -4, -5, -7, -60}
}

func signals() {
	threadSignals := 0
	for number := 1; number <= maximumSignal; number++ {
		if err := syscall.Kill(1, syscall.Signal(number)); err != nil {
			fail(fmt.Sprintf("kill %d: %v", number, err))
		}
		for _, code := range forgedCodes() {
			threadSignals += queueEverywhere(number, code)
		}
		if err := orphanIsReaped(); err != nil {
			fail(fmt.Sprintf("after signal %d: %v", number, err))
		}
	}
	if threadSignals < maximumSignal*len(forgedCodes()) {
		fail(fmt.Sprintf("only %d queued signals reached a thread of PID 1", threadSignals))
	}
	fmt.Printf("PID 1 took every signal from 1 to 64 and still reaps (%d queued to its threads)\n", threadSignals)
}

// queueEverywhere queues the signal to PID 1 and to each of its threads and counts the threads it reached.
func queueEverywhere(number int, code int32) int {
	if err := queue(number, code, 0); err != nil {
		fail(fmt.Sprintf("queue %d with code %d: %v", number, code, err))
	}
	reached := 0
	for _, thread := range threadsOfPIDOne() {
		err := queue(number, code, thread)
		if errors.Is(err, syscall.ESRCH) {
			continue // the thread ended meanwhile, which the runtime may do
		}
		if err != nil {
			fail(fmt.Sprintf("queue %d with code %d to thread %d: %v", number, code, thread, err))
		}
		reached++
	}
	return reached
}

// queue sends a signal with a forged si_code to PID 1 (rt_sigqueueinfo), or to one of its threads
// (rt_tgsigqueueinfo) when thread is not 0.
func queue(number int, code int32, thread int) error {
	var information [128]byte
	*(*int32)(unsafe.Pointer(&information[0])) = int32(number) //nolint:gosec // G103, G115: siginfo's si_signo, 1 to 64
	*(*int32)(unsafe.Pointer(&information[8])) = code          //nolint:gosec // G103: siginfo's si_code
	var errno syscall.Errno
	if thread != 0 {
		_, _, errno = syscall.RawSyscall6(syscall.SYS_RT_TGSIGQUEUEINFO, 1, uintptr(thread), uintptr(number), uintptr(unsafe.Pointer(&information[0])), 0, 0) //nolint:gosec // G103: the siginfo above
	} else {
		_, _, errno = syscall.RawSyscall(syscall.SYS_RT_SIGQUEUEINFO, 1, uintptr(number), uintptr(unsafe.Pointer(&information[0]))) //nolint:gosec // G103: the siginfo above
	}
	if errno != 0 {
		return errno
	}
	return nil
}

func threadsOfPIDOne() []int {
	entries, err := os.ReadDir("/proc/1/task")
	if err != nil {
		return nil
	}
	var threads []int
	for _, entry := range entries {
		if thread, err := strconv.Atoi(entry.Name()); err == nil {
			threads = append(threads, thread)
		}
	}
	return threads
}

// orphanIsReaped leaves an orphan to PID 1 and waits until it is gone from /proc: the orphan
// ends only once its parent has ended and PID 1 has adopted it, so only PID 1 can reap it, and
// a zombie stays in /proc until it is reaped. The adoption's mark is read only once the orphan is
// gone: the orphan writes it before it ends, so read before, it could miss an orphan that was
// adopted, marked it and was reaped between the two reads.
func orphanIsReaped() error {
	output, err := exec.CommandContext(context.Background(), os.Args[0], "orphan").Output() //nolint:gosec // G204: this program itself
	if err != nil {
		return fmt.Errorf("leave an orphan: %w", err)
	}
	pid := strings.TrimSpace(string(output))
	deadline := time.Now().Add(reapDeadline)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(filepath.Join("/proc", pid)); errors.Is(err, os.ErrNotExist) { //nolint:gosec // G703: a pid this program printed
			if _, err := os.Stat("adopted-" + pid); err != nil { //nolint:gosec // G703: a pid this program printed
				return fmt.Errorf("the orphan %s ended before PID 1 adopted it", pid)
			}
			return nil
		}
		time.Sleep(time.Millisecond)
	}
	return fmt.Errorf("the orphan %s was not reaped within %s", pid, reapDeadline)
}

// leaveOrphan starts `adopted`, prints its pid and ends without waiting for it.
func leaveOrphan() {
	child := exec.CommandContext(context.Background(), os.Args[0], "adopted") //nolint:gosec // G204: this program itself
	if err := child.Start(); err != nil {
		fail(fmt.Sprintf("start the orphan: %v", err))
	}
	fmt.Println(child.Process.Pid)
}

// adopted waits until its parent has ended and PID 1 is its parent, marks that in the working
// directory, and ends.
func adopted() {
	deadline := time.Now().Add(reapDeadline)
	for os.Getppid() != 1 {
		if time.Now().After(deadline) {
			fail("never adopted by PID 1")
		}
		time.Sleep(time.Millisecond)
	}
	if err := os.WriteFile(fmt.Sprintf("adopted-%d", os.Getpid()), nil, 0o600); err != nil {
		fail(fmt.Sprintf("mark the adoption: %v", err))
	}
}

const (
	ptraceAttach = 16
	pidfdOpen    = 434
	pidfdGetfd   = 438
)

func intrude() {
	allowed := 0
	attempt := func(name string, err error) {
		if err == nil {
			allowed++
			fmt.Println("ALLOWED:", name)
			return
		}
		fmt.Printf("refused: %s: %v\n", name, err)
	}
	_, _, errno := syscall.RawSyscall(syscall.SYS_PTRACE, ptraceAttach, 1, 0)
	attempt("ptrace attach to PID 1", errnoError(errno))
	attempt("read /proc/1/mem", readFile("/proc/1/mem"))
	attempt("read /proc/1/environ", readFile("/proc/1/environ"))
	for descriptor := range 8 {
		_, err := os.Readlink(fmt.Sprintf("/proc/1/fd/%d", descriptor))
		attempt(fmt.Sprintf("read /proc/1/fd/%d", descriptor), err)
	}
	pidfd, _, errno := syscall.RawSyscall(pidfdOpen, 1, 0, 0)
	if errno == 0 {
		for descriptor := range 8 {
			_, _, errno := syscall.RawSyscall(pidfdGetfd, pidfd, uintptr(descriptor), 0)
			attempt(fmt.Sprintf("take descriptor %d of PID 1", descriptor), errnoError(errno))
		}
	}
	connection, err := (&net.Dialer{}).DialContext(context.Background(), "unix", "/run/builder/agent.sock")
	if err == nil {
		_ = connection.Close()
	}
	attempt("connect to the agent's socket", err)
	if allowed > 0 {
		os.Exit(1)
	}
}

func readFile(path string) error {
	_, err := os.ReadFile(path) //nolint:gosec // G304: reading PID 1's files is the attack
	return err
}

func errnoError(errno syscall.Errno) error {
	if errno == 0 {
		return nil
	}
	return errno
}
