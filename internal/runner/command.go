//go:build linux

package runner

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/govengers/builder/internal/runner/protocol"
)

// command is the job's command once started.
type command struct {
	pid       int
	startedAt time.Time
	output    *os.File // the read end of the pipe its standard output and error share
	unraised  error    // why the kernel does not take it before the runner, nil when it does (OOMScore)
}

// noCommand is the pid reapAll looks for when no command runs; no process has it.
const noCommand = 0

// start runs the job's command in its own process group with the container's environment plus
// the job's. syscall.ForkExec, not os/exec: the runner reaps every child itself with wait4(-1),
// which would take the status from under os/exec's Wait. An error means execve did not happen.
func start(score *OOMScore, job protocol.Job, directory string, containerEnvironment []string) (*command, error) {
	environment := mergeEnvironment(containerEnvironment, job.Environment)
	program, err := findExecutable(job.Command[0], directory, environment)
	if err != nil {
		return nil, err
	}
	input, err := os.Open(os.DevNull)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", os.DevNull, err)
	}
	defer func() { _ = input.Close() }() // the child holds its own copy
	readEnd, writeEnd, err := os.Pipe()
	if err != nil {
		return nil, fmt.Errorf("create the output pipe: %w", err)
	}
	// the caller keeps this thread (loop.run), so the mask emptied here is the one ForkExec copies
	if err := unblockAll(); err != nil {
		_ = readEnd.Close()
		_ = writeEnd.Close()
		return nil, fmt.Errorf("unblock the command's signals: %w", err)
	}
	pid, unraised, err := score.raised(func() (int, error) {
		return syscall.ForkExec(program, job.Command, &syscall.ProcAttr{ //nolint:gosec // G204: running the job's command is the runner's purpose
			Dir:   directory,
			Env:   environment,
			Files: []uintptr{input.Fd(), writeEnd.Fd(), writeEnd.Fd()},
			Sys:   &syscall.SysProcAttr{Setpgid: true},
		})
	})
	startedAt := time.Now()
	_ = writeEnd.Close() // only the command's processes may hold the write end, so their end is its EOF
	if err != nil {
		_ = readEnd.Close()
		return nil, fmt.Errorf("start %s: %w", job.Command[0], err)
	}
	return &command{pid: pid, startedAt: startedAt, output: readEnd, unraised: unraised}, nil
}

// signal sends a signal to the command's process group and to the command itself, which may have
// left the group; a process that is gone is no failure.
func (c *command) signal(signal syscall.Signal) {
	_ = syscall.Kill(-c.pid, signal) // ESRCH: the group is gone
	_ = syscall.Kill(c.pid, signal)  // ESRCH: the command is gone
}

// mergeEnvironment adds the job's variables to the container's; a job's variable replaces the
// container's of the same name.
func mergeEnvironment(container, job []string) []string {
	byJob := make(map[string]bool, len(job))
	for _, variable := range job {
		name, _, _ := strings.Cut(variable, "=")
		byJob[name] = true
	}
	merged := make([]string, 0, len(container)+len(job))
	for _, variable := range container {
		name, _, _ := strings.Cut(variable, "=")
		if !byJob[name] {
			merged = append(merged, variable)
		}
	}
	return append(merged, job...)
}

var errNotFound = errors.New("executable file not found in $PATH")

// findExecutable resolves the command's name the way a shell does, with the command's own PATH,
// not the runner's.
func findExecutable(name, directory string, environment []string) (string, error) {
	if strings.Contains(name, "/") {
		return name, nil
	}
	path := ""
	for _, variable := range environment {
		if value, found := strings.CutPrefix(variable, "PATH="); found {
			path = value
		}
	}
	for _, entry := range filepath.SplitList(path) {
		if entry == "" {
			entry = "."
		}
		candidate := filepath.Join(entry, name)
		if filepath.IsAbs(candidate) {
			if isExecutableFile(candidate) {
				return candidate, nil
			}
			continue
		}
		// A relative entry is looked up below the job's directory, but answered relative, as a
		// shell does: the child's execve resolves it after its chdir. The directory is the
		// descriptor's path (/proc/self/fd/<n>, B130), which close-on-exec takes away before an
		// interpreter opens a script found there.
		if isExecutableFile(filepath.Join(directory, candidate)) {
			return "./" + candidate, nil
		}
	}
	return "", fmt.Errorf("%s: %w", name, errNotFound)
}

func isExecutableFile(path string) bool {
	info, err := os.Stat(path)
	return err == nil && info.Mode().IsRegular() && info.Mode().Perm()&0o111 != 0
}

// reaped is what one reapAll collected.
type reaped struct {
	count         int
	commandEnded  bool
	commandStatus syscall.WaitStatus
}

// waitFunction is wait4(-1, WNOHANG) as reapAll uses it; tests give it a sequence.
type waitFunction func() (pid int, status syscall.WaitStatus, err error)

func waitForAnyChild() (int, syscall.WaitStatus, error) {
	var status syscall.WaitStatus
	pid, err := syscall.Wait4(-1, &status, syscall.WNOHANG, nil)
	return pid, status, err
}

// reapAll collects every child that has ended, the job's orphans included, and reports the
// command's status when the command is among them. The command's status is taken once, at its
// own end: a later process of the job may be given the same pid and end within the same call. A
// child reported stopped made itself the runner's tracee (PTRACE_TRACEME) and is never an end: it
// is detached and keeps its stop signal, so it stays stopped like any stopped command (B87). The
// detach is sure for the command only, whose tracer is the loop's thread that started it. An
// orphan adopted by the runner has as tracer the thread it was reparented to (the leader of PID
// 1), in general not the loop's, so its detach fails (ESRCH) and it stays trace-stopped until
// the kill after the command's end.
func reapAll(commandPID int, wait waitFunction) reaped {
	var result reaped
	for {
		pid, status, err := wait()
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		if err != nil || pid <= 0 {
			return result
		}
		if status.Stopped() {
			detach(pid, status.StopSignal())
			continue
		}
		if !status.Exited() && !status.Signaled() {
			continue
		}
		result.count++
		if pid == commandPID && !result.commandEnded {
			result.commandEnded, result.commandStatus = true, status
		}
	}
}

// detach ends the trace a child put itself under and hands it its stop signal back. Only the
// tracer thread may detach: for the command the thread that started it, so the loop stays on
// its thread (eventLoop.run).
func detach(pid int, signal syscall.Signal) {
	_, _, _ = syscall.RawSyscall6(syscall.SYS_PTRACE, syscall.PTRACE_DETACH, uintptr(pid), 0, uintptr(signal), 0, 0) // ESRCH: it ended meanwhile, its end comes next
}
