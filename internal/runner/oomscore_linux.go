//go:build linux

package runner

import (
	"errors"
	"fmt"
	"os"
	"sync"
)

// jobsOOMScore is the `oom_score_adj` the job's command starts with, the kernel's highest.
const jobsOOMScore = "1000"

// OOMScore is the runner's own `oom_score_adj`, held open for writing. It makes the job's
// processes the kernel's first choice when the sandbox is out of memory: a runner killed with
// them leaves no counter to read, and the runtime's word of the kill does not always come (B88).
// The command inherits the value at its fork, so the runner carries it for that moment: writing
// it to the started command instead misses what the command forks at once, and is refused while
// the command is still as non-dumpable as the runner.
type OOMScore struct {
	mutex    sync.Mutex // one fork at a time under the raised value
	file     *os.File
	own      []byte // the value the runner was started with
	unopened error
}

// openOOMScore opens the file, which a non-dumpable process no longer can (B87). A failure is
// told at the job's start: the job runs without.
func openOOMScore() *OOMScore {
	file, err := os.OpenFile("/proc/self/oom_score_adj", os.O_RDWR, 0)
	if err != nil {
		return &OOMScore{unopened: err}
	}
	own := make([]byte, 16) // "-1000\n" at the longest
	length, err := file.Read(own)
	if err != nil {
		return &OOMScore{unopened: errors.Join(err, file.Close())}
	}
	return &OOMScore{file: file, own: own[:length]}
}

// raised forks under the job's value and takes the runner's own back. unraised says what of the
// two did not happen; it fails neither the fork nor the job. A nil OOMScore only forks.
func (s *OOMScore) raised(fork func() (int, error)) (pid int, unraised, err error) {
	if s == nil {
		pid, err = fork()
		return pid, nil, err
	}
	if s.unopened != nil {
		pid, err = fork()
		return pid, fmt.Errorf("the job is not killed before the runner: %w", s.unopened), err
	}
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if _, writeErr := s.file.WriteAt([]byte(jobsOOMScore), 0); writeErr != nil {
		pid, err = fork()
		return pid, fmt.Errorf("the job is not killed before the runner: %w", writeErr), err
	}
	pid, err = fork()
	if _, writeErr := s.file.WriteAt(s.own, 0); writeErr != nil {
		unraised = fmt.Errorf("the runner stays as likely to be killed as the job: %w", writeErr)
	}
	return pid, unraised, err
}
