//go:build linux

package runner

import (
	"errors"
	"io"
	"os"
	"syscall"

	"github.com/govengers/builder/internal/runner/protocol"
)

// IgnoreInKernel is what the runner's starter does to it in the signals' test.
var IgnoreInKernel = ignoreInKernel

// Break closes the score's file, so no write of it takes.
func (s *OOMScore) Break() error { return s.file.Close() }

// StartAndRead starts command as the runner starts a job's, and returns its output once it has
// ended.
func StartAndRead(score *OOMScore, command ...string) (string, error) {
	started, err := start(score, protocol.Job{Command: command}, ".", os.Environ())
	if err != nil {
		return "", err
	}
	output, err := io.ReadAll(started.output)
	_, waitErr := syscall.Wait4(started.pid, nil, 0, nil)
	return string(output), errors.Join(started.unraised, err, waitErr, started.output.Close())
}
