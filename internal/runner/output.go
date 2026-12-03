//go:build linux

package runner

import (
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/govengers/builder/internal/runner/protocol"
)

// outputChunk bounds one `output` frame; a pipe holds 64 KiB, so one read rarely brings more.
const outputChunk = 64 << 10

// pumpResult is how the drain ended: cut at its deadline with a writer left, or the connection
// broke under it.
type pumpResult struct {
	cut bool
	err error
}

// pumpOutput sends the command's output as `output` frames until the pipe's end, its read
// deadline, its close or a failed send, then delivers one result to the returned channel. The
// loop owns the read end and closes it.
func (r *Runner) pumpOutput(output *os.File) <-chan pumpResult {
	pumped := make(chan pumpResult, 1) // the one result never blocks the pump
	go func() {
		defer func() {
			if recovered := recover(); recovered != nil {
				pumped <- pumpResult{err: fmt.Errorf("output pump panicked: %v", recovered)}
			}
		}()
		pumped <- r.pump(output)
	}()
	return pumped
}

func (r *Runner) pump(output *os.File) pumpResult {
	buffer := make([]byte, outputChunk)
	for {
		count, readErr := output.Read(buffer)
		if count > 0 {
			if err := r.send(protocol.Output(append([]byte(nil), buffer[:count]...))); err != nil {
				return pumpResult{err: err}
			}
		}
		switch {
		case readErr == nil:
		case errors.Is(readErr, io.EOF):
			return pumpResult{}
		case errors.Is(readErr, os.ErrDeadlineExceeded):
			return pumpResult{cut: true}
		default:
			// a closed read end (endEverything) or a failed read: either way nothing more is drained
			return pumpResult{cut: true}
		}
	}
}
