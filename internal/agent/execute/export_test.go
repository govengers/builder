package execute

import (
	"time"

	"github.com/govengers/builder/internal/runner/protocol"
)

// Shortened sets the bounds the tests cannot wait for: the wait for `started` and a release's
// backoff.
func Shortened(options Options, start, backoff time.Duration) Options {
	options.startTimeout, options.releaseBackoff = start, backoff
	return options
}

// SetDecode replaces the session's decoding of the runner's frames.
func (s *Session) SetDecode(decode func(frame protocol.Frame) (protocol.Message, error)) {
	s.decode = decode
}

// SetAccepted runs accepted before Accept publishes the runner's connection.
func (s *Session) SetAccepted(accepted func()) { s.accepted = accepted }

// SyncDirectory is the seam of the directory syncs of the run's files.
var SyncDirectory = &syncDirectory
