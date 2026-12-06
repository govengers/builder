package execute

import (
	"context"
	"os"
	"time"

	"github.com/google/uuid"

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

// WithFailingLog makes every run's log fail: its writes with writeErr, its durable close with
// closeErr, each when not nil; what it holds stays the real file's.
func WithFailingLog(options Options, writeErr, closeErr error) Options {
	options.openLog = func(run uuid.UUID) (logFile, error) {
		writer, err := options.Logs.Create(run)
		if err != nil {
			return nil, err
		}
		return &failingLog{logFile: writer, writeErr: writeErr, closeErr: closeErr}, nil
	}
	return options
}

type failingLog struct {
	logFile
	writeErr, closeErr error
}

func (f *failingLog) Write(data []byte) (int, error) {
	if f.writeErr != nil {
		return 0, f.writeErr
	}
	return f.logFile.Write(data)
}

func (f *failingLog) CloseDurably() error {
	err := f.logFile.CloseDurably()
	if f.closeErr != nil {
		return f.closeErr
	}
	return err
}

// OnDiedTaken tells taken when the supervision takes a die event before `exited`.
func OnDiedTaken(options Options, taken func()) Options {
	options.diedTaken = taken
	return options
}

// DirectoryMade is the seam between a run's directory and its temporary file.
var DirectoryMade = &directoryMade

// CopyInput copies an input into directory as placeInputs does where it cannot link.
func CopyInput(directory string, input Input) error {
	root, err := os.OpenRoot(directory)
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	return copyInput(root, input)
}

// CopyOutputFile copies one named entry of from into into as CopyOutputs does for a listed file:
// the defences against an entry swapped since the listing.
func CopyOutputFile(ctx context.Context, from, into, name string) ([]Output, error) {
	source, err := os.OpenRoot(from)
	if err != nil {
		return nil, err
	}
	defer func() { _ = source.Close() }()
	target, err := os.OpenRoot(into)
	if err != nil {
		return nil, err
	}
	defer func() { _ = target.Close() }()
	copying := &outputCopy{ctx: ctx, source: source, target: target, bytesLeft: 1 << 20, entriesLeft: 10, buffer: make([]byte, 64<<10)}
	err = copying.file(name)
	return copying.copied, err
}
