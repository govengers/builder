package execute

import (
	"context"
	"os"
	"time"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/datadir"
	"github.com/govengers/builder/internal/imagecache"
	"github.com/govengers/builder/internal/runner/protocol"
)

// Shortened sets the bounds the tests cannot wait for: the wait for `started` and a release's
// backoff.
func Shortened(options Options, start, backoff time.Duration) Options {
	options.startTimeout, options.releaseBackoff = start, backoff
	return options
}

// WithRemoval replaces the removal of a sandbox's directory.
func WithRemoval(options Options, remove func(path string) error) Options {
	options.removeTree = remove
	return options
}

// WithSlowStart sets the length from which a container's start is said.
func WithSlowStart(options Options, slow time.Duration) Options {
	options.slowStart = slow
	return options
}

// WithHost replaces the host's boot number and its syncfs (B177).
func WithHost(options Options, bootID func() (string, error), syncFilesystem func(*os.File) error) Options {
	options.bootID, options.syncFilesystem = bootID, syncFilesystem
	return options
}

// HoldSandbox holds a sandbox as an execution under way does.
func HoldSandbox(executor *Executor) { executor.newSandbox(uuid.New()) }

// WithSpace replaces the look at a volume's space and how often a command's volumes are looked at.
func WithSpace(options Options, look func(directory string) (datadir.Space, error), every time.Duration) Options {
	options.spaceOf, options.diskLook = look, every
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
	copying, err := newOutputCopy(ctx, from, into, OutputBounds{Bytes: 1 << 20, Entries: 10}, nil)
	if err != nil {
		return nil, err
	}
	defer copying.close()
	err = copying.file(&outputDirectory{}, name)
	return copying.copied, err
}

// CopyOutputDirectory lists one named entry of from as CopyOutputs does for a listed directory:
// the defences against a directory swapped since the listing.
func CopyOutputDirectory(ctx context.Context, from, into, name string) error {
	copying, err := newOutputCopy(ctx, from, into, OutputBounds{Bytes: 1 << 20, Entries: 10}, nil)
	if err != nil {
		return err
	}
	defer copying.close()
	_, err = copying.directory((&outputDirectory{}).child(name))
	return err
}

// CopyOutputsFailing is CopyOutputs whose opens of the source fail with fault where fails says so:
// the agent's own faults, which no job can cause.
func CopyOutputsFailing(ctx context.Context, from, into string, fails func(name string) bool, fault error) ([]Output, error) {
	copying, err := newOutputCopy(ctx, from, into, OutputBounds{Bytes: 1 << 20, Entries: 100}, nil)
	if err != nil {
		return nil, err
	}
	defer copying.close()
	open := copying.open
	copying.open = func(name string, flag int) (*os.File, error) {
		if fails(name) {
			return nil, &os.PathError{Op: "openat", Path: name, Err: fault}
		}
		return open(name, flag)
	}
	err = copying.walk()
	return copying.copied, err
}

// CopyOutputsFaulted is CopyOutputs whose step on the target ("into", "mkdir", "create" or
// "write") fails with fault: the agent's own disk.
func CopyOutputsFaulted(ctx context.Context, from, into, step string, fault error) error {
	copying, err := newOutputCopy(ctx, from, into, OutputBounds{Bytes: 1 << 20, Entries: 100}, func(at string) error {
		if at == step {
			return &os.PathError{Op: step, Path: into, Err: fault}
		}
		return nil
	})
	if err != nil {
		return err
	}
	defer copying.close()
	return copying.walk()
}

// JobFault and DiskFull are the copy's split of a failure between the job and the agent.
var (
	JobFault = jobFault
	DiskFull = diskFull
)

// Discard is the sweep's removal of one cache directory.
var Discard = (*Executor).discard

// PlaceInputs places inputs into directory as a sandbox's preparation does.
func PlaceInputs(directory string, inputs []Input) error {
	_, err := placeInputs(directory, inputs)
	return err
}

// LoadSince is the difference of two readings of a cgroup.

// Neighbourhood is the executor's count of the executions under way.
type Neighbourhood struct{ neighbourhood }

// Enter and Watch are its enter and watch.
func (n *Neighbourhood) Enter() func()     { return n.enter() }
func (n *Neighbourhood) Watch() func() int { return n.watch() }

// ClaimEviction claims an image's caches of a project as a cleanup beside does.
func ClaimEviction(e *Executor, project uuid.UUID, name string) (func(), bool) {
	return e.cacheUses.ClaimEviction(imagecache.Key(project, name))
}
