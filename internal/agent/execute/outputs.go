package execute

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

// The sandbox's directories of the agent's (B123), beside its workspace: inputs is mounted
// read-only at /opt/builder/inputs, outputs read-write at /opt/builder/outputs; both go with the
// sandbox's release.
const (
	inputsDirectory  = "inputs"
	outputsDirectory = "outputs"
)

// Input is one file the agent places into a sandbox's inputs before the job (B123): Name its name
// there, one clean path component; Path the file on the host, the agent's own (a unit's binary in
// the build's bin/, the build's plan).
type Input struct {
	Name string
	Path string
}

// placeInputs puts every input into the inputs directory: a hard link where the file system
// allows, else a copy with the file's permissions, so a test binary stays executable. It answers
// how many it had to copy: a host that copies every input costs a build's binaries again per unit.
func placeInputs(directory string, inputs []Input) (int, error) {
	if len(inputs) == 0 {
		return 0, nil
	}
	root, err := os.OpenRoot(directory) // the copy's target, beneath the inputs; os.Root cannot link from outside it
	if err != nil {
		return 0, err
	}
	defer func() { _ = root.Close() }()
	copied := 0
	for _, input := range inputs {
		if !cleanInputName(input.Name) {
			return copied, fmt.Errorf("the input name %q is not one clean path component", input.Name)
		}
		if os.Link(input.Path, filepath.Join(directory, input.Name)) == nil {
			continue
		}
		if err := copyInput(root, input); err != nil { // another file system, or no right to link
			return copied, fmt.Errorf("the input %q: %w", input.Name, err)
		}
		copied++
	}
	return copied, nil
}

// cleanInputName says whether name is one clean path component without control bytes: not empty,
// not `.` or `..`, no `/`.
func cleanInputName(name string) bool {
	if name == "" || name == "." || strings.ContainsRune(name, '/') || !filepath.IsLocal(name) {
		return false
	}
	for _, character := range name {
		if character < 0x20 || character == 0x7f {
			return false
		}
	}
	return true
}

func copyInput(root *os.Root, input Input) error {
	source, err := os.Open(input.Path)
	if err != nil {
		return err
	}
	defer func() { _ = source.Close() }()
	information, err := source.Stat()
	if err != nil {
		return err
	}
	if !information.Mode().IsRegular() {
		return errors.New("not a regular file")
	}
	target, err := root.OpenFile(input.Name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, information.Mode().Perm())
	if err != nil {
		return err
	}
	_, err = io.Copy(target, source)
	return errors.Join(err, target.Close())
}

// The errors of CopyOutputs. ErrOutputsTooLarge and ErrOutputsTooMany are the job's outputs over
// their bounds; ErrOutputsUnreadable is the job's outputs that the agent cannot read (a mode the job
// set, a nesting past what a path can name): all three are the job's own doing, while any other
// error is the agent's (its disk, its directory).
var (
	ErrOutputsTooLarge   = errors.New("the outputs exceed their bound of bytes")
	ErrOutputsTooMany    = errors.New("the outputs exceed their bound of entries")
	ErrOutputsUnreadable = errors.New("the outputs cannot be read")
)

// OutputBounds bound a copy of a sandbox's outputs (B123): Bytes the bytes of their files, Entries
// the entries walked, files, directories and skipped entries alike. A build's are
// UNIT_OUTPUTS_MAXIMUM_GIBIBYTES and 100 000 entries, a unit's 16 MiB and 1 000.
type OutputBounds struct {
	Bytes   int64
	Entries int
}

// Output is one file CopyOutputs copied: its path below the outputs, its size and the sha256 of
// its bytes as copied.
type Output struct {
	Name   string
	Size   int64
	SHA256 string
}

// outputsBatch is how many entries of one directory a copy of outputs lists at a time.
const outputsBatch = 256

// CopyOutputs copies what a job left in its sandbox's outputs (Result.Outputs) into into, after
// `exited` and before the release (B123), and answers what it copied, at most bounds.Entries
// outputs. The content is the job's own, never a proof of anything:
//   - only regular files are copied; every link, device, socket and named pipe is skipped unopened,
//     and the walk never leaves the outputs (an os.Root on each side);
//   - a file is opened without following a link and without blocking (a named pipe swapped in after
//     the listing), and copied only once the open file proves regular;
//   - the bytes are counted as they are copied, never from a stat, and the entries as they are
//     listed, a directory a batch at a time, with one copy buffer, so the copy stops with
//     ErrOutputsTooLarge or ErrOutputsTooMany the moment either sum passes its bound, in bounded
//     memory;
//   - ctx's end stops it.
//
// A copied file is the agent's, read-only: 0o550 for a source with an execute bit (a test binary,
// hard-linked into units' inputs later), else 0o440. into is created; what was copied before an
// error stays in it for the caller to remove.
func CopyOutputs(ctx context.Context, from, into string, bounds OutputBounds) ([]Output, error) {
	if bounds.Bytes < 0 || bounds.Entries < 0 {
		return nil, errors.New("copy outputs: negative bounds")
	}
	source, err := os.OpenRoot(from)
	if err != nil {
		return nil, err
	}
	defer func() { _ = source.Close() }()
	if err := os.MkdirAll(into, 0o750); err != nil {
		return nil, err
	}
	target, err := os.OpenRoot(into)
	if err != nil {
		return nil, err
	}
	defer func() { _ = target.Close() }()
	copying := &outputCopy{ctx: ctx, source: source, target: target, bytesLeft: bounds.Bytes, entriesLeft: bounds.Entries, buffer: make([]byte, 64<<10)}
	return copying.copied, copying.walk()
}

// outputCopy is one CopyOutputs walk.
type outputCopy struct {
	ctx         context.Context //nolint:containedctx // one walk's: it lives exactly as long as the call
	source      *os.Root
	target      *os.Root
	bytesLeft   int64
	entriesLeft int
	buffer      []byte
	copied      []Output
}

// walk lists the outputs depth first, one directory open at a time: the directories still to list
// wait as names, at most as many as the entry bound allows.
func (c *outputCopy) walk() error {
	pending := []string{"."}
	for len(pending) > 0 {
		name := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		directories, err := c.directory(name)
		if err != nil {
			return err
		}
		pending = append(pending, directories...)
	}
	return nil
}

// directory copies the files of one directory and answers its subdirectories, made in the target.
func (c *outputCopy) directory(name string) ([]string, error) {
	directory, err := c.source.OpenFile(name, os.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, jobFault(err)
	}
	defer func() { _ = directory.Close() }()
	var subdirectories []string
	for {
		if err := c.ctx.Err(); err != nil {
			return nil, err
		}
		entries, err := directory.ReadDir(outputsBatch)
		for _, entry := range entries {
			subdirectory, err := c.entry(name, entry)
			if err != nil {
				return nil, err
			}
			if subdirectory != "" {
				subdirectories = append(subdirectories, subdirectory)
			}
		}
		if errors.Is(err, io.EOF) {
			return subdirectories, nil
		}
		if err != nil {
			return nil, jobFault(err)
		}
	}
}

// entry counts one listed entry against the bound and copies it: a regular file is copied, a
// directory made in the target and answered, anything else skipped unopened.
func (c *outputCopy) entry(directory string, entry os.DirEntry) (string, error) {
	path := filepath.Join(directory, entry.Name())
	if c.entriesLeft == 0 {
		return "", fmt.Errorf("%w: past %s", ErrOutputsTooMany, filepath.ToSlash(path))
	}
	c.entriesLeft--
	switch {
	case entry.IsDir():
		if err := c.target.Mkdir(path, 0o750); err != nil {
			return "", nestingFault(err)
		}
		return path, nil
	case entry.Type().IsRegular():
		return "", c.file(path)
	}
	return "", nil // a link, a device, a socket or a pipe: skipped, never opened
}

func (c *outputCopy) file(name string) error {
	source, err := c.source.OpenFile(name, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if errors.Is(err, syscall.ELOOP) {
		return nil // swapped for a link since the listing: skipped, as the listing would have
	}
	if err != nil {
		return jobFault(err)
	}
	defer func() { _ = source.Close() }()
	information, err := source.Stat()
	if err != nil {
		return jobFault(err)
	}
	if !information.Mode().IsRegular() {
		return nil // swapped for a pipe or a device since the listing: skipped, never read
	}
	// os.Root resolves a link inside the root itself, O_NOFOLLOW or not on some systems: the name
	// must still be that very regular file, not a link to one.
	if listed, err := c.source.Lstat(name); err != nil || !listed.Mode().IsRegular() || !os.SameFile(listed, information) {
		return nil
	}
	mode := os.FileMode(0o440)
	if information.Mode().Perm()&0o111 != 0 {
		mode = 0o550
	}
	target, err := c.target.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
	if err != nil {
		return nestingFault(err)
	}
	digest := sha256.New()
	limit := c.bytesLeft // one byte past the bound proves it passed, without overflowing a bound of MaxInt64
	if limit < math.MaxInt64 {
		limit++
	}
	copied, err := io.CopyBuffer(io.MultiWriter(target, digest), &contextReader{ctx: c.ctx, reader: io.LimitReader(source, limit)}, c.buffer)
	err = errors.Join(err, target.Close())
	if err != nil {
		return err
	}
	if copied > c.bytesLeft {
		return fmt.Errorf("%w: %s passes it", ErrOutputsTooLarge, filepath.ToSlash(name))
	}
	c.bytesLeft -= copied
	c.copied = append(c.copied, Output{Name: filepath.ToSlash(name), Size: copied, SHA256: hex.EncodeToString(digest.Sum(nil))})
	return nil
}

// jobFault marks a failed read of the job's outputs as the job's doing (ErrOutputsUnreadable).
func jobFault(err error) error {
	return fmt.Errorf("%w: %w", ErrOutputsUnreadable, err)
}

// nestingFault marks a name too long for the target's path, which the job's nesting chose, as the
// job's doing; any other failure of the target is the agent's.
func nestingFault(err error) error {
	if errors.Is(err, syscall.ENAMETOOLONG) {
		return jobFault(err)
	}
	return err
}

// contextReader ends a read with its context's end.
type contextReader struct {
	ctx    context.Context //nolint:containedctx // one copy's: it lives exactly as long as the read
	reader io.Reader
}

func (r *contextReader) Read(data []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.reader.Read(data)
}
