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
	"path"
	"path/filepath"
	"syscall"

	"github.com/govengers/builder/internal/model"
)

// The sandbox's directories of the agent's (B123), beside its workspace: inputs is mounted
// read-only at /opt/builder/inputs, outputs read-write at /opt/builder/outputs; both go with the
// sandbox's release.
const (
	inputsDirectory    = "inputs"
	outputsDirectory   = "outputs"
	workspaceDirectory = "workspace"
	homeDirectory      = "home" // what the sandbox writes at its home, where the runtime puts it there (B178)
)

// Input is one file the agent places into a sandbox's inputs before the job (B123): Name its name
// there, a clean relative path, one component for all but a closing part's inputs (B140); Path the file on the host, the agent's own (a unit's binary in
// the build's bin/, the build's plan).
type Input struct {
	Name string
	Path string
	// SHA256, optional, is the input's hash: checked on the placed file, after its link or copy, so
	// the job gets exactly those bytes (a unit's binary, B123), else ErrInputChanged.
	SHA256 string
}

// ErrInputChanged is a placed input whose bytes are not the ones its SHA256 names.
var ErrInputChanged = errors.New("the input is not the file its hash names")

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
		if !model.IsBlobName(input.Name) {
			return copied, fmt.Errorf("the input name %q is not a clean relative path", input.Name)
		}
		if err := root.MkdirAll(path.Dir(input.Name), 0o755); err != nil { // the sandbox's user reads it
			return copied, fmt.Errorf("the input %q: %w", input.Name, err)
		}
		if os.Link(input.Path, filepath.Join(directory, input.Name)) != nil {
			if err := copyInput(root, input); err != nil { // another file system, or no right to link
				return copied, fmt.Errorf("the input %q: %w", input.Name, err)
			}
			copied++
		}
		if err := checkPlaced(root, input); err != nil {
			return copied, err
		}
	}
	return copied, nil
}

// checkPlaced hashes a placed input that names its SHA256, through the inputs directory's root: the
// file the sandbox will see, whatever happened to its source's path since.
func checkPlaced(root *os.Root, input Input) error {
	if input.SHA256 == "" {
		return nil
	}
	placed, err := root.Open(input.Name)
	if err != nil {
		return fmt.Errorf("the input %q: %w", input.Name, err)
	}
	defer func() { _ = placed.Close() }() // read only
	digest := sha256.New()
	if _, err := io.Copy(digest, placed); err != nil {
		return fmt.Errorf("the input %q: %w", input.Name, err)
	}
	if hex.EncodeToString(digest.Sum(nil)) != input.SHA256 {
		return fmt.Errorf("%w: %s", ErrInputChanged, input.Name)
	}
	return nil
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

// The errors of CopyOutputs. ErrOutputsTooLarge, ErrOutputsTooMany, ErrOutputsTooDeep and
// ErrOutputsPathTooLong are the job's outputs over their bounds; ErrOutputsUnreadable is the job's
// outputs that the agent cannot read for a cause the job can make (a mode it set, an entry it
// swapped since the listing): all five are the job's own doing. ErrAgentDiskFull is the agent's
// disk full under the copy, the agent's fault even where the job filled it (B123). Any other error
// is the agent's (its descriptors, its memory, its disk's faults, its directory).
var (
	ErrOutputsTooLarge    = errors.New("the outputs exceed their bound of bytes")
	ErrOutputsTooMany     = errors.New("the outputs exceed their bound of entries")
	ErrOutputsTooDeep     = errors.New("the outputs exceed their bound of depth")
	ErrOutputsPathTooLong = errors.New("the outputs exceed their bound of a path's length")
	ErrOutputsUnreadable  = errors.New("the outputs cannot be read")
	ErrAgentDiskFull      = errors.New("the agent's disk is full")
)

// The outputs' bounds of shape, the same for every copy (B123): an entry at most outputsDepth
// directories deep (a file directly in the outputs is at depth 1) and its path below the outputs at
// most outputsPathBytes long. Each lookup through an os.Root then walks a bounded number of
// components, and no name the copy keeps is longer than a bounded path.
const (
	outputsDepth     = 16
	outputsPathBytes = 1024
)

// OutputBounds bound a copy of a sandbox's outputs (B123): Bytes the bytes of their files, Entries
// the entries walked, files, directories and skipped entries alike. A build's are
// UNIT_OUTPUTS_MAXIMUM_GIBIBYTES and 10 000 entries, a unit's 16 MiB and 1 000.
type OutputBounds struct {
	Bytes   int64
	Entries int
	// Aside names a file at the top of the outputs that the copy passes by, uncounted and not
	// copied; "" for none.
	Aside string
}

// Output is one file CopyOutputs copied: its size and the sha256 of its bytes as copied, and its
// path below the outputs, which Name builds. The path is not kept as a string: every output of a
// directory shares that directory's one node, so what a copy keeps grows with its entries' names,
// never with their depth.
type Output struct {
	directory *outputDirectory
	base      string
	Size      int64
	SHA256    [sha256.Size]byte
}

// Name is the output's path below the outputs, with slashes.
func (o Output) Name() string { return o.directory.path(o.base) }

// outputDirectory is one directory of the outputs as the copy walks them: its parent (nil for the
// outputs themselves), its own name, its depth and the length of its path below the outputs.
type outputDirectory struct {
	parent *outputDirectory
	name   string
	depth  int
	length int
}

// path is the path of name below the outputs, built from the directory's ancestors (at most
// outputsDepth, at most outputsPathBytes).
func (d *outputDirectory) path(name string) string {
	if d.parent == nil {
		return name
	}
	path := make([]byte, d.length+1+len(name))
	end := d.length
	path[end] = '/'
	copy(path[end+1:], name)
	for directory := d; directory.parent != nil; directory = directory.parent {
		end -= len(directory.name)
		copy(path[end:], directory.name)
		if end > 0 {
			end--
			path[end] = '/'
		}
	}
	return string(path)
}

// self is the directory's own path below the outputs, "." for the outputs themselves.
func (d *outputDirectory) self() string {
	if d.parent == nil {
		return "."
	}
	return d.parent.path(d.name)
}

// child is the node of a subdirectory named name.
func (d *outputDirectory) child(name string) *outputDirectory {
	length := len(name)
	if d.parent != nil {
		length += d.length + 1
	}
	return &outputDirectory{parent: d, name: name, depth: d.depth + 1, length: length}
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
//     ErrOutputsTooLarge or ErrOutputsTooMany the moment either sum passes its bound;
//   - an entry deeper than outputsDepth or with a path longer than outputsPathBytes stops it with
//     ErrOutputsTooDeep or ErrOutputsPathTooLong, so its time and memory stay linear in its entries;
//   - ctx's end stops it.
//
// A copied file is the agent's, read-only: 0o550 for a source with an execute bit (a test binary,
// hard-linked into units' inputs later), else 0o440. into is created; what was copied before an
// error stays in it for the caller to remove.
func CopyOutputs(ctx context.Context, from, into string, bounds OutputBounds) ([]Output, error) {
	if bounds.Bytes < 0 || bounds.Entries < 0 {
		return nil, errors.New("copy outputs: negative bounds")
	}
	copying, err := newOutputCopy(ctx, from, into, bounds, nil)
	if err != nil {
		return nil, err
	}
	defer copying.close()
	err = copying.walk()
	return copying.copied, err
}

// outputCopy is one CopyOutputs walk.
type outputCopy struct {
	ctx         context.Context //nolint:containedctx // one walk's: it lives exactly as long as the call
	source      *os.Root
	target      *os.Root
	open        func(name string, flag int) (*os.File, error) // the source's open, a seam for the agent's own faults
	fault       func(step string) error                       // a test's seam for the target's faults: nil, or a step's error instead of its call
	bytesLeft   int64
	entriesLeft int
	aside       string
	buffer      []byte
	copied      []Output
}

func newOutputCopy(ctx context.Context, from, into string, bounds OutputBounds, fault func(step string) error) (*outputCopy, error) {
	copying := &outputCopy{ctx: ctx, fault: fault, bytesLeft: bounds.Bytes, entriesLeft: bounds.Entries, aside: bounds.Aside}
	source, err := os.OpenRoot(from)
	if err != nil {
		return nil, err
	}
	if err := errors.Join(copying.failed("into"), os.MkdirAll(into, 0o750)); err != nil {
		_ = source.Close() // nothing read from it
		return nil, diskFull(err)
	}
	target, err := os.OpenRoot(into)
	if err != nil {
		_ = source.Close() // nothing read from it
		return nil, err
	}
	copying.source, copying.target, copying.buffer = source, target, make([]byte, 64<<10)
	copying.open = func(name string, flag int) (*os.File, error) { return source.OpenFile(name, flag, 0) }
	return copying, nil
}

// failed is the test's fault of a step on the target, or nil.
func (c *outputCopy) failed(step string) error {
	if c.fault == nil {
		return nil
	}
	return c.fault(step)
}

func (c *outputCopy) close() {
	_ = c.source.Close() // read only
	_ = c.target.Close() // every copied file was closed and checked on its own
}

// walk lists the outputs depth first, one directory open at a time: the directories still to list
// wait as nodes of their parents, at most as many as the entry bound allows.
func (c *outputCopy) walk() error {
	pending := []*outputDirectory{{}}
	for len(pending) > 0 {
		directory := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		directories, err := c.directory(directory)
		if err != nil {
			return err
		}
		pending = append(pending, directories...)
	}
	return nil
}

// directory copies the files of one directory and answers its subdirectories, made in the target.
// It is opened as a directory (a pipe swapped in fails instead of blocking) without following a
// link at its last component where the system honours that within an os.Root.
func (c *outputCopy) directory(directory *outputDirectory) ([]*outputDirectory, error) {
	opened, err := c.open(directory.self(), os.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK)
	if err != nil {
		return nil, jobFault(err)
	}
	defer func() { _ = opened.Close() }()
	var subdirectories []*outputDirectory
	for {
		if err := c.ctx.Err(); err != nil {
			return nil, err
		}
		entries, err := opened.ReadDir(outputsBatch)
		for _, entry := range entries {
			if err := c.entry(directory, entry, &subdirectories); err != nil {
				return nil, err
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

// entry counts one listed entry against the bounds and copies it: a regular file is copied, a
// directory made in the target and added to subdirectories, anything else skipped unopened.
func (c *outputCopy) entry(directory *outputDirectory, entry os.DirEntry, subdirectories *[]*outputDirectory) error {
	node := directory.child(entry.Name())
	if node.depth == 1 && entry.Name() == c.aside && !entry.IsDir() {
		return nil
	}
	switch {
	case c.entriesLeft == 0:
		return fmt.Errorf("%w: past %s", ErrOutputsTooMany, directory.self())
	case node.depth > outputsDepth:
		return fmt.Errorf("%w: below %s", ErrOutputsTooDeep, directory.self())
	case node.length > outputsPathBytes:
		return fmt.Errorf("%w: below %s", ErrOutputsPathTooLong, directory.self())
	}
	c.entriesLeft--
	switch {
	case entry.IsDir():
		if err := errors.Join(c.failed("mkdir"), c.target.Mkdir(node.self(), 0o750)); err != nil {
			return diskFull(err)
		}
		*subdirectories = append(*subdirectories, node)
		return nil
	case entry.Type().IsRegular():
		return c.file(directory, entry.Name())
	}
	return nil // a link, a device, a socket or a pipe: skipped, never opened
}

func (c *outputCopy) file(directory *outputDirectory, base string) error {
	name := directory.path(base)
	source, err := c.open(name, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK)
	if errors.Is(err, syscall.ELOOP) {
		return nil // a link swapped in since the listing that os.Root refuses to follow: skipped, as the listing would have
	}
	if err != nil {
		return jobFault(err)
	}
	defer func() { _ = source.Close() }()
	information, err := source.Stat()
	if err != nil {
		return jobFault(err)
	}
	// A pipe or a device swapped in since the listing: skipped, never read. On Linux the Lstat
	// below already refuses it; on macOS this is the check that does.
	if !information.Mode().IsRegular() {
		return nil
	}
	// os.Root opens a link to a file inside the root, O_NOFOLLOW or not, on Linux as on macOS: the
	// name must still be that very regular file, not a link to one. This check is the defence
	// against a link; O_NOFOLLOW only spares the open of one to outside.
	if listed, err := c.source.Lstat(name); err != nil || !listed.Mode().IsRegular() || !os.SameFile(listed, information) {
		return nil
	}
	mode := os.FileMode(0o440)
	if information.Mode().Perm()&0o111 != 0 {
		mode = 0o550
	}
	if err := c.failed("create"); err != nil {
		return diskFull(err)
	}
	target, err := c.target.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
	if err != nil {
		return diskFull(err)
	}
	digest := sha256.New()
	limit := c.bytesLeft // one byte past the bound proves it passed, without overflowing a bound of MaxInt64
	if limit < math.MaxInt64 {
		limit++
	}
	copied, err := io.CopyBuffer(io.MultiWriter(target, digest), &contextReader{ctx: c.ctx, reader: io.LimitReader(source, limit)}, c.buffer)
	if err = errors.Join(err, c.failed("write"), target.Close()); err != nil {
		return diskFull(err)
	}
	if copied > c.bytesLeft {
		return fmt.Errorf("%w: %s passes it", ErrOutputsTooLarge, name)
	}
	c.bytesLeft -= copied
	output := Output{directory: directory, base: base, Size: copied}
	digest.Sum(output.SHA256[:0])
	c.copied = append(c.copied, output)
	return nil
}

// jobErrors are the errors of a read of the outputs that a job can cause: a mode it set, an entry
// it removed, swapped or nested since the listing. Every other error of the source (EMFILE,
// ENFILE, ENOMEM, EIO, ...) is the agent's, EPERM among them: a job without capabilities gets
// EACCES for a mode it set, so EPERM on a read is the host's (seccomp, an LSM, fanotify, macOS's
// privacy controls).
var jobErrors = []error{
	syscall.EACCES, syscall.ELOOP, syscall.ENOENT, syscall.ENOTDIR, syscall.ENAMETOOLONG, syscall.ENXIO,
}

// rootEscape is os.Root's refusal of a name that leads out of it (a link swapped in to outside),
// which os does not export.
const rootEscape = "path escapes from parent"

// jobFault marks a failed read of the job's outputs as the job's doing (ErrOutputsUnreadable)
// where its cause is one a job can make; any other cause stays the agent's.
func jobFault(err error) error {
	for _, cause := range jobErrors {
		if errors.Is(err, cause) {
			return fmt.Errorf("%w: %w", ErrOutputsUnreadable, err)
		}
	}
	if pathError, ok := errors.AsType[*os.PathError](err); ok && pathError.Err.Error() == rootEscape {
		return fmt.Errorf("%w: %w", ErrOutputsUnreadable, err)
	}
	return err
}

// diskFull names a full disk under the target as the agent's (ErrAgentDiskFull), even where the job
// filled the volume it shares (B123); any other failure of the target is the agent's as it is.
func diskFull(err error) error {
	if errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EDQUOT) {
		return fmt.Errorf("%w: %w", ErrAgentDiskFull, err)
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
