package execute

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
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
// allows, else a copy with the file's permissions, so a test binary stays executable.
func placeInputs(directory string, inputs []Input) error {
	if len(inputs) == 0 {
		return nil
	}
	root, err := os.OpenRoot(directory)
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	for _, input := range inputs {
		if input.Name == "" || strings.ContainsRune(input.Name, '/') || !filepath.IsLocal(input.Name) {
			return fmt.Errorf("the input name %q is not one clean path component", input.Name)
		}
		if os.Link(input.Path, filepath.Join(directory, input.Name)) == nil {
			continue
		}
		if err := copyInput(root, input); err != nil { // another file system, or no right to link
			return fmt.Errorf("the input %s: %w", input.Name, err)
		}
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

// ErrOutputsTooLarge is a sandbox's outputs over the bound CopyOutputs was given (B123: a build's
// UNIT_OUTPUTS_MAXIMUM_GIBIBYTES, 16 MiB of a unit's).
var ErrOutputsTooLarge = errors.New("the outputs exceed their bound")

// Output is one file CopyOutputs copied: its path below the outputs, its size and the sha256 of
// its bytes as copied.
type Output struct {
	Name   string
	Size   int64
	SHA256 string
}

// CopyOutputs copies what a job left in its sandbox's outputs (Result.Outputs) into into, after
// `exited` and before the release (B123), and answers what it copied. The content is the job's own,
// never a proof of anything: only regular files are copied, a symbolic link is never followed (it
// and every device, socket and named pipe are skipped), the directories are walked through an
// os.Root, and the bytes are counted as they are copied, never from a stat, so the copy stops with
// ErrOutputsTooLarge the moment their sum passes maximum, a file still growing included. to is
// created; what was copied before an error stays in it for the caller to remove.
func CopyOutputs(from, into string, maximum int64) ([]Output, error) {
	root, err := os.OpenRoot(from)
	if err != nil {
		return nil, err
	}
	defer func() { _ = root.Close() }()
	if err := os.MkdirAll(into, 0o750); err != nil {
		return nil, err
	}
	copying := &outputCopy{root: root, into: into, left: maximum}
	if err := copying.directory("."); err != nil {
		return copying.copied, err
	}
	return copying.copied, nil
}

// outputCopy is one CopyOutputs walk.
type outputCopy struct {
	root   *os.Root
	into   string
	left   int64 // bytes the bound still allows
	copied []Output
}

func (c *outputCopy) directory(name string) error {
	directory, err := c.root.Open(name)
	if err != nil {
		return err
	}
	entries, err := directory.ReadDir(-1)
	err = errors.Join(err, directory.Close())
	if err != nil {
		return err
	}
	for _, entry := range entries {
		path := filepath.Join(name, entry.Name())
		switch {
		case entry.IsDir():
			if err := os.MkdirAll(filepath.Join(c.into, path), 0o750); err != nil {
				return err
			}
			if err := c.directory(path); err != nil {
				return err
			}
		case entry.Type().IsRegular():
			if err := c.file(path); err != nil {
				return err
			}
		} // a link, a device, a socket or a pipe: skipped, never opened
	}
	return nil
}

func (c *outputCopy) file(name string) error {
	source, err := c.root.OpenFile(name, os.O_RDONLY|syscall.O_NOFOLLOW, 0) // a link swapped in since the listing fails
	if err != nil {
		return err
	}
	defer func() { _ = source.Close() }()
	if information, err := source.Stat(); err != nil || !information.Mode().IsRegular() {
		return errors.Join(err, fs.ErrInvalid) // swapped for something else since the listing
	}
	target, err := os.OpenFile(filepath.Join(c.into, name), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o640) //nolint:gosec // G304: below the caller's directory, the name from the walk
	if err != nil {
		return err
	}
	digest := sha256.New()
	copied, err := io.CopyN(io.MultiWriter(target, digest), source, c.left+1)
	if errors.Is(err, io.EOF) {
		err = nil
	}
	err = errors.Join(err, target.Close())
	if err != nil {
		return err
	}
	if copied > c.left {
		return fmt.Errorf("%w: %s passes it", ErrOutputsTooLarge, name)
	}
	c.left -= copied
	c.copied = append(c.copied, Output{Name: filepath.ToSlash(name), Size: copied, SHA256: hex.EncodeToString(digest.Sum(nil))})
	return nil
}
