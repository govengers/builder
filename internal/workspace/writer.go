package workspace

import (
	"bufio"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"slices"
	"strings"
	"time"
)

// timeBase is 01.01.1990, the earliest time a workspace's entry gets (B92).
const timeBase = 631152000

// timeOf is the modification time of an entry with the object id: 631152000 s plus the id's
// first 30 bits as seconds and its next 30 bits modulo 10^9 as nanoseconds (B92). A file keeps
// its time while its content stays, and a change of content changes it, short of a collision of
// 60 bits.
func timeOf(id string) (time.Time, error) {
	raw, err := hex.DecodeString(id[:16])
	if err != nil {
		return time.Time{}, fmt.Errorf("workspace: the object id %q is not hex", id)
	}
	var bits uint64
	for _, octet := range raw[:8] {
		bits = bits<<8 | uint64(octet)
	}
	seconds := int64(bits >> 34)                    // the first 30 bits
	nanoseconds := int64((bits>>4)&(1<<30-1)) % 1e9 // the next 30 bits
	return time.Unix(timeBase+seconds, nanoseconds), nil
}

// writeTree writes the entries into the workspace through root: the directories as they come,
// the blobs from one `cat-file --batch` stream in the entries' order, then the time of every
// directory in timed, deepest first, once every entry below it was written. Nothing is written
// through a symlink: root refuses a path that leaves the workspace, and a tree never lists a path
// below one of its own symlinks.
func (w *Workspaces) writeTree(ctx context.Context, root *os.Root, source string, entries, timed []entry) error {
	var blobs strings.Builder
	for _, listed := range entries {
		if !listed.isDirectory() {
			blobs.WriteString(listed.id + "\n")
		}
	}
	reading, cancel := context.WithCancel(ctx)
	defer cancel()
	output, input := io.Pipe()
	streamed := make(chan error, 1)
	go func() {
		_, err := w.run(reading, gitCall{gitDirectory: source, arguments: []string{"cat-file", "--batch"}, stdin: strings.NewReader(blobs.String()), stdout: input})
		_ = input.CloseWithError(err) // the reader sees git's failure, or the end of its answers
		streamed <- err
	}()
	written := writeEntries(root, entries, &blobReader{reader: bufio.NewReaderSize(output, 64<<10)})
	if written != nil {
		cancel() // stops git; its answer no longer matters
		_ = output.Close()
	}
	streamError := <-streamed
	if written != nil {
		return written
	}
	if streamError != nil {
		return fmt.Errorf("workspace: read the tree's blobs: %w", streamError)
	}
	return setDirectoryTimes(root, timed)
}

func writeEntries(root *os.Root, entries []entry, blobs *blobReader) error {
	for _, listed := range entries {
		if listed.isDirectory() {
			if err := root.Mkdir(listed.path, 0o755); err != nil {
				return fmt.Errorf("workspace: create the directory %s: %w", listed.path, err)
			}
			continue
		}
		if err := writeBlob(root, listed, blobs); err != nil {
			return err
		}
	}
	return nil
}

// setDirectoryTimes sets each directory's time from its tree's id, deepest first, so no later
// write below it changes it.
func setDirectoryTimes(root *os.Root, directories []entry) error {
	ordered := slices.Clone(directories)
	slices.SortStableFunc(ordered, func(left, right entry) int {
		return strings.Count(right.path, "/") - strings.Count(left.path, "/")
	})
	for _, directory := range ordered {
		if err := setTime(root, directory.path, directory.id); err != nil {
			return err
		}
	}
	return nil
}

// writeBlob writes one file or symlink from the next answer of the stream.
func writeBlob(root *os.Root, listed entry, blobs *blobReader) error {
	id, size, err := blobs.next()
	if err != nil {
		return err
	}
	if id != listed.id {
		return fmt.Errorf("workspace: cat-file answered %s for %s", id, listed.id)
	}
	if listed.mode == modeSymlink {
		target, err := io.ReadAll(blobs.content(size))
		if err != nil {
			return fmt.Errorf("workspace: read the link %s: %w", listed.path, err)
		}
		if err := blobs.finish(); err != nil {
			return err
		}
		// A symlink keeps the time its creation gave it: no time is set through a link, which
		// would follow it.
		if err := root.Symlink(string(target), listed.path); err != nil {
			return fmt.Errorf("workspace: create the link %s: %w", listed.path, err)
		}
		return nil
	}
	mode := os.FileMode(0o644)
	if listed.mode == modeExecutable {
		mode = 0o755
	}
	file, err := root.OpenFile(listed.path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
	if err != nil {
		return fmt.Errorf("workspace: create %s: %w", listed.path, err)
	}
	copied, err := io.Copy(file, blobs.content(size))
	closeError := file.Close()
	if err == nil && copied != size {
		err = io.ErrUnexpectedEOF
	}
	if err = errors.Join(err, closeError); err != nil {
		return fmt.Errorf("workspace: write %s: %w", listed.path, err)
	}
	if err := blobs.finish(); err != nil {
		return err
	}
	// The mode exactly, whatever the umask took away.
	if err := root.Chmod(listed.path, mode); err != nil {
		return fmt.Errorf("workspace: set the mode of %s: %w", listed.path, err)
	}
	return setTime(root, listed.path, listed.id)
}

func setTime(root *os.Root, name, id string) error {
	modified, err := timeOf(id)
	if err != nil {
		return err
	}
	if err := root.Chtimes(name, modified, modified); err != nil {
		return fmt.Errorf("workspace: set the time of %s: %w", path.Clean(name), err)
	}
	return nil
}
