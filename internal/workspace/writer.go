package workspace

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

// timeBase is 01.01.1990, the earliest time a workspace's entry gets (B92).
const timeBase = 631152000

// maximumLinkBytes is the longest target a symlink holds (PATH_MAX less its NUL).
const maximumLinkBytes = 4095

// timeOf is the modification time of an entry with the object id: 631152000 s plus the id's
// first 30 bits as seconds and its next 30 bits modulo 10^9 as nanoseconds (B92). A file keeps
// its time while its content stays, and a change of content changes it, short of a collision of
// 60 bits.
func timeOf(id string) (time.Time, error) {
	if len(id) < 16 {
		return time.Time{}, fmt.Errorf("workspace: %q is no object id", id)
	}
	raw, err := hex.DecodeString(id[:16])
	if err != nil {
		return time.Time{}, fmt.Errorf("workspace: the object id %q is not hex", id)
	}
	var bits uint64
	for _, octet := range raw {
		bits = bits<<8 | uint64(octet)
	}
	seconds := int64(bits >> 34)                    // the first 30 bits
	nanoseconds := int64((bits>>4)&(1<<30-1)) % 1e9 // the next 30 bits
	return time.Unix(timeBase+seconds, nanoseconds), nil
}

// session writes entries into a workspace as they come: every blob from one `cat-file --batch`
// asked one object at a time, and every written path handed at once to one `update-index --add
// --stdin`, which hashes it. It keeps no list of the tree: what it holds grows with the tree's
// depth, never with its entries. Nothing is written through a symlink: root refuses a path that
// leaves the workspace, and a tree never lists a path below one of its own symlinks.
type session struct {
	root      *os.Root
	directory string
	requests  io.WriteCloser // cat-file's standard input
	answers   *io.PipeReader // cat-file's standard output, read through blobs
	blobs     *blobReader
	index     io.WriteCloser // update-index's standard input
	// open are the directories written whose entries may still come, outermost first; each gets
	// its time once the listing leaves it (timeDirectories).
	open            []entry
	timeDirectories bool
	stop            func()
	done            []<-chan error
}

// target is what a session writes: the object store it reads, the workspace and the tree (its
// object format). With timeDirectories each directory gets its time once the listing has left it,
// which a listing in git's order (a directory before its entries) allows.
type target struct {
	source, directory, tree string
	timeDirectories         bool
}

// openSession starts the session's two git processes on the source's objects and the workspace's
// index.
func (w *Workspaces) openSession(ctx context.Context, root *os.Root, writing target) *session {
	source, directory, tree, timeDirectories := writing.source, writing.directory, writing.tree, writing.timeDirectories
	running, stop := context.WithCancel(ctx)
	requests, catFileInput := io.Pipe()
	answers, catFileOutput := io.Pipe()
	paths, indexInput := io.Pipe()
	opened := &session{
		root: root, directory: directory, requests: catFileInput, answers: answers, index: indexInput, timeDirectories: timeDirectories, stop: stop,
		blobs: &blobReader{reader: bufio.NewReaderSize(answers, 64<<10)},
	}
	opened.done = append(opened.done, goRun(func() error {
		_, err := w.run(running, gitCall{gitDirectory: source, arguments: []string{"cat-file", "--batch"}, stdin: requests, stdout: catFileOutput})
		_ = catFileOutput.CloseWithError(endOf(err)) // the reader sees git's failure, or the end of its answers
		_ = requests.CloseWithError(endOf(err))
		return err
	}, func(err error) { _ = catFileOutput.CloseWithError(err); _ = requests.CloseWithError(err) }))
	opened.done = append(opened.done, goRun(func() error {
		_, err := w.run(running, gitCall{
			directory: directory, arguments: []string{"update-index", "--add", "-z", "--stdin"},
			environment: []string{"GIT_ATTR_SOURCE=" + emptyTreeOf(tree)}, stdin: paths,
		})
		_ = paths.CloseWithError(endOf(err))
		return err
	}, func(err error) { _ = paths.CloseWithError(err) }))
	return opened
}

// write writes one entry of a listing.
func (s *session) write(listed entry) error {
	if s.timeDirectories {
		if err := s.leaveDirectoriesBefore(listed.path); err != nil {
			return err
		}
	}
	if listed.isDirectory() {
		if err := s.root.Mkdir(listed.path, 0o755); err != nil {
			return fmt.Errorf("workspace: create the directory %s: %w", listed.path, err)
		}
		if s.timeDirectories {
			s.open = append(s.open, listed)
		}
		return nil
	}
	if _, err := io.WriteString(s.requests, listed.id+"\n"); err != nil {
		return fmt.Errorf("workspace: ask for %s: %w", listed.id, err)
	}
	if err := s.writeBlob(listed); err != nil {
		return err
	}
	if _, err := io.WriteString(s.index, listed.path+"\x00"); err != nil {
		return fmt.Errorf("workspace: hash %s: %w", listed.path, err)
	}
	return nil
}

// leaveDirectoriesBefore sets the time of every open directory that path is not below: the
// listing has left it, so every entry below it was written.
func (s *session) leaveDirectoriesBefore(path string) error {
	for len(s.open) > 0 {
		innermost := s.open[len(s.open)-1]
		if strings.HasPrefix(path, innermost.path+"/") {
			return nil
		}
		if err := setTime(s.root, innermost.path, innermost.id); err != nil {
			return err
		}
		s.open = s.open[:len(s.open)-1]
	}
	return nil
}

// close ends the session: the open directories get their times, cat-file and update-index end,
// and every path written is hashed into the index. After a failure (failed) git is killed and its
// answer ignored.
func (s *session) close(failed error) error {
	if failed == nil && s.timeDirectories {
		failed = s.leaveDirectoriesBefore("")
	}
	if failed != nil {
		s.stop()
		_ = s.answers.CloseWithError(failed) // git's unread answer no longer holds its copy
	}
	closing := errors.Join(s.requests.Close(), s.index.Close())
	var ended []error
	for _, done := range s.done {
		ended = append(ended, <-done)
	}
	s.stop()
	if failed != nil {
		return failed
	}
	if err := errors.Join(append(ended, closing)...); err != nil {
		return fmt.Errorf("workspace: write the tree: %w", err)
	}
	return nil
}

// writeBlob writes one file or symlink from the next answer of the stream.
func (s *session) writeBlob(listed entry) error {
	id, size, err := s.blobs.next()
	if err != nil {
		return err
	}
	if id != listed.id {
		return fmt.Errorf("workspace: cat-file answered %s for %s", id, listed.id)
	}
	if listed.mode == modeSymlink {
		return s.writeLink(listed, size)
	}
	mode := os.FileMode(0o644)
	if listed.mode == modeExecutable {
		mode = 0o755
	}
	file, err := s.root.OpenFile(listed.path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
	if err != nil {
		return fmt.Errorf("workspace: create %s: %w", listed.path, err)
	}
	copied, err := io.Copy(file, s.blobs.content(size))
	closeError := file.Close()
	if err == nil && copied != size {
		err = io.ErrUnexpectedEOF
	}
	if err = errors.Join(err, closeError); err != nil {
		return fmt.Errorf("workspace: write %s: %w", listed.path, err)
	}
	if err := s.blobs.finish(); err != nil {
		return err
	}
	// The mode exactly, whatever the umask took away.
	if err := s.root.Chmod(listed.path, mode); err != nil {
		return fmt.Errorf("workspace: set the mode of %s: %w", listed.path, err)
	}
	return setTime(s.root, listed.path, listed.id)
}

// writeLink writes a symlink whose target is the blob. A target no file system holds (empty, over
// PATH_MAX, with a NUL) is the tree's fault, refused before more than its bound is read.
func (s *session) writeLink(listed entry, size int64) error {
	if size == 0 || size > maximumLinkBytes {
		return fmt.Errorf("%w: the link %s has a target of %d bytes", ErrTree, listed.path, size)
	}
	target, err := io.ReadAll(s.blobs.content(size))
	if err != nil {
		return fmt.Errorf("workspace: read the link %s: %w", listed.path, err)
	}
	if err := s.blobs.finish(); err != nil {
		return err
	}
	if bytes.IndexByte(target, 0) >= 0 {
		return fmt.Errorf("%w: the link %s has a target with a NUL", ErrTree, listed.path)
	}
	if err := s.root.Symlink(string(target), listed.path); err != nil {
		return fmt.Errorf("workspace: create the link %s: %w", listed.path, err)
	}
	// The link's own time, never its target's: set without following it. Its parents are
	// directories this session wrote, never links, so the path names the link itself.
	modified, err := timeOf(listed.id)
	if err != nil {
		return err
	}
	stamp := unix.NsecToTimespec(modified.UnixNano())
	if err := unix.UtimesNanoAt(unix.AT_FDCWD, filepath.Join(s.directory, listed.path), []unix.Timespec{stamp, stamp}, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return fmt.Errorf("workspace: set the time of the link %s: %w", listed.path, err)
	}
	return nil
}

func setTime(root *os.Root, name, id string) error {
	modified, err := timeOf(id)
	if err != nil {
		return err
	}
	if err := root.Chtimes(name, modified, modified); err != nil {
		return fmt.Errorf("workspace: set the time of %s: %w", name, err)
	}
	return nil
}

// setRootTime gives the workspace itself the time of its tree, once nothing more is written
// into it.
func setRootTime(directory, tree string) error {
	modified, err := timeOf(tree)
	if err != nil {
		return err
	}
	if err := os.Chtimes(directory, modified, modified); err != nil {
		return fmt.Errorf("workspace: set the workspace's time: %w", err)
	}
	return nil
}

// goRun runs work on a goroutine of its own and answers its error on the channel; a panic is
// recovered into an error (CON-001), handed to failed first so a reader blocked on the work's
// pipe sees it.
func goRun(work func() error, failed func(err error)) <-chan error {
	done := make(chan error, 1)
	go func() {
		defer func() {
			if recovered := recover(); recovered != nil {
				err := fmt.Errorf("workspace: panic: %v", recovered)
				failed(err)
				done <- err
			}
		}()
		done <- work()
	}()
	return done
}

// endOf is what a pipe's reader sees when its writer ends: git's failure, or the end.
func endOf(err error) error {
	if err == nil {
		return io.EOF
	}
	return err
}
