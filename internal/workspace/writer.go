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
//
// Its pipes are the operating system's, handed to git as they are, so no goroutine copies them:
// when git ends (its work done, killed by the session's stop or by its caller's context), its ends
// close with it, so a blocked read sees the end and a blocked write fails.
type session struct {
	root      *os.Root
	directory string
	requests  *os.File // cat-file's standard input, the session's end
	answers   *os.File // cat-file's standard output, the session's end, read through blobs
	blobs     *blobReader
	index     *os.File // update-index's standard input, the session's end
	// open are the directories written whose entries may still come, outermost first; each gets
	// its time once the listing leaves it (timeDirectories).
	open            []entry
	timeDirectories bool
	// maximumBytes, 0 for none, bounds the bytes of every blob written together (B71); written
	// counts them.
	maximumBytes, written int64
	beforeWrite           func(entry)
	stop                  func()
	done                  []<-chan error
}

// target is what a session writes: the object store it reads, the workspace and the tree (its
// object format). With timeDirectories each directory gets its time once the listing has left it,
// which a listing in git's order (a directory before its entries) allows. MaximumBytes, 0 for
// none, bounds the bytes of the blobs written, each counted at its header, before its content.
type target struct {
	source, directory, tree string
	timeDirectories         bool
	maximumBytes            int64
}

// openSession starts the session's two git processes on the source's objects and the workspace's
// index.
func (w *Workspaces) openSession(ctx context.Context, root *os.Root, writing target) (*session, error) {
	pipes, err := openPipes(3)
	if err != nil {
		return nil, err
	}
	catFileInput, catFileOutput, indexInput := pipes[0], pipes[1], pipes[2]
	running, stop := context.WithCancel(ctx)
	opened := &session{
		root: root, directory: writing.directory, requests: catFileInput.writer, answers: catFileOutput.reader,
		index: indexInput.writer, timeDirectories: writing.timeDirectories, maximumBytes: writing.maximumBytes, stop: stop, beforeWrite: w.beforeWrite,
		blobs: &blobReader{reader: bufio.NewReaderSize(catFileOutput.reader, 64<<10)},
	}
	opened.done = append(opened.done, w.start(running, gitCall{
		gitDirectory: writing.source, arguments: []string{"cat-file", "--batch"}, stdin: catFileInput.reader, stdout: catFileOutput.writer,
	}, catFileInput.reader, catFileOutput.writer))
	opened.done = append(opened.done, w.start(running, gitCall{
		directory: writing.directory, arguments: []string{"update-index", "--add", "-z", "--stdin"},
		environment: []string{"GIT_ATTR_SOURCE=" + emptyTreeOf(writing.tree)}, stdin: indexInput.reader,
	}, indexInput.reader))
	return opened, nil
}

// write writes one entry of a listing.
func (s *session) write(listed entry) error {
	s.beforeWrite(listed)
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
	}
	// The session's ends: cat-file and update-index read their input's end and finish.
	closing := errors.Join(s.requests.Close(), s.index.Close())
	var ended []error
	for _, done := range s.done {
		ended = append(ended, <-done)
	}
	closing = errors.Join(closing, s.answers.Close())
	s.stop()
	if failed != nil {
		// git's own end (a failure, a panic) is often the cause of the session's failure.
		return errors.Join(append([]error{failed}, ended...)...)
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
	if s.written += size; s.maximumBytes > 0 && s.written > s.maximumBytes {
		return fmt.Errorf("%w: more than %d bytes", ErrTree, s.maximumBytes)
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
	// The link's own time, never its target's: set without following it, by its path outside
	// root. Its parents are directories of the tree, written by this session or kept from the base
	// by an apply, never links: a tree lists no path below one of its own links, an apply removes a
	// link before a directory takes its name, and nothing else writes the workspace (B90). So the
	// path names the link itself.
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

// pipe is an operating system pipe: git takes one end as it is.
type pipe struct {
	reader, writer *os.File
}

// openPipes opens count pipes, or none.
func openPipes(count int) ([]pipe, error) {
	pipes := make([]pipe, 0, count)
	for range count {
		reader, writer, err := os.Pipe()
		if err != nil {
			for _, opened := range pipes {
				_, _ = opened.reader.Close(), opened.writer.Close()
			}
			return nil, fmt.Errorf("workspace: open a pipe: %w", err)
		}
		pipes = append(pipes, pipe{reader: reader, writer: writer})
	}
	return pipes, nil
}

// start runs git on a goroutine of its own and closes childEnds, the pipes' ends git took, once
// git ended, so the other ends see the end: a read its end, a write its failure. A panic is
// recovered into the answer (CON-001), the ends closed first.
func (w *Workspaces) start(ctx context.Context, call gitCall, childEnds ...*os.File) <-chan error {
	closeEnds := func() {
		for _, end := range childEnds {
			_ = end.Close() // the child's copy of the end; git holds its own until it exits
		}
	}
	return goRun(func() error {
		_, err := w.run(ctx, call)
		closeEnds()
		return err
	}, func(error) { closeEnds() })
}
