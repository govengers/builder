package workspace

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

// The git modes of a tree's entries (B92: no submodule ever reaches a workspace).
const (
	modeDirectory  = "040000"
	modeFile       = "100644"
	modeExecutable = "100755"
	modeSymlink    = "120000"
	modeSubmodule  = "160000"
)

// The bounds of a path the workspace's file system holds (B92).
const (
	maximumPathBytes = 4096
	maximumNameBytes = 255
)

// entry is one entry of a tree, listed recursively with its subtrees (`ls-tree -r -t`), parents
// before their entries.
type entry struct {
	mode string
	id   string
	path string
	// size is a file's or a link's length in bytes, 0 for a directory.
	size int64
}

func (e entry) isDirectory() bool { return e.mode == modeDirectory }

// listingBuffer bounds one record of `ls-tree -z`: a mode, a type, an id and a path within the
// path bound. A longer record is a path no workspace holds, refused before more of it is read.
const listingBuffer = 8 << 10

// eachEntry hands every entry of tree to visit as `ls-tree -r -t -l -z` streams it, a directory
// before its entries, and stops git at the first entry a workspace cannot hold or the first error
// of visit. It keeps no entry: its memory is one record's.
func (w *Workspaces) eachEntry(ctx context.Context, source, tree string, visit func(entry) error) error {
	pipes, err := openPipes(1)
	if err != nil {
		return err
	}
	output := pipes[0]
	listing, stop := context.WithCancel(ctx)
	defer stop()
	listed := w.start(listing, gitCall{gitDirectory: source, arguments: []string{"ls-tree", "-r", "-t", "-l", "-z", "--full-tree", tree}, stdout: output.writer}, output.writer)
	waited := false
	defer func() {
		if !waited { // visit panicked: git is stopped and waited for before the panic goes on
			stop()
			<-listed //nolint:errcheck // the panic goes on; git's end says nothing more
			_ = output.reader.Close()
		}
	}()
	visited := readEntries(bufio.NewReaderSize(output.reader, listingBuffer), visit)
	if visited != nil {
		stop() // git's answer no longer matters
	}
	listError := <-listed
	waited = true
	_ = output.reader.Close() // git has ended; nothing more is read
	if visited != nil {
		return visited
	}
	if listError != nil {
		return fmt.Errorf("workspace: list the tree %s: %w", tree, listError)
	}
	return nil
}

func readEntries(reader *bufio.Reader, visit func(entry) error) error {
	for {
		record, err := reader.ReadSlice(0)
		if errors.Is(err, bufio.ErrBufferFull) {
			return fmt.Errorf("%w: a path of more than %d bytes", ErrTree, maximumPathBytes)
		}
		if errors.Is(err, io.EOF) && len(record) == 0 {
			return nil
		}
		if err != nil {
			return fmt.Errorf("workspace: read the tree's listing: %w", err)
		}
		listed, err := parseEntry(string(record[:len(record)-1]))
		if err != nil {
			return err
		}
		if err := checkEntry(listed); err != nil {
			return err
		}
		if err := visit(listed); err != nil {
			return err
		}
	}
}

// parseEntry reads one record of `ls-tree -l -z`: "<mode> <type> <id> <size>\t<path>", the size
// padded and "-" for what has none.
func parseEntry(record string) (entry, error) {
	header, path, found := strings.Cut(record, "\t")
	fields := strings.Fields(header)
	if !found || len(fields) != 4 || path == "" {
		return entry{}, fmt.Errorf("workspace: an ls-tree record git did not write: %q", record)
	}
	listed := entry{mode: fields[0], id: fields[2], path: path}
	if fields[1] == "blob" {
		size, err := strconv.ParseInt(fields[3], 10, 64)
		if err != nil || size < 0 {
			return entry{}, fmt.Errorf("workspace: ls-tree answered the size %q of %s", fields[3], path)
		}
		listed.size = size
	}
	return listed, nil
}

// checkEntry refuses what no workspace can hold, as the tree's own fault (B92).
func checkEntry(listed entry) error {
	switch listed.mode {
	case modeDirectory, modeFile, modeExecutable, modeSymlink:
	case modeSubmodule:
		return fmt.Errorf("%w: %s is a submodule", ErrTree, listed.path)
	default:
		return fmt.Errorf("%w: %s has the mode %s", ErrTree, listed.path, listed.mode)
	}
	if len(listed.path) > maximumPathBytes {
		return fmt.Errorf("%w: a path of more than %d bytes", ErrTree, maximumPathBytes)
	}
	for name := range strings.SplitSeq(listed.path, "/") {
		switch {
		case len(name) > maximumNameBytes:
			return fmt.Errorf("%w: a name of more than %d bytes", ErrTree, maximumNameBytes)
		case strings.EqualFold(name, ".git"):
			return fmt.Errorf("%w: %s holds a .git component", ErrTree, listed.path)
		case name == "" || name == "." || name == "..":
			return fmt.Errorf("%w: %q is no path a workspace holds", ErrTree, listed.path)
		}
	}
	return nil
}

// blobReader reads the answers of `cat-file --batch`, one object at a time.
type blobReader struct {
	reader *bufio.Reader
}

// next reads the next answer's header and answers the object's id and size; the caller reads
// exactly size bytes of content through content, then calls finish.
func (b *blobReader) next() (string, int64, error) {
	header, err := b.reader.ReadString('\n')
	if err != nil {
		return "", 0, fmt.Errorf("workspace: read cat-file's answer: %w", err)
	}
	fields := strings.Fields(header)
	if len(fields) == 2 && fields[1] == "missing" {
		return "", 0, fmt.Errorf("workspace: the object store lacks %s", fields[0])
	}
	if len(fields) != 3 || fields[1] != "blob" {
		return "", 0, fmt.Errorf("workspace: cat-file answered %q, not a blob", strings.TrimSpace(header))
	}
	size, err := strconv.ParseInt(fields[2], 10, 64)
	if err != nil || size < 0 {
		return "", 0, fmt.Errorf("workspace: cat-file answered the size %q", fields[2])
	}
	return fields[0], size, nil
}

func (b *blobReader) content(size int64) io.Reader {
	return io.LimitReader(b.reader, size)
}

// finish reads the line break that ends an object's content.
func (b *blobReader) finish() error {
	end, err := b.reader.ReadByte()
	if err != nil {
		return fmt.Errorf("workspace: read cat-file's answer: %w", err)
	}
	if end != '\n' {
		return errors.New("workspace: cat-file's answer does not end with a line break")
	}
	return nil
}

// objectList gathers the objects a workspace's `.git` holds after a cold preparation: the commit,
// the tree, and every subtree and blob, each once. Its ids are bounded by the tree's entries,
// which intake bounds (B71, B92).
type objectList struct {
	seen    map[string]bool
	objects []string
}

func newObjectList(ids ...string) *objectList {
	list := &objectList{seen: map[string]bool{}}
	for _, id := range ids {
		list.add(id)
	}
	return list
}

func (l *objectList) add(id string) {
	if !l.seen[id] {
		l.seen[id] = true
		l.objects = append(l.objects, id)
	}
}
