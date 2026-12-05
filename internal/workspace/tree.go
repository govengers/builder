package workspace

import (
	"bufio"
	"bytes"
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
}

func (e entry) isDirectory() bool { return e.mode == modeDirectory }

// listTree lists every entry of tree, its subtrees first, and refuses a tree no workspace can
// hold.
func (w *Workspaces) listTree(ctx context.Context, source, tree string) ([]entry, error) {
	output, err := w.run(ctx, gitCall{gitDirectory: source, arguments: []string{"ls-tree", "-r", "-t", "-z", "--full-tree", tree}})
	if err != nil {
		return nil, fmt.Errorf("workspace: list the tree %s: %w", tree, err)
	}
	var entries []entry
	for record := range bytes.SplitSeq(output, []byte{0}) {
		if len(record) == 0 {
			continue
		}
		listed, err := parseEntry(string(record))
		if err != nil {
			return nil, err
		}
		if err := checkEntry(listed); err != nil {
			return nil, err
		}
		entries = append(entries, listed)
	}
	return entries, nil
}

// parseEntry reads one record of `ls-tree -z`: "<mode> <type> <id>\t<path>".
func parseEntry(record string) (entry, error) {
	header, path, found := strings.Cut(record, "\t")
	fields := strings.Fields(header)
	if !found || len(fields) != 3 || path == "" {
		return entry{}, fmt.Errorf("workspace: an ls-tree record git did not write: %q", record)
	}
	return entry{mode: fields[0], id: fields[2], path: path}, nil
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

// objectsOf lists every object a workspace's `.git` holds after a cold preparation: the commit,
// the tree, and every subtree and blob, each once.
func objectsOf(tree, commit string, entries []entry) []string {
	seen := map[string]bool{tree: true, commit: true}
	objects := []string{commit, tree}
	for _, listed := range entries {
		if !seen[listed.id] {
			seen[listed.id] = true
			objects = append(objects, listed.id)
		}
	}
	return objects
}

// filePaths lists the paths the index holds: every entry but the directories.
func filePaths(entries []entry) []string {
	var paths []string
	for _, listed := range entries {
		if !listed.isDirectory() {
			paths = append(paths, listed.path)
		}
	}
	return paths
}

// directoriesOf lists the directories among the entries.
func directoriesOf(entries []entry) []entry {
	var directories []entry
	for _, listed := range entries {
		if listed.isDirectory() {
			directories = append(directories, listed)
		}
	}
	return directories
}
