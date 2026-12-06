package git

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/units"
)

// errMalformedObjects is a listing or a batch git answered in a shape the reader does not know.
var errMalformedObjects = errors.New("git: a malformed answer of ls-tree or cat-file")

// Tree answers a run's tree in a project's repository as the units' plan reads it (B120, B121):
// its entries and its blobs, git objects of the bare repository, no checkout.
func (r *Repositories) Tree(project uuid.UUID, tree string) units.Tree {
	return &objectTree{repositories: r, path: r.Path(project), tree: tree}
}

type objectTree struct {
	repositories *Repositories
	path         string
	tree         string
}

// Entries lists the tree recursively, its directories included (`ls-tree -r -t -z`).
func (t *objectTree) Entries(ctx context.Context) ([]units.Entry, error) {
	listing, err := t.repositories.git(ctx, t.path, gitCall{arguments: []string{"ls-tree", "-r", "-t", "-z", "--full-tree", t.tree}})
	if err != nil {
		return nil, err
	}
	var entries []units.Entry
	for record := range bytes.SplitSeq(bytes.TrimSuffix(listing, []byte{0}), []byte{0}) {
		if len(record) == 0 {
			continue
		}
		header, entryPath, found := bytes.Cut(record, []byte{'\t'})
		fields := strings.Fields(string(header))
		if !found || len(fields) != 3 {
			return nil, fmt.Errorf("%w: %q", errMalformedObjects, record)
		}
		entries = append(entries, units.Entry{Path: string(entryPath), Mode: fields[0], ID: fields[2]})
	}
	return entries, nil
}

// Blobs reads blobs in one `cat-file --batch`.
func (t *objectTree) Blobs(ctx context.Context, ids []string) (map[string][]byte, error) {
	blobs := make(map[string][]byte, len(ids))
	if len(ids) == 0 {
		return blobs, nil
	}
	answer, err := t.repositories.git(ctx, t.path, gitCall{arguments: []string{"cat-file", "--batch"}, stdin: strings.NewReader(strings.Join(ids, "\n") + "\n")})
	if err != nil {
		return nil, err
	}
	reader := bufio.NewReader(bytes.NewReader(answer))
	for range ids {
		header, err := reader.ReadString('\n')
		if err != nil {
			return nil, fmt.Errorf("%w: %w", errMalformedObjects, err)
		}
		fields := strings.Fields(header)
		if len(fields) != 3 || fields[1] != "blob" {
			return nil, fmt.Errorf("%w: %q", errMalformedObjects, header)
		}
		size, err := strconv.ParseInt(fields[2], 10, 64)
		if err != nil || size < 0 {
			return nil, fmt.Errorf("%w: %q", errMalformedObjects, header)
		}
		content := make([]byte, size)
		if _, err := io.ReadFull(reader, content); err != nil {
			return nil, fmt.Errorf("%w: %w", errMalformedObjects, err)
		}
		if _, err := reader.ReadByte(); err != nil { // the newline after the content
			return nil, fmt.Errorf("%w: %w", errMalformedObjects, err)
		}
		blobs[fields[0]] = content
	}
	return blobs, nil
}
